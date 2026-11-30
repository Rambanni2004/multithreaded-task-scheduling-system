// Integration tests for TaskScheduler (thread pool + queue + logger).
//
// Instead of guessing with sleep(), the tests use small synchronisation
// helpers (Gate, Arrivals) inside custom tasks. For example a "blocker" task
// keeps the only worker busy until the test opens a gate, which lets the test
// build a known queue state and then release it deterministically.
// Short sleeps are used only to prove that something does NOT happen
// (for example: a paused scheduler must not start a task).

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "TaskScheduler.h"

namespace {

int g_failures = 0;

#define CHECK(condition)                                                              \
    do {                                                                              \
        if (!(condition)) {                                                           \
            std::cerr << "    CHECK FAILED: " #condition " (line " << __LINE__ << ")\n"; \
            ++g_failures;                                                             \
        }                                                                             \
    } while (false)

#define REQUIRE(condition)                                                            \
    do {                                                                              \
        if (!(condition)) {                                                           \
            std::cerr << "    REQUIRE FAILED: " #condition " (line " << __LINE__ << ")\n"; \
            ++g_failures;                                                             \
            return;                                                                   \
        }                                                                             \
    } while (false)

using std::chrono::milliseconds;
using std::chrono::seconds;

const seconds kTimeout(10);  // generous upper bound; tests normally finish in ms

// ---------------------------------------------------------------------------
// Synchronisation helpers
// ---------------------------------------------------------------------------

// A one-shot door: wait() blocks until open() is called.
class Gate {
public:
    void open() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            open_ = true;
        }
        cv_.notify_all();
    }
    bool wait(std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout, [this] { return open_; });
    }

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    bool open_ = false;
};

// Counts how many threads have reached a point.
class Arrivals {
public:
    void arrive() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++count_;
        }
        cv_.notify_all();
    }
    bool waitFor(int expected, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout, [&] { return count_ >= expected; });
    }

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    int count_ = 0;
};

// A custom task that occupies one worker until `release` is opened.
struct Blocker {
    Gate started;
    Gate release;
};

int submitBlocker(TaskScheduler& scheduler, Blocker& blocker) {
    return scheduler.submitCustomTask("blocker", Priority::High, [&blocker] {
        blocker.started.open();
        blocker.release.wait(kTimeout);
    });
}

// Polls a condition (1 ms steps). Only used where no notification exists.
bool waitUntil(const std::function<bool()>& condition, std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!condition()) {
        if (std::chrono::steady_clock::now() > deadline) {
            return false;
        }
        std::this_thread::sleep_for(milliseconds(1));
    }
    return true;
}

std::unique_ptr<TaskScheduler> makeScheduler(std::size_t workers, const std::string& name) {
    const std::string path = "test_logs/" + name + ".log";
    std::remove(path.c_str());  // start every test with a fresh log
    return std::make_unique<TaskScheduler>(workers, path);
}

// NOTE: In the tests below, objects that custom tasks refer to (Blocker,
// vectors, counters) are declared BEFORE the scheduler. C++ destroys objects
// in reverse order, so the scheduler (and its worker threads) is always gone
// before the data the workers might still touch.

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

void testTaskCreationAndSubmission() {
    auto scheduler = makeScheduler(2, "creation");

    const int first = scheduler->submitTask("Compress logs", 20, Priority::High);
    const int second = scheduler->submitTask("Send report", 20, Priority::Low);
    const int third = scheduler->submitTask("Clean cache", 20, Priority::Medium);

    // Unique, sequential IDs.
    CHECK(first == 1);
    CHECK(second == 2);
    CHECK(third == 3);

    const auto info = scheduler->getTask(first);
    REQUIRE(info.has_value());
    CHECK(info->name == "Compress logs");
    CHECK(info->priority == Priority::High);
    CHECK(info->durationMs == 20);

    CHECK(!scheduler->getTask(999).has_value());

    REQUIRE(scheduler->waitForAllTasks(kTimeout));
    CHECK(scheduler->getAllTasks().size() == 3);
    CHECK(scheduler->getStatistics().completed == 3);
}

void testConcurrentSubmittersGetUniqueIds() {
    auto scheduler = makeScheduler(4, "concurrent_submit");

    const int threadCount = 4;
    const int perThread = 25;
    std::vector<std::vector<int>> idsPerThread(threadCount);

    std::vector<std::thread> submitters;
    for (int t = 0; t < threadCount; ++t) {
        submitters.emplace_back([&, t] {
            for (int i = 0; i < perThread; ++i) {
                idsPerThread[static_cast<std::size_t>(t)].push_back(
                    scheduler->submitTask("job", 1, Priority::Medium));
            }
        });
    }
    for (std::thread& submitter : submitters) {
        submitter.join();
    }

    std::set<int> uniqueIds;
    for (const auto& ids : idsPerThread) {
        uniqueIds.insert(ids.begin(), ids.end());
    }
    CHECK(static_cast<int>(uniqueIds.size()) == threadCount * perThread);
    CHECK(*uniqueIds.begin() == 1);
    CHECK(*uniqueIds.rbegin() == threadCount * perThread);

    REQUIRE(scheduler->waitForAllTasks(kTimeout));
    CHECK(scheduler->getStatistics().completed == static_cast<std::size_t>(threadCount * perThread));
}

void testPriorityBasedScheduling() {
    Blocker blocker;
    std::mutex orderMutex;
    std::vector<std::string> executionOrder;
    auto scheduler = makeScheduler(1, "priority");  // one worker = strict order

    auto recorder = [&](const std::string& label) {
        return [&, label] {
            std::lock_guard<std::mutex> lock(orderMutex);
            executionOrder.push_back(label);
        };
    };

    submitBlocker(*scheduler, blocker);
    REQUIRE(blocker.started.wait(kTimeout));  // the only worker is now busy

    // Submitted in "wrong" order on purpose.
    scheduler->submitCustomTask("low-1", Priority::Low, recorder("low-1"));
    scheduler->submitCustomTask("medium-1", Priority::Medium, recorder("medium-1"));
    scheduler->submitCustomTask("high-1", Priority::High, recorder("high-1"));
    scheduler->submitCustomTask("low-2", Priority::Low, recorder("low-2"));
    scheduler->submitCustomTask("high-2", Priority::High, recorder("high-2"));

    blocker.release.open();
    REQUIRE(scheduler->waitForAllTasks(kTimeout));

    const std::vector<std::string> expected = {"high-1", "high-2", "medium-1", "low-1", "low-2"};
    std::lock_guard<std::mutex> lock(orderMutex);
    CHECK(executionOrder == expected);
}

void testFifoForEqualPriority() {
    Blocker blocker;
    std::mutex orderMutex;
    std::vector<int> executionOrder;
    auto scheduler = makeScheduler(1, "fifo");

    submitBlocker(*scheduler, blocker);
    REQUIRE(blocker.started.wait(kTimeout));

    std::vector<int> submittedIds;
    for (int i = 0; i < 20; ++i) {
        submittedIds.push_back(scheduler->submitCustomTask(
            "same-priority-" + std::to_string(i), Priority::Medium, [&orderMutex, &executionOrder, i] {
                std::lock_guard<std::mutex> lock(orderMutex);
                executionOrder.push_back(i);
            }));
    }

    blocker.release.open();
    REQUIRE(scheduler->waitForAllTasks(kTimeout));

    std::vector<int> expected;
    for (int i = 0; i < 20; ++i) {
        expected.push_back(i);
    }
    std::lock_guard<std::mutex> lock(orderMutex);
    CHECK(executionOrder == expected);
}

void testConcurrentExecution() {
    Arrivals arrivals;
    Gate release;
    auto scheduler = makeScheduler(4, "concurrency");

    // 6 tasks, 4 workers. Each task announces itself and then waits. If the
    // tasks did not really run in parallel, the 4th arrival could never happen.
    for (int i = 0; i < 6; ++i) {
        scheduler->submitCustomTask("parallel-" + std::to_string(i), Priority::Medium,
                                    [&arrivals, &release] {
                                        arrivals.arrive();
                                        release.wait(kTimeout);
                                    });
    }

    REQUIRE(arrivals.waitFor(4, kTimeout));

    const SchedulerStats during = scheduler->getStatistics();
    CHECK(during.running == 4);
    CHECK(during.pending == 2);
    CHECK(during.busyWorkers == 4);

    release.open();
    REQUIRE(scheduler->waitForAllTasks(kTimeout));

    const SchedulerStats after = scheduler->getStatistics();
    CHECK(after.completed == 6);
    CHECK(after.busyWorkers == 0);
}

void testPendingTaskCancellation() {
    Blocker blocker;
    std::atomic<bool> cancelledTaskRan{false};
    auto scheduler = makeScheduler(1, "cancel");

    const int blockerId = submitBlocker(*scheduler, blocker);
    REQUIRE(blocker.started.wait(kTimeout));

    const int cancelId = scheduler->submitCustomTask("cancel-me", Priority::Medium,
                                                     [&cancelledTaskRan] { cancelledTaskRan = true; });
    const int keepId = scheduler->submitTask("keep-me", 5, Priority::Low);

    CHECK(scheduler->cancelTask(cancelId) == CancelResult::Cancelled);
    CHECK(scheduler->getTask(cancelId)->status == TaskStatus::Cancelled);
    CHECK(scheduler->cancelTask(cancelId) == CancelResult::NotPending);   // already cancelled
    CHECK(scheduler->cancelTask(blockerId) == CancelResult::NotPending);  // running
    CHECK(scheduler->cancelTask(9999) == CancelResult::NotFound);
    CHECK(scheduler->cancelTask(-1) == CancelResult::NotFound);

    blocker.release.open();
    REQUIRE(scheduler->waitForAllTasks(kTimeout));

    CHECK(!cancelledTaskRan.load());  // a cancelled task must never execute
    CHECK(scheduler->getTask(keepId)->status == TaskStatus::Completed);
    CHECK(scheduler->getTask(blockerId)->status == TaskStatus::Completed);
    CHECK(scheduler->cancelTask(keepId) == CancelResult::NotPending);  // already completed

    const SchedulerStats stats = scheduler->getStatistics();
    CHECK(stats.cancelled == 1);
    CHECK(stats.completed == 2);
}

void testPauseAndResume() {
    Blocker blocker;
    auto scheduler = makeScheduler(1, "pause_resume");

    const int blockerId = submitBlocker(*scheduler, blocker);
    REQUIRE(blocker.started.wait(kTimeout));

    CHECK(scheduler->pause());
    CHECK(!scheduler->pause());  // already paused
    CHECK(scheduler->isPaused());
    CHECK(scheduler->getStatistics().paused);

    const int heldId = scheduler->submitTask("held-back", 5, Priority::High);

    // Pausing must not interrupt a task that is already running.
    blocker.release.open();
    REQUIRE(scheduler->waitForTask(blockerId, kTimeout));
    CHECK(scheduler->getTask(blockerId)->status == TaskStatus::Completed);

    // The worker is free now, yet the new task must stay pending while paused.
    CHECK(!scheduler->waitForTask(heldId, milliseconds(150)));
    CHECK(scheduler->getTask(heldId)->status == TaskStatus::Pending);

    CHECK(scheduler->resume());
    CHECK(!scheduler->resume());  // not paused any more
    CHECK(!scheduler->isPaused());

    REQUIRE(scheduler->waitForTask(heldId, kTimeout));
    CHECK(scheduler->getTask(heldId)->status == TaskStatus::Completed);
}

void testStatusTransitionsAndTimings() {
    Blocker blocker;
    std::atomic<int> watchedId{0};
    std::atomic<int> statusInsideTask{-1};
    std::atomic<int> workerInsideTask{-1};
    auto scheduler = makeScheduler(1, "transitions");
    TaskScheduler* raw = scheduler.get();

    submitBlocker(*scheduler, blocker);
    REQUIRE(blocker.started.wait(kTimeout));

    // This task looks at its own status while it is being executed.
    const int id = scheduler->submitCustomTask("watcher", Priority::Medium, [&] {
        const auto info = raw->getTask(watchedId.load());
        if (info) {
            statusInsideTask = static_cast<int>(info->status);
            workerInsideTask = info->workerId;
        }
    });
    watchedId = id;

    // PENDING while the worker is busy.
    const auto pending = scheduler->getTask(id);
    REQUIRE(pending.has_value());
    CHECK(pending->status == TaskStatus::Pending);
    CHECK(pending->workerId == -1);

    // Let the task wait a measurable time, then release the worker.
    std::this_thread::sleep_for(milliseconds(100));
    blocker.release.open();
    REQUIRE(scheduler->waitForTask(id, kTimeout));

    CHECK(statusInsideTask.load() == static_cast<int>(TaskStatus::Running));  // RUNNING
    CHECK(workerInsideTask.load() == 1);

    const auto done = scheduler->getTask(id);
    REQUIRE(done.has_value());
    CHECK(done->status == TaskStatus::Completed);  // COMPLETED
    CHECK(done->waitingMs >= 90.0);                // measured waiting time
    CHECK(done->executionMs >= 0.0);

    // Measured execution time of a simulated 100 ms task.
    const int timedId = scheduler->submitTask("timed", 100, Priority::High);
    REQUIRE(scheduler->waitForTask(timedId, kTimeout));
    const auto timed = scheduler->getTask(timedId);
    CHECK(timed->executionMs >= 80.0);
    CHECK(timed->executionMs < 5000.0);

    // A simulated failure ends in FAILED with a message.
    const int failId = scheduler->submitTask("will-fail", 5, Priority::Medium, true);
    REQUIRE(scheduler->waitForTask(failId, kTimeout));
    const auto failed = scheduler->getTask(failId);
    CHECK(failed->status == TaskStatus::Failed);
    CHECK(failed->errorMessage.find("Simulated failure") != std::string::npos);
}

void testWorkerSurvivesTaskExceptions() {
    auto scheduler = makeScheduler(2, "exceptions");

    const int stdThrow = scheduler->submitCustomTask(
        "throws-std", Priority::Medium, [] { throw std::runtime_error("custom boom"); });
    const int unknownThrow =
        scheduler->submitCustomTask("throws-int", Priority::Medium, [] { throw 42; });

    REQUIRE(scheduler->waitForTask(stdThrow, kTimeout));
    REQUIRE(scheduler->waitForTask(unknownThrow, kTimeout));
    CHECK(scheduler->getTask(stdThrow)->status == TaskStatus::Failed);
    CHECK(scheduler->getTask(stdThrow)->errorMessage == "custom boom");
    CHECK(scheduler->getTask(unknownThrow)->status == TaskStatus::Failed);
    CHECK(scheduler->getTask(unknownThrow)->errorMessage == "Unknown error");

    // Both workers must still be alive and able to run more tasks.
    for (int i = 0; i < 4; ++i) {
        scheduler->submitTask("after-failure", 5, Priority::Medium);
    }
    REQUIRE(scheduler->waitForAllTasks(kTimeout));

    const SchedulerStats stats = scheduler->getStatistics();
    CHECK(stats.failed == 2);
    CHECK(stats.completed == 4);

    int processed = 0;
    for (const WorkerInfo& worker : scheduler->getWorkerStatus()) {
        CHECK(!worker.busy);
        processed += worker.tasksProcessed;
    }
    CHECK(processed == 6);
}

void testStatistics() {
    Blocker blocker;
    auto scheduler = makeScheduler(1, "statistics");

    const int blockerId = submitBlocker(*scheduler, blocker);
    REQUIRE(blocker.started.wait(kTimeout));

    const int okId = scheduler->submitTask("ok", 20, Priority::Medium);
    scheduler->submitTask("fail", 5, Priority::Low, true);
    const int cancelId =
        scheduler->submitCustomTask("cancelled", Priority::Low, [] {});
    CHECK(scheduler->cancelTask(cancelId) == CancelResult::Cancelled);

    SchedulerStats during = scheduler->getStatistics();
    CHECK(during.total == 4);
    CHECK(during.running == 1);
    CHECK(during.pending == 2);
    CHECK(during.cancelled == 1);

    std::this_thread::sleep_for(milliseconds(100));  // let "ok" accumulate waiting time
    blocker.release.open();
    REQUIRE(scheduler->waitForAllTasks(kTimeout));

    const SchedulerStats stats = scheduler->getStatistics();
    CHECK(stats.total == 4);
    CHECK(stats.completed == 2);  // blocker + ok
    CHECK(stats.failed == 1);
    CHECK(stats.cancelled == 1);
    CHECK(stats.pending == 0);
    CHECK(stats.running == 0);
    CHECK(stats.workerCount == 1);
    CHECK(stats.busyWorkers == 0);
    CHECK(!stats.paused);
    CHECK(stats.maxWaitingMs >= stats.avgWaitingMs);
    CHECK(stats.maxExecutionMs >= stats.avgExecutionMs);
    CHECK(stats.maxExecutionMs >= 15.0);  // the 20 ms task
    CHECK(scheduler->getTask(okId)->waitingMs >= 90.0);
    CHECK(scheduler->getTask(blockerId)->status == TaskStatus::Completed);
}

void testInvalidInputHandling() {
    auto scheduler = makeScheduler(1, "invalid_input");

    auto expectInvalid = [&](const std::string& name, int duration) {
        try {
            scheduler->submitTask(name, duration, Priority::Medium);
        } catch (const std::invalid_argument&) {
            return true;
        }
        return false;
    };

    CHECK(expectInvalid("", 100));
    CHECK(expectInvalid("   ", 100));
    CHECK(expectInvalid(std::string(kMaxTaskNameLength + 1, 'x'), 100));
    CHECK(expectInvalid("zero duration", 0));
    CHECK(expectInvalid("negative duration", -5));
    CHECK(expectInvalid("too long", kMaxTaskDurationMs + 1));

    bool nullWorkThrew = false;
    try {
        scheduler->submitCustomTask("no work", Priority::Low, nullptr);
    } catch (const std::invalid_argument&) {
        nullWorkThrew = true;
    }
    CHECK(nullWorkThrew);

    // Rejected tasks must not use up IDs or appear in the registry.
    CHECK(scheduler->getAllTasks().empty());
    CHECK(scheduler->submitTask("valid", 5, Priority::Low) == 1);

    // Invalid worker counts.
    bool zeroWorkers = false;
    try { TaskScheduler bad(0, "test_logs/invalid_zero.log"); }
    catch (const std::invalid_argument&) { zeroWorkers = true; }
    CHECK(zeroWorkers);

    bool tooManyWorkers = false;
    try { TaskScheduler bad(TaskScheduler::kMaxWorkerThreads + 1, "test_logs/invalid_many.log"); }
    catch (const std::invalid_argument&) { tooManyWorkers = true; }
    CHECK(tooManyWorkers);

    // Parsing helpers used by the command-line interface.
    int number = 0;
    CHECK(tryParseInt("  42 ", number) && number == 42);
    CHECK(tryParseInt("-7", number) && number == -7);
    CHECK(!tryParseInt("", number));
    CHECK(!tryParseInt("abc", number));
    CHECK(!tryParseInt("12abc", number));
    CHECK(!tryParseInt("3.5", number));
    CHECK(!tryParseInt("99999999999999999999", number));

    Priority priority = Priority::Low;
    CHECK(parsePriority("high", priority) && priority == Priority::High);
    CHECK(parsePriority(" Medium ", priority) && priority == Priority::Medium);
    CHECK(parsePriority("3", priority) && priority == Priority::Low);
    CHECK(parsePriority("h", priority) && priority == Priority::High);
    CHECK(!parsePriority("urgent", priority));
    CHECK(!parsePriority("", priority));
    CHECK(!parsePriority("4", priority));
}

void testLoadTasksFromFile() {
    auto scheduler = makeScheduler(2, "load_file");

    std::filesystem::create_directories("test_logs");
    const std::string path = "test_logs/sample_input.txt";
    {
        std::ofstream file(path);
        file << "# a comment line\n"
             << "Good task, 20, HIGH\n"
             << "Failing task,30,low,fail\n"
             << "\n"
             << "this line has no commas\n"
             << "Bad duration, abc, HIGH\n"
             << "Zero duration, 0, HIGH\n"
             << "Bad priority, 10, URGENT\n"
             << "Bad flag, 10, LOW, maybe\n"
             << "Too,many,fields,fail,extra\n";
    }

    const LoadResult result = scheduler->loadTasksFromFile(path);
    CHECK(result.loaded == 2);
    CHECK(result.errors.size() == 6);

    REQUIRE(scheduler->waitForAllTasks(kTimeout));
    CHECK(scheduler->getTask(1)->status == TaskStatus::Completed);
    CHECK(scheduler->getTask(2)->status == TaskStatus::Failed);

    bool missingFileThrew = false;
    try {
        scheduler->loadTasksFromFile("test_logs/this_file_does_not_exist.txt");
    } catch (const std::runtime_error&) {
        missingFileThrew = true;
    }
    CHECK(missingFileThrew);

    std::remove(path.c_str());
}

void testGracefulShutdown() {
    Blocker blocker;
    auto scheduler = makeScheduler(1, "shutdown");

    const int runningId = submitBlocker(*scheduler, blocker);
    REQUIRE(blocker.started.wait(kTimeout));

    const int pendingHigh = scheduler->submitTask("pending-high", 5, Priority::High);
    const int pendingLow = scheduler->submitTask("pending-low", 5, Priority::Low);

    // shutdown() blocks until the running task ends, so call it on another thread.
    std::thread stopper([&] { scheduler->shutdown(); });

    // Wait until shutdown has begun; only then release the running task, so
    // the worker can no longer pick up the pending tasks afterwards.
    const bool shutdownStarted =
        waitUntil([&] { return scheduler->isShuttingDown(); }, milliseconds(10000));
    blocker.release.open();
    stopper.join();  // returns only after every worker thread was joined

    REQUIRE(shutdownStarted);
    CHECK(scheduler->getTask(runningId)->status == TaskStatus::Completed);  // not interrupted
    CHECK(scheduler->getTask(pendingHigh)->status == TaskStatus::Cancelled);
    CHECK(scheduler->getTask(pendingLow)->status == TaskStatus::Cancelled);

    const SchedulerStats stats = scheduler->getStatistics();
    CHECK(stats.running == 0);
    CHECK(stats.pending == 0);
    CHECK(stats.busyWorkers == 0);

    // After shutdown no new work is accepted, and a second call is harmless.
    bool rejected = false;
    try {
        scheduler->submitTask("too late", 5, Priority::High);
    } catch (const std::runtime_error&) {
        rejected = true;
    }
    CHECK(rejected);
    scheduler->shutdown();
    CHECK(scheduler->isShuttingDown());
}

void testShutdownWhilePaused() {
    auto scheduler = makeScheduler(2, "shutdown_paused");

    CHECK(scheduler->pause());
    for (int i = 0; i < 3; ++i) {
        scheduler->submitTask("never-started", 5, Priority::Medium);
    }

    // Idle, paused workers must still wake up and exit.
    scheduler->shutdown();

    const SchedulerStats stats = scheduler->getStatistics();
    CHECK(stats.cancelled == 3);
    CHECK(stats.completed == 0);
}

void testDestructorWaitsForRunningTask() {
    Gate started;
    std::atomic<bool> finished{false};

    {
        auto scheduler = makeScheduler(1, "destructor");
        scheduler->submitCustomTask("slow", Priority::Medium, [&] {
            started.open();
            std::this_thread::sleep_for(milliseconds(100));
            finished = true;
        });
        scheduler->submitTask("pending-at-exit", 5, Priority::Low);
        REQUIRE(started.wait(kTimeout));
        // The scheduler is destroyed here without an explicit shutdown() call.
    }

    CHECK(finished.load());  // the destructor waited for the running task
}

void testLoggingToFile() {
    auto scheduler = makeScheduler(2, "logging");
    CHECK(scheduler->isLoggingToFile());

    scheduler->submitTask("log-one", 5, Priority::High);
    scheduler->submitTask("log-two", 5, Priority::Low);
    scheduler->submitTask("log-fail", 5, Priority::Medium, true);
    REQUIRE(scheduler->waitForAllTasks(kTimeout));

    const std::vector<std::string> lines = scheduler->getRecentLogs(200);
    int submitted = 0;
    int completed = 0;
    int failed = 0;
    for (const std::string& line : lines) {
        if (line.find("submitted") != std::string::npos) ++submitted;
        if (line.find(" completed task #") != std::string::npos) ++completed;
        if (line.find(" failed task #") != std::string::npos) ++failed;
    }
    CHECK(submitted == 3);
    CHECK(completed == 2);
    CHECK(failed == 1);

    std::ifstream logFile(scheduler->getLogFilePath());
    CHECK(logFile.is_open());
}

void testSchedulerWorksWithoutLogFile() {
    // An empty path cannot be opened: logging is disabled but nothing breaks.
    TaskScheduler scheduler(1, "");
    CHECK(!scheduler.isLoggingToFile());

    const int id = scheduler.submitTask("no-log", 5, Priority::Medium);
    REQUIRE(scheduler.waitForTask(id, kTimeout));
    CHECK(scheduler.getTask(id)->status == TaskStatus::Completed);
    CHECK(scheduler.getRecentLogs(10).empty());
}

// ---------------------------------------------------------------------------
// Tiny test runner
// ---------------------------------------------------------------------------

void runTest(const char* name, void (*test)()) {
    const int failuresBefore = g_failures;
    std::cout << "[ RUN  ] " << name << std::endl;
    try {
        test();
    } catch (const std::exception& error) {
        std::cerr << "    Unexpected exception: " << error.what() << '\n';
        ++g_failures;
    } catch (...) {
        std::cerr << "    Unexpected unknown exception\n";
        ++g_failures;
    }
    std::cout << (g_failures == failuresBefore ? "[  OK  ] " : "[ FAIL ] ") << name << std::endl;
}

}  // namespace

int main() {
    runTest("Task creation and submission", testTaskCreationAndSubmission);
    runTest("Concurrent submitters get unique IDs", testConcurrentSubmittersGetUniqueIds);
    runTest("Priority-based scheduling", testPriorityBasedScheduling);
    runTest("FIFO order for equal priority", testFifoForEqualPriority);
    runTest("Concurrent task execution", testConcurrentExecution);
    runTest("Pending task cancellation", testPendingTaskCancellation);
    runTest("Pause and resume", testPauseAndResume);
    runTest("Status transitions and measured times", testStatusTransitionsAndTimings);
    runTest("Worker survives task exceptions", testWorkerSurvivesTaskExceptions);
    runTest("Execution statistics", testStatistics);
    runTest("Invalid input handling", testInvalidInputHandling);
    runTest("Loading tasks from a file", testLoadTasksFromFile);
    runTest("Graceful shutdown", testGracefulShutdown);
    runTest("Shutdown while paused", testShutdownWhilePaused);
    runTest("Destructor waits for running task", testDestructorWaitsForRunningTask);
    runTest("Logging to file", testLoggingToFile);
    runTest("Scheduler works without a log file", testSchedulerWorksWithoutLogFile);

    if (g_failures == 0) {
        std::cout << "\nAll scheduler tests passed.\n";
        return 0;
    }
    std::cerr << "\n" << g_failures << " check(s) failed.\n";
    return 1;
}
