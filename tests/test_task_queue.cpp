// Unit tests for Task and TaskQueue. No external test framework is used:
// each test is a function, CHECK/REQUIRE record failures, and the program
// exits with a non-zero code if anything failed (which makes CTest fail).

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>

#include "Task.h"
#include "TaskQueue.h"

namespace {

int g_failures = 0;

#define CHECK(condition)                                                              \
    do {                                                                              \
        if (!(condition)) {                                                           \
            std::cerr << "    CHECK FAILED: " #condition " (line " << __LINE__ << ")\n"; \
            ++g_failures;                                                             \
        }                                                                             \
    } while (false)

// Like CHECK, but leaves the current test function when it fails.
#define REQUIRE(condition)                                                            \
    do {                                                                              \
        if (!(condition)) {                                                           \
            std::cerr << "    REQUIRE FAILED: " #condition " (line " << __LINE__ << ")\n"; \
            ++g_failures;                                                             \
            return;                                                                   \
        }                                                                             \
    } while (false)

using TaskPtr = std::shared_ptr<Task>;

TaskPtr makeTask(int id, Priority priority) {
    return std::make_shared<Task>(id, "task-" + std::to_string(id), 1, priority);
}

// Pops `count` tasks and returns their IDs (the queue must already hold them).
std::vector<int> popIds(TaskQueue& queue, std::size_t count) {
    std::vector<int> ids;
    for (std::size_t i = 0; i < count; ++i) {
        TaskPtr task;
        if (!queue.waitAndPop(task)) {
            break;
        }
        ids.push_back(task->getId());
    }
    return ids;
}

// ---------------------------------------------------------------------------
// Task tests
// ---------------------------------------------------------------------------

void testTaskCreationAndValidation() {
    Task task(7, "  Backup database  ", 250, Priority::High);
    CHECK(task.getId() == 7);
    CHECK(task.getName() == "Backup database");  // trimmed
    CHECK(task.getDurationMs() == 250);
    CHECK(task.getPriority() == Priority::High);
    CHECK(task.getStatus() == TaskStatus::Pending);

    bool threw = false;
    try { Task bad(1, "", 10, Priority::Low); } catch (const std::invalid_argument&) { threw = true; }
    CHECK(threw);

    threw = false;
    try { Task bad(1, "   ", 10, Priority::Low); } catch (const std::invalid_argument&) { threw = true; }
    CHECK(threw);

    threw = false;
    try { Task bad(1, "x", 0, Priority::Low); } catch (const std::invalid_argument&) { threw = true; }
    CHECK(threw);

    threw = false;
    try { Task bad(1, "x", kMaxTaskDurationMs + 1, Priority::Low); }
    catch (const std::invalid_argument&) { threw = true; }
    CHECK(threw);

    threw = false;
    try { Task bad(1, std::string(kMaxTaskNameLength + 1, 'a'), 10, Priority::Low); }
    catch (const std::invalid_argument&) { threw = true; }
    CHECK(threw);
}

void testTaskStatusTransitions() {
    Task task(1, "transition", 1, Priority::Medium);
    CHECK(task.getStatus() == TaskStatus::Pending);

    CHECK(task.tryStart(3));
    CHECK(task.getStatus() == TaskStatus::Running);
    CHECK(task.snapshot().workerId == 3);
    CHECK(!task.tryStart(4));   // cannot start twice
    CHECK(!task.tryCancel());   // cannot cancel a running task

    task.markCompleted();
    CHECK(task.getStatus() == TaskStatus::Completed);
    CHECK(task.waitUntilFinished(std::chrono::milliseconds(0)));

    Task cancelled(2, "cancel me", 1, Priority::Low);
    CHECK(cancelled.tryCancel());
    CHECK(cancelled.getStatus() == TaskStatus::Cancelled);
    CHECK(!cancelled.tryStart(1));  // a cancelled task never starts
    CHECK(!cancelled.tryCancel());  // and cannot be cancelled twice

    Task failed(3, "fail me", 1, Priority::Low);
    CHECK(failed.tryStart(1));
    failed.markFailed("boom");
    CHECK(failed.getStatus() == TaskStatus::Failed);
    CHECK(failed.snapshot().errorMessage == "boom");
}

// ---------------------------------------------------------------------------
// TaskQueue tests
// ---------------------------------------------------------------------------

void testPriorityOrdering() {
    TaskQueue queue;
    CHECK(queue.push(makeTask(1, Priority::Low)));
    CHECK(queue.push(makeTask(2, Priority::High)));
    CHECK(queue.push(makeTask(3, Priority::Medium)));
    CHECK(queue.push(makeTask(4, Priority::High)));
    CHECK(queue.push(makeTask(5, Priority::Low)));
    CHECK(queue.size() == 5);

    // HIGH first (2 then 4, FIFO), then MEDIUM, then LOW (1 then 5, FIFO).
    const std::vector<int> expected = {2, 4, 3, 1, 5};
    CHECK(popIds(queue, 5) == expected);
    CHECK(queue.size() == 0);
}

void testFifoForEqualPriority() {
    TaskQueue queue;
    std::vector<int> expected;
    for (int id = 1; id <= 50; ++id) {
        queue.push(makeTask(id, Priority::Medium));
        expected.push_back(id);
    }
    CHECK(popIds(queue, 50) == expected);
}

void testBlockedConsumerWakesOnPush() {
    TaskQueue queue;
    std::future<int> consumer = std::async(std::launch::async, [&queue] {
        TaskPtr task;
        return queue.waitAndPop(task) ? task->getId() : -1;
    });

    queue.push(makeTask(42, Priority::Medium));
    REQUIRE(consumer.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    CHECK(consumer.get() == 42);
}

void testPauseBlocksAndResumeReleases() {
    TaskQueue queue;
    CHECK(queue.pause());
    CHECK(!queue.pause());  // already paused
    CHECK(queue.isPaused());

    queue.push(makeTask(1, Priority::High));

    std::future<int> consumer = std::async(std::launch::async, [&queue] {
        TaskPtr task;
        return queue.waitAndPop(task) ? task->getId() : -1;
    });

    // While paused the consumer must not receive the task.
    CHECK(consumer.wait_for(std::chrono::milliseconds(150)) == std::future_status::timeout);

    CHECK(queue.resume());
    CHECK(!queue.resume());  // already running
    REQUIRE(consumer.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    CHECK(consumer.get() == 1);
}

void testShutdownWakesBlockedConsumers() {
    TaskQueue queue;
    std::vector<std::future<bool>> consumers;
    for (int i = 0; i < 3; ++i) {
        consumers.push_back(std::async(std::launch::async, [&queue] {
            TaskPtr task;
            return queue.waitAndPop(task);
        }));
    }

    queue.shutdown();
    for (std::future<bool>& consumer : consumers) {
        REQUIRE(consumer.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
        CHECK(!consumer.get());
    }
    CHECK(queue.isShutdown());
    CHECK(!queue.push(makeTask(1, Priority::Low)));  // rejected after shutdown
}

void testCancelledTasksAreSkipped() {
    TaskQueue queue;
    const TaskPtr a = makeTask(1, Priority::Medium);
    const TaskPtr b = makeTask(2, Priority::Medium);
    const TaskPtr c = makeTask(3, Priority::Medium);
    queue.push(a);
    queue.push(b);
    queue.push(c);

    CHECK(b->tryCancel());

    const std::vector<int> expected = {1, 3};
    CHECK(popIds(queue, 2) == expected);
    CHECK(queue.size() == 0);  // the cancelled entry was discarded on the way
}

void testNullTaskRejected() {
    TaskQueue queue;
    bool threw = false;
    try {
        queue.push(nullptr);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    CHECK(threw);
}

void testConcurrentProducersAndConsumers() {
    const int producerCount = 4;
    const int tasksPerProducer = 250;
    const int total = producerCount * tasksPerProducer;
    const int consumerCount = 4;

    TaskQueue queue;
    std::mutex resultMutex;
    std::condition_variable allPopped;
    std::set<int> poppedIds;
    int poppedCount = 0;

    std::vector<std::thread> consumers;
    for (int i = 0; i < consumerCount; ++i) {
        consumers.emplace_back([&] {
            TaskPtr task;
            while (queue.waitAndPop(task)) {
                std::lock_guard<std::mutex> lock(resultMutex);
                poppedIds.insert(task->getId());
                ++poppedCount;
                if (poppedCount == total) {
                    allPopped.notify_all();
                }
            }
        });
    }

    std::vector<std::thread> producers;
    for (int p = 0; p < producerCount; ++p) {
        producers.emplace_back([&queue, p, tasksPerProducer] {
            for (int i = 0; i < tasksPerProducer; ++i) {
                const Priority priority = static_cast<Priority>(i % 3);
                queue.push(makeTask(p * 1000 + i, priority));
            }
        });
    }
    for (std::thread& producer : producers) {
        producer.join();
    }

    bool finished = false;
    {
        std::unique_lock<std::mutex> lock(resultMutex);
        finished = allPopped.wait_for(lock, std::chrono::seconds(20),
                                      [&] { return poppedCount == total; });
    }

    queue.shutdown();  // lets the consumers leave their loop
    for (std::thread& consumer : consumers) {
        consumer.join();
    }

    CHECK(finished);
    CHECK(poppedCount == total);                       // nothing lost
    CHECK(static_cast<int>(poppedIds.size()) == total);  // nothing delivered twice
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
    runTest("Task creation and validation", testTaskCreationAndValidation);
    runTest("Task status transitions", testTaskStatusTransitions);
    runTest("Queue: priority ordering", testPriorityOrdering);
    runTest("Queue: FIFO for equal priority", testFifoForEqualPriority);
    runTest("Queue: blocked consumer wakes on push", testBlockedConsumerWakesOnPush);
    runTest("Queue: pause blocks, resume releases", testPauseBlocksAndResumeReleases);
    runTest("Queue: shutdown wakes blocked consumers", testShutdownWakesBlockedConsumers);
    runTest("Queue: cancelled tasks are skipped", testCancelledTasksAreSkipped);
    runTest("Queue: null task rejected", testNullTaskRejected);
    runTest("Queue: concurrent producers and consumers", testConcurrentProducersAndConsumers);

    if (g_failures == 0) {
        std::cout << "\nAll task queue tests passed.\n";
        return 0;
    }
    std::cerr << "\n" << g_failures << " check(s) failed.\n";
    return 1;
}
