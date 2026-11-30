#include "TaskScheduler.h"

#include <algorithm>
#include <cctype>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <stdexcept>

namespace {

// Splits "a,b,c" into {"a","b","c"} and trims every field.
std::vector<std::string> splitCsvLine(const std::string& line) {
    std::vector<std::string> fields;
    std::stringstream stream(line);
    std::string field;
    while (std::getline(stream, field, ',')) {
        fields.push_back(trim(field));
    }
    return fields;
}

std::string toUpper(std::string text) {
    std::transform(text.begin(), text.end(), text.begin(), [](unsigned char c) {
        return static_cast<char>(std::toupper(c));
    });
    return text;
}

}  // namespace

// ---------------------------------------------------------------------------
// Construction / destruction
// ---------------------------------------------------------------------------

std::size_t TaskScheduler::validateWorkerCount(std::size_t workerCount) {
    if (workerCount < 1 || workerCount > kMaxWorkerThreads) {
        throw std::invalid_argument("Worker thread count must be between 1 and " +
                                    std::to_string(kMaxWorkerThreads) + ".");
    }
    return workerCount;
}

TaskScheduler::TaskScheduler(std::size_t workerCount, const std::string& logFilePath)
    : logger_(logFilePath),
      queue_(),
      pool_(validateWorkerCount(workerCount), queue_, logger_) {
    logger_.info("Scheduler started with " + std::to_string(workerCount) + " worker thread(s)");
}

TaskScheduler::~TaskScheduler() {
    try {
        shutdown();
    } catch (...) {
        // Destructors must not throw.
    }
}

// ---------------------------------------------------------------------------
// Submitting and cancelling
// ---------------------------------------------------------------------------

int TaskScheduler::submitTask(const std::string& name, int durationMs, Priority priority,
                              bool simulateFailure) {
    return addTask(name, durationMs, priority, simulateFailure, nullptr);
}

int TaskScheduler::submitCustomTask(const std::string& name, Priority priority,
                                    std::function<void()> work) {
    if (!work) {
        throw std::invalid_argument("Custom task work must not be empty.");
    }
    return addTask(name, 1, priority, false, std::move(work));
}

int TaskScheduler::addTask(const std::string& name, int durationMs, Priority priority,
                           bool simulateFailure, std::function<void()> work) {
    // The mutex is held until the task is in the queue, so IDs and queue
    // order always match, and shutdown() cannot slip in between.
    std::lock_guard<std::mutex> lock(tasksMutex_);

    if (shuttingDown_.load()) {
        throw std::runtime_error("The scheduler has been shut down and cannot accept new tasks.");
    }

    // Construct first: if validation throws, no ID is consumed.
    auto task = std::make_shared<Task>(nextTaskId_, name, durationMs, priority,
                                       simulateFailure, std::move(work));
    const int taskId = nextTaskId_++;
    tasks_.emplace(taskId, task);
    queue_.push(task);

    logger_.info("Task #" + std::to_string(taskId) + " '" + task->getName() +
                 "' submitted (priority " + toString(priority) + ", duration " +
                 std::to_string(durationMs) + " ms)");
    return taskId;
}

CancelResult TaskScheduler::cancelTask(int taskId) {
    const std::shared_ptr<Task> task = findTask(taskId);
    if (!task) {
        return CancelResult::NotFound;
    }
    // tryCancel() is atomic with respect to a worker's tryStart(): exactly
    // one of the two can win, so a task is never cancelled AND run.
    if (task->tryCancel()) {
        logger_.info("Task #" + std::to_string(taskId) + " '" + task->getName() +
                     "' cancelled while pending");
        return CancelResult::Cancelled;
    }
    return CancelResult::NotPending;
}

// ---------------------------------------------------------------------------
// Pause / resume
// ---------------------------------------------------------------------------

bool TaskScheduler::pause() {
    const bool changed = queue_.pause();
    if (changed) {
        logger_.info("Scheduling paused (running tasks continue)");
    }
    return changed;
}

bool TaskScheduler::resume() {
    const bool changed = queue_.resume();
    if (changed) {
        logger_.info("Scheduling resumed");
    }
    return changed;
}

bool TaskScheduler::isPaused() const {
    return queue_.isPaused();
}

// ---------------------------------------------------------------------------
// Queries
// ---------------------------------------------------------------------------

std::shared_ptr<Task> TaskScheduler::findTask(int taskId) const {
    std::lock_guard<std::mutex> lock(tasksMutex_);
    const auto it = tasks_.find(taskId);
    return it == tasks_.end() ? nullptr : it->second;
}

std::vector<std::shared_ptr<Task>> TaskScheduler::copyTasks() const {
    std::lock_guard<std::mutex> lock(tasksMutex_);
    std::vector<std::shared_ptr<Task>> copy;
    copy.reserve(tasks_.size());
    for (const auto& entry : tasks_) {
        copy.push_back(entry.second);
    }
    return copy;
}

std::vector<TaskInfo> TaskScheduler::getAllTasks() const {
    std::vector<TaskInfo> result;
    for (const std::shared_ptr<Task>& task : copyTasks()) {
        result.push_back(task->snapshot());
    }
    return result;
}

std::vector<TaskInfo> TaskScheduler::getTasksByStatus(TaskStatus status) const {
    std::vector<TaskInfo> result;
    for (const TaskInfo& info : getAllTasks()) {
        if (info.status == status) {
            result.push_back(info);
        }
    }
    return result;
}

std::optional<TaskInfo> TaskScheduler::getTask(int taskId) const {
    const std::shared_ptr<Task> task = findTask(taskId);
    if (!task) {
        return std::nullopt;
    }
    return task->snapshot();
}

SchedulerStats TaskScheduler::getStatistics() const {
    SchedulerStats stats;
    double totalWaiting = 0.0;
    double totalExecution = 0.0;
    std::size_t startedCount = 0;
    std::size_t finishedCount = 0;

    for (const TaskInfo& info : getAllTasks()) {
        ++stats.total;
        switch (info.status) {
            case TaskStatus::Pending:   ++stats.pending;   break;
            case TaskStatus::Running:   ++stats.running;   break;
            case TaskStatus::Completed: ++stats.completed; break;
            case TaskStatus::Failed:    ++stats.failed;    break;
            case TaskStatus::Cancelled: ++stats.cancelled; break;
        }

        // Cancelled and pending tasks never started, so they are excluded
        // from the waiting-time statistics.
        const bool hasStarted = info.status == TaskStatus::Running ||
                                info.status == TaskStatus::Completed ||
                                info.status == TaskStatus::Failed;
        if (hasStarted) {
            ++startedCount;
            totalWaiting += info.waitingMs;
            stats.maxWaitingMs = std::max(stats.maxWaitingMs, info.waitingMs);
        }

        const bool hasFinished = info.status == TaskStatus::Completed ||
                                 info.status == TaskStatus::Failed;
        if (hasFinished) {
            ++finishedCount;
            totalExecution += info.executionMs;
            stats.maxExecutionMs = std::max(stats.maxExecutionMs, info.executionMs);
        }
    }

    if (startedCount > 0) {
        stats.avgWaitingMs = totalWaiting / static_cast<double>(startedCount);
    }
    if (finishedCount > 0) {
        stats.avgExecutionMs = totalExecution / static_cast<double>(finishedCount);
    }

    const std::vector<WorkerInfo> workers = pool_.getWorkerStatus();
    stats.workerCount = workers.size();
    for (const WorkerInfo& worker : workers) {
        if (worker.busy) {
            ++stats.busyWorkers;
        }
    }
    stats.paused = queue_.isPaused();
    return stats;
}

std::vector<WorkerInfo> TaskScheduler::getWorkerStatus() const {
    return pool_.getWorkerStatus();
}

std::vector<std::string> TaskScheduler::getRecentLogs(std::size_t maxLines) const {
    return logger_.readLastLines(maxLines);
}

std::size_t TaskScheduler::getWorkerCount() const {
    return pool_.size();
}

bool TaskScheduler::isLoggingToFile() const {
    return logger_.isFileOpen();
}

const std::string& TaskScheduler::getLogFilePath() const {
    return logger_.getFilePath();
}

// ---------------------------------------------------------------------------
// Waiting helpers
// ---------------------------------------------------------------------------

bool TaskScheduler::waitForTask(int taskId, std::chrono::milliseconds timeout) const {
    const std::shared_ptr<Task> task = findTask(taskId);
    if (!task) {
        return false;
    }
    return task->waitUntilFinished(timeout);
}

bool TaskScheduler::waitForAllTasks(std::chrono::milliseconds timeout) const {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    for (const std::shared_ptr<Task>& task : copyTasks()) {
        auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
        if (remaining < std::chrono::milliseconds(0)) {
            remaining = std::chrono::milliseconds(0);
        }
        if (!task->waitUntilFinished(remaining)) {
            return false;
        }
    }
    return true;
}

// ---------------------------------------------------------------------------
// File input
// ---------------------------------------------------------------------------

LoadResult TaskScheduler::loadTasksFromFile(const std::string& path) {
    std::ifstream input(path);
    if (!input.is_open()) {
        throw std::runtime_error("Cannot open task file: " + path);
    }

    LoadResult result;
    std::string line;
    std::size_t lineNumber = 0;

    while (std::getline(input, line)) {
        ++lineNumber;
        const std::string cleaned = trim(line);
        if (cleaned.empty() || cleaned[0] == '#') {
            continue;  // blank line or comment
        }

        const std::string where = "Line " + std::to_string(lineNumber) + ": ";
        const std::vector<std::string> fields = splitCsvLine(cleaned);

        if (fields.size() < 3 || fields.size() > 4) {
            result.errors.push_back(where + "expected name,duration_ms,priority[,fail]");
            continue;
        }

        int durationMs = 0;
        if (!tryParseInt(fields[1], durationMs)) {
            result.errors.push_back(where + "duration '" + fields[1] + "' is not a number");
            continue;
        }

        Priority priority = Priority::Medium;
        if (!parsePriority(fields[2], priority)) {
            result.errors.push_back(where + "priority '" + fields[2] +
                                    "' must be HIGH, MEDIUM or LOW");
            continue;
        }

        bool simulateFailure = false;
        if (fields.size() == 4) {
            if (toUpper(fields[3]) != "FAIL") {
                result.errors.push_back(where + "optional fourth field must be 'fail'");
                continue;
            }
            simulateFailure = true;
        }

        try {
            submitTask(fields[0], durationMs, priority, simulateFailure);
            ++result.loaded;
        } catch (const std::invalid_argument& error) {
            result.errors.push_back(where + error.what());
        }
    }
    return result;
}

// ---------------------------------------------------------------------------
// Shutdown
// ---------------------------------------------------------------------------

void TaskScheduler::shutdown() {
    // Only one thread performs the shutdown; others wait here and then see
    // that it is already complete.
    std::lock_guard<std::mutex> shutdownLock(shutdownMutex_);
    if (shutdownComplete_) {
        return;
    }

    {
        // Taking tasksMutex_ means any submitTask() already in progress has
        // finished pushing before the flag is set.
        std::lock_guard<std::mutex> lock(tasksMutex_);
        shuttingDown_ = true;
    }
    logger_.info("Shutdown requested: waiting for running tasks to finish");

    // Stops the queue and joins every worker (running tasks complete first).
    pool_.shutdown();

    // Anything still pending never got a worker, so cancel it explicitly.
    std::size_t cancelledCount = 0;
    for (const std::shared_ptr<Task>& task : copyTasks()) {
        if (task->tryCancel()) {
            ++cancelledCount;
        }
    }

    logger_.info("Scheduler shut down. Pending tasks cancelled: " +
                 std::to_string(cancelledCount));
    shutdownComplete_ = true;
}
