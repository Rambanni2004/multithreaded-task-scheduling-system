#ifndef TASK_SCHEDULER_H
#define TASK_SCHEDULER_H

#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "Logger.h"
#include "Task.h"
#include "TaskQueue.h"
#include "ThreadPool.h"

enum class CancelResult {
    Cancelled,   // the pending task was cancelled
    NotFound,    // no task with that ID
    NotPending   // task is already running or finished
};

struct SchedulerStats {
    std::size_t total = 0;
    std::size_t pending = 0;
    std::size_t running = 0;
    std::size_t completed = 0;
    std::size_t failed = 0;
    std::size_t cancelled = 0;

    // Averages/maxima are measured, not estimated.
    double avgWaitingMs = 0.0;     // over tasks that have started
    double maxWaitingMs = 0.0;
    double avgExecutionMs = 0.0;   // over completed and failed tasks
    double maxExecutionMs = 0.0;

    std::size_t workerCount = 0;
    std::size_t busyWorkers = 0;
    bool paused = false;
};

// Result of loading tasks from a text file.
struct LoadResult {
    std::size_t loaded = 0;
    std::vector<std::string> errors;  // one message per rejected line
};

// The public face of the system. It owns the logger, the queue and the thread
// pool, keeps a registry of every task ever submitted, and offers the
// operations the command-line menu needs. All public methods are thread-safe.
class TaskScheduler {
public:
    static constexpr std::size_t kMaxWorkerThreads = 64;

    // Throws std::invalid_argument if workerCount is not in 1..kMaxWorkerThreads.
    explicit TaskScheduler(std::size_t workerCount = 4,
                           const std::string& logFilePath = "logs/scheduler.log");

    // Calls shutdown(), so all worker threads are joined.
    ~TaskScheduler();

    TaskScheduler(const TaskScheduler&) = delete;
    TaskScheduler& operator=(const TaskScheduler&) = delete;

    // --- Submitting and cancelling ------------------------------------------

    // Creates a task with a simulated workload and returns its unique ID.
    // Throws std::invalid_argument (bad name/duration) or std::runtime_error
    // (scheduler already shut down). A rejected task does not consume an ID.
    int submitTask(const std::string& name, int durationMs, Priority priority,
                   bool simulateFailure = false);

    // Same as submitTask, but the worker runs `work` instead of sleeping.
    // Mainly useful for tests that need exact control over task behaviour.
    int submitCustomTask(const std::string& name, Priority priority,
                         std::function<void()> work);

    CancelResult cancelTask(int taskId);

    // --- Pause / resume --------------------------------------------------------
    // Pausing only stops NEW tasks from starting; running tasks continue.
    // Both return true if the state changed.
    bool pause();
    bool resume();
    bool isPaused() const;

    // --- Queries ---------------------------------------------------------------
    std::vector<TaskInfo> getAllTasks() const;
    std::vector<TaskInfo> getTasksByStatus(TaskStatus status) const;
    std::optional<TaskInfo> getTask(int taskId) const;
    SchedulerStats getStatistics() const;
    std::vector<WorkerInfo> getWorkerStatus() const;
    std::vector<std::string> getRecentLogs(std::size_t maxLines) const;
    std::size_t getWorkerCount() const;
    bool isLoggingToFile() const;
    const std::string& getLogFilePath() const;

    // --- Waiting (mainly for tests) --------------------------------------------
    // Both return false on timeout. waitForAllTasks covers the tasks that
    // exist when it is called.
    bool waitForTask(int taskId, std::chrono::milliseconds timeout) const;
    bool waitForAllTasks(std::chrono::milliseconds timeout) const;

    // --- File input ----------------------------------------------------------------
    // Each non-empty, non-comment line must look like:
    //     name,duration_ms,priority[,fail]
    // Bad lines are reported in LoadResult::errors; good lines are submitted.
    // Throws std::runtime_error if the file cannot be opened.
    LoadResult loadTasksFromFile(const std::string& path);

    // --- Shutdown ----------------------------------------------------------------------
    // Graceful: no new tasks are accepted, running tasks finish, tasks that
    // never started are cancelled, and every worker thread is joined.
    // Safe to call more than once.
    void shutdown();
    bool isShuttingDown() const { return shuttingDown_.load(); }

private:
    static std::size_t validateWorkerCount(std::size_t workerCount);
    int addTask(const std::string& name, int durationMs, Priority priority,
                bool simulateFailure, std::function<void()> work);
    std::shared_ptr<Task> findTask(int taskId) const;
    std::vector<std::shared_ptr<Task>> copyTasks() const;

    // Declaration order matters: the logger and queue must exist before the
    // pool's threads start using them.
    Logger logger_;
    TaskQueue queue_;
    ThreadPool pool_;

    mutable std::mutex tasksMutex_;  // protects tasks_ and nextTaskId_
    std::map<int, std::shared_ptr<Task>> tasks_;
    int nextTaskId_ = 1;

    std::atomic<bool> shuttingDown_{false};
    std::mutex shutdownMutex_;  // serialises concurrent shutdown() calls
    bool shutdownComplete_ = false;
};

#endif  // TASK_SCHEDULER_H
