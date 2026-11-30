#ifndef TASK_H
#define TASK_H

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <string>

// ---------------------------------------------------------------------------
// Basic types
// ---------------------------------------------------------------------------

// Higher numeric value = more urgent. The queue relies on this ordering.
enum class Priority { Low = 0, Medium = 1, High = 2 };

enum class TaskStatus { Pending, Running, Completed, Failed, Cancelled };

// Limits used when validating new tasks.
constexpr std::size_t kMaxTaskNameLength = 50;
constexpr int kMaxTaskDurationMs = 60000;  // 60 seconds

const char* toString(Priority priority);
const char* toString(TaskStatus status);

// True for Completed, Failed and Cancelled (the task will never change again).
bool isFinalStatus(TaskStatus status);

// ---------------------------------------------------------------------------
// Small input helpers shared by the CLI, the file loader and the tests
// ---------------------------------------------------------------------------

// Removes leading and trailing whitespace.
std::string trim(const std::string& text);

// Parses a whole string as an int. Returns false for empty text, trailing
// characters ("12abc") or values outside the int range.
bool tryParseInt(const std::string& text, int& value);

// Accepts HIGH/MEDIUM/LOW (any case), H/M/L, or 1/2/3 (1 = HIGH).
bool parsePriority(const std::string& text, Priority& priority);

// ---------------------------------------------------------------------------
// TaskInfo: a plain copy of a task's state at one moment (safe to print)
// ---------------------------------------------------------------------------
struct TaskInfo {
    int id = 0;
    std::string name;
    Priority priority = Priority::Medium;
    TaskStatus status = TaskStatus::Pending;
    int durationMs = 0;          // requested (simulated) duration
    bool simulateFailure = false;
    int workerId = -1;           // -1 until a worker picks the task up
    double waitingMs = 0.0;      // time spent waiting in the queue
    double executionMs = 0.0;    // measured run time
    std::string errorMessage;    // only set for failed tasks
};

// ---------------------------------------------------------------------------
// Task: one unit of work. Immutable fields are set once in the constructor;
// the changing state (status, timestamps) is protected by an internal mutex,
// so a Task can safely be shared between the CLI thread and worker threads.
// ---------------------------------------------------------------------------
class Task {
public:
    using Clock = std::chrono::steady_clock;

    // Throws std::invalid_argument for an empty/too long name or a duration
    // outside 1..kMaxTaskDurationMs. If customWork is given, it is executed
    // instead of the default simulated workload (used mainly by the tests).
    Task(int id, std::string name, int durationMs, Priority priority,
         bool simulateFailure = false, std::function<void()> customWork = nullptr);

    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;

    // Immutable data (no locking needed)
    int getId() const { return id_; }
    const std::string& getName() const { return name_; }
    int getDurationMs() const { return durationMs_; }
    Priority getPriority() const { return priority_; }

    TaskStatus getStatus() const;

    // Pending -> Running. Returns false if the task is no longer pending
    // (for example it was cancelled just before a worker picked it up).
    bool tryStart(int workerId);

    // Pending -> Cancelled. Returns false if the task already started/finished.
    bool tryCancel();

    // Running -> Completed / Failed
    void markCompleted();
    void markFailed(const std::string& errorMessage);

    // Runs the simulated workload. May throw (simulated failure or custom work).
    void execute();

    // Blocks until the task is Completed, Failed or Cancelled, or the timeout
    // expires. Returns true if the task reached a final status.
    bool waitUntilFinished(std::chrono::milliseconds timeout) const;

    TaskInfo snapshot() const;

private:
    const int id_;
    const std::string name_;
    const int durationMs_;
    const Priority priority_;
    const bool simulateFailure_;
    const std::function<void()> customWork_;
    const Clock::time_point submitTime_;

    mutable std::mutex mutex_;
    mutable std::condition_variable finishedCv_;
    TaskStatus status_;
    int workerId_;
    Clock::time_point startTime_;
    Clock::time_point endTime_;
    std::string errorMessage_;
};

#endif  // TASK_H
