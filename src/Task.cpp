#include "Task.h"

#include <algorithm>
#include <cctype>
#include <limits>
#include <stdexcept>
#include <thread>

// ---------------------------------------------------------------------------
// Free helper functions
// ---------------------------------------------------------------------------

const char* toString(Priority priority) {
    switch (priority) {
        case Priority::High:   return "HIGH";
        case Priority::Medium: return "MEDIUM";
        case Priority::Low:    return "LOW";
    }
    return "UNKNOWN";
}

const char* toString(TaskStatus status) {
    switch (status) {
        case TaskStatus::Pending:   return "PENDING";
        case TaskStatus::Running:   return "RUNNING";
        case TaskStatus::Completed: return "COMPLETED";
        case TaskStatus::Failed:    return "FAILED";
        case TaskStatus::Cancelled: return "CANCELLED";
    }
    return "UNKNOWN";
}

bool isFinalStatus(TaskStatus status) {
    return status == TaskStatus::Completed || status == TaskStatus::Failed ||
           status == TaskStatus::Cancelled;
}

std::string trim(const std::string& text) {
    const char* whitespace = " \t\r\n";
    const std::size_t first = text.find_first_not_of(whitespace);
    if (first == std::string::npos) {
        return "";
    }
    const std::size_t last = text.find_last_not_of(whitespace);
    return text.substr(first, last - first + 1);
}

bool tryParseInt(const std::string& text, int& value) {
    const std::string cleaned = trim(text);
    if (cleaned.empty()) {
        return false;
    }
    try {
        std::size_t parsedChars = 0;
        const long long number = std::stoll(cleaned, &parsedChars);
        if (parsedChars != cleaned.size()) {
            return false;  // e.g. "12abc"
        }
        if (number < std::numeric_limits<int>::min() ||
            number > std::numeric_limits<int>::max()) {
            return false;
        }
        value = static_cast<int>(number);
        return true;
    } catch (const std::exception&) {
        return false;  // not a number, or too large for long long
    }
}

bool parsePriority(const std::string& text, Priority& priority) {
    std::string value = trim(text);
    std::transform(value.begin(), value.end(), value.begin(), [](unsigned char c) {
        return static_cast<char>(std::toupper(c));
    });

    if (value == "HIGH" || value == "H" || value == "1") {
        priority = Priority::High;
        return true;
    }
    if (value == "MEDIUM" || value == "M" || value == "2") {
        priority = Priority::Medium;
        return true;
    }
    if (value == "LOW" || value == "L" || value == "3") {
        priority = Priority::Low;
        return true;
    }
    return false;
}

namespace {
double toMilliseconds(Task::Clock::duration duration) {
    return std::chrono::duration<double, std::milli>(duration).count();
}
}  // namespace

// ---------------------------------------------------------------------------
// Task
// ---------------------------------------------------------------------------

Task::Task(int id, std::string name, int durationMs, Priority priority,
           bool simulateFailure, std::function<void()> customWork)
    : id_(id),
      name_(trim(name)),
      durationMs_(durationMs),
      priority_(priority),
      simulateFailure_(simulateFailure),
      customWork_(std::move(customWork)),
      submitTime_(Clock::now()),
      status_(TaskStatus::Pending),
      workerId_(-1) {
    if (name_.empty()) {
        throw std::invalid_argument("Task name must not be empty.");
    }
    if (name_.size() > kMaxTaskNameLength) {
        throw std::invalid_argument("Task name must not be longer than " +
                                    std::to_string(kMaxTaskNameLength) + " characters.");
    }
    if (durationMs_ < 1 || durationMs_ > kMaxTaskDurationMs) {
        throw std::invalid_argument("Task duration must be between 1 and " +
                                    std::to_string(kMaxTaskDurationMs) + " ms.");
    }
}

TaskStatus Task::getStatus() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return status_;
}

bool Task::tryStart(int workerId) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (status_ != TaskStatus::Pending) {
        return false;
    }
    status_ = TaskStatus::Running;
    workerId_ = workerId;
    startTime_ = Clock::now();
    return true;
}

bool Task::tryCancel() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (status_ != TaskStatus::Pending) {
            return false;
        }
        status_ = TaskStatus::Cancelled;
        endTime_ = Clock::now();
    }
    finishedCv_.notify_all();
    return true;
}

void Task::markCompleted() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        status_ = TaskStatus::Completed;
        endTime_ = Clock::now();
    }
    finishedCv_.notify_all();
}

void Task::markFailed(const std::string& errorMessage) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        status_ = TaskStatus::Failed;
        errorMessage_ = errorMessage;
        endTime_ = Clock::now();
    }
    finishedCv_.notify_all();
}

void Task::execute() {
    if (customWork_) {
        customWork_();
        return;
    }

    // Simulated workload: the worker thread sleeps (no busy-waiting).
    std::this_thread::sleep_for(std::chrono::milliseconds(durationMs_));

    if (simulateFailure_) {
        throw std::runtime_error("Simulated failure in task '" + name_ + "'");
    }
}

bool Task::waitUntilFinished(std::chrono::milliseconds timeout) const {
    std::unique_lock<std::mutex> lock(mutex_);
    return finishedCv_.wait_for(lock, timeout, [this] { return isFinalStatus(status_); });
}

TaskInfo Task::snapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    const Clock::time_point now = Clock::now();

    TaskInfo info;
    info.id = id_;
    info.name = name_;
    info.priority = priority_;
    info.status = status_;
    info.durationMs = durationMs_;
    info.simulateFailure = simulateFailure_;
    info.workerId = workerId_;
    info.errorMessage = errorMessage_;

    switch (status_) {
        case TaskStatus::Pending:
            info.waitingMs = toMilliseconds(now - submitTime_);
            break;
        case TaskStatus::Cancelled:
            info.waitingMs = toMilliseconds(endTime_ - submitTime_);
            break;
        case TaskStatus::Running:
            info.waitingMs = toMilliseconds(startTime_ - submitTime_);
            info.executionMs = toMilliseconds(now - startTime_);
            break;
        case TaskStatus::Completed:
        case TaskStatus::Failed:
            info.waitingMs = toMilliseconds(startTime_ - submitTime_);
            info.executionMs = toMilliseconds(endTime_ - startTime_);
            break;
    }
    return info;
}
