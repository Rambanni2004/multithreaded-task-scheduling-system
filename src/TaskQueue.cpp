#include "TaskQueue.h"

#include <stdexcept>
#include <utility>

bool TaskQueue::push(std::shared_ptr<Task> task) {
    if (!task) {
        throw std::invalid_argument("Cannot push a null task into the queue.");
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (shutdown_) {
            return false;
        }
        const Priority priority = task->getPriority();
        queue_.push(Entry{std::move(task), priority, nextSequence_++});
    }
    // Notify after releasing the lock so the woken worker can take it at once.
    cv_.notify_one();
    return true;
}

bool TaskQueue::waitAndPop(std::shared_ptr<Task>& task) {
    std::unique_lock<std::mutex> lock(mutex_);

    while (true) {
        // The predicate protects against spurious wake-ups.
        cv_.wait(lock, [this] { return shutdown_ || (!paused_ && !queue_.empty()); });

        if (shutdown_) {
            return false;  // pending tasks are handled by the scheduler
        }

        Entry entry = queue_.top();  // top() is const, so this copies the pointer
        queue_.pop();

        // Skip entries that were cancelled while they were waiting.
        if (entry.task->getStatus() != TaskStatus::Pending) {
            continue;
        }

        task = std::move(entry.task);
        return true;
    }
}

bool TaskQueue::pause() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (paused_) {
        return false;
    }
    paused_ = true;
    return true;
}

bool TaskQueue::resume() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!paused_) {
            return false;
        }
        paused_ = false;
    }
    cv_.notify_all();  // wake every worker; each one re-checks the queue
    return true;
}

bool TaskQueue::isPaused() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return paused_;
}

void TaskQueue::shutdown() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        shutdown_ = true;
    }
    cv_.notify_all();
}

bool TaskQueue::isShutdown() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return shutdown_;
}

std::size_t TaskQueue::size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return queue_.size();
}
