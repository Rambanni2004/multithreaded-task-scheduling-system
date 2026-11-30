#ifndef TASK_QUEUE_H
#define TASK_QUEUE_H

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <queue>
#include <vector>

#include "Task.h"

// Thread-safe priority queue of tasks.
//
// Ordering rules:
//   1. HIGH before MEDIUM before LOW.
//   2. Tasks with the same priority leave the queue in the order they were
//      pushed (FIFO). A sequence number guarantees this, because
//      std::priority_queue alone is not stable.
//
// Worker threads block inside waitAndPop() on a condition variable, so there
// is no busy-waiting. Pausing stops tasks from leaving the queue; shutdown
// wakes every waiting worker so it can exit.
class TaskQueue {
public:
    TaskQueue() = default;
    TaskQueue(const TaskQueue&) = delete;
    TaskQueue& operator=(const TaskQueue&) = delete;

    // Adds a task. Returns false if the queue has been shut down.
    // Throws std::invalid_argument for a null pointer.
    bool push(std::shared_ptr<Task> task);

    // Blocks until a pending task is available (and the queue is not paused).
    // Returns false once the queue is shut down. Tasks that were cancelled
    // while waiting are silently skipped. The task's status is NOT changed
    // here; the caller must call Task::tryStart().
    bool waitAndPop(std::shared_ptr<Task>& task);

    // Return true if the state actually changed.
    bool pause();
    bool resume();
    bool isPaused() const;

    // After shutdown, push() fails and waitAndPop() returns false.
    void shutdown();
    bool isShutdown() const;

    // Number of entries still stored. May include cancelled tasks that have
    // not been discarded yet, so use the scheduler for exact counts.
    std::size_t size() const;

private:
    struct Entry {
        std::shared_ptr<Task> task;
        Priority priority;
        std::uint64_t sequence;
    };

    // "a is less urgent than b" -> b leaves the queue first.
    struct EntryCompare {
        bool operator()(const Entry& a, const Entry& b) const {
            if (a.priority != b.priority) {
                return static_cast<int>(a.priority) < static_cast<int>(b.priority);
            }
            return a.sequence > b.sequence;  // smaller sequence = pushed earlier
        }
    };

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::priority_queue<Entry, std::vector<Entry>, EntryCompare> queue_;
    bool paused_ = false;
    bool shutdown_ = false;
    std::uint64_t nextSequence_ = 0;
};

#endif  // TASK_QUEUE_H
