#ifndef THREAD_POOL_H
#define THREAD_POOL_H

#include <cstddef>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "Logger.h"
#include "Task.h"
#include "TaskQueue.h"

// Snapshot of one worker thread, used for the status display.
struct WorkerInfo {
    int id = 0;                  // 1-based worker number
    bool busy = false;
    int currentTaskId = -1;      // -1 while idle
    std::string currentTaskName;
    int tasksProcessed = 0;      // completed + failed tasks
};

// Fixed-size pool of worker threads. Each worker repeatedly takes the next
// task from the shared TaskQueue and runs it. Exceptions thrown by a task are
// caught inside the worker, so one failing task never kills a thread.
//
// The pool does not own the queue or the logger; both must outlive it.
class ThreadPool {
public:
    // Starts workerCount threads immediately. Throws std::invalid_argument
    // when workerCount is 0.
    ThreadPool(std::size_t workerCount, TaskQueue& queue, Logger& logger);

    // Calls shutdown(), so every thread is joined.
    ~ThreadPool();

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    // Shuts the queue down and joins all workers. Tasks that are already
    // running are allowed to finish. Safe to call more than once.
    void shutdown();

    std::size_t size() const { return workerStatus_.size(); }
    std::vector<WorkerInfo> getWorkerStatus() const;

private:
    void workerLoop(int workerId);
    void runTask(int workerId, const std::shared_ptr<Task>& task);
    void setWorkerBusy(int workerId, const Task& task);
    void setWorkerIdle(int workerId);

    TaskQueue& queue_;
    Logger& logger_;

    mutable std::mutex statusMutex_;
    std::vector<WorkerInfo> workerStatus_;  // index = workerId - 1
    std::vector<std::thread> workers_;
};

#endif  // THREAD_POOL_H
