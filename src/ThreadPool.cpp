#include "ThreadPool.h"

#include <chrono>
#include <exception>
#include <iomanip>
#include <sstream>
#include <stdexcept>

namespace {
std::string formatMs(double milliseconds) {
    std::ostringstream stream;
    stream << std::fixed << std::setprecision(1) << milliseconds << " ms";
    return stream.str();
}
}  // namespace

ThreadPool::ThreadPool(std::size_t workerCount, TaskQueue& queue, Logger& logger)
    : queue_(queue), logger_(logger) {
    if (workerCount == 0) {
        throw std::invalid_argument("The thread pool needs at least one worker thread.");
    }

    // Fill the status table before any thread starts so workers never see a
    // half-built vector.
    workerStatus_.resize(workerCount);
    for (std::size_t i = 0; i < workerCount; ++i) {
        workerStatus_[i].id = static_cast<int>(i) + 1;
    }

    try {
        for (std::size_t i = 0; i < workerCount; ++i) {
            workers_.emplace_back(&ThreadPool::workerLoop, this, static_cast<int>(i) + 1);
        }
    } catch (...) {
        // Thread creation failed half-way: stop the threads that did start,
        // otherwise their destructors would call std::terminate.
        shutdown();
        throw;
    }
}

ThreadPool::~ThreadPool() {
    shutdown();
}

void ThreadPool::shutdown() {
    queue_.shutdown();  // wakes all workers blocked in waitAndPop()
    for (std::thread& worker : workers_) {
        if (worker.joinable()) {
            worker.join();
        }
    }
}

std::vector<WorkerInfo> ThreadPool::getWorkerStatus() const {
    std::lock_guard<std::mutex> lock(statusMutex_);
    return workerStatus_;
}

void ThreadPool::workerLoop(int workerId) {
    logger_.info("Worker " + std::to_string(workerId) + " started");

    std::shared_ptr<Task> task;
    while (queue_.waitAndPop(task)) {
        // The task may have been cancelled between waitAndPop() and here.
        if (task->tryStart(workerId)) {
            runTask(workerId, task);
        }
        task.reset();
    }

    logger_.info("Worker " + std::to_string(workerId) + " stopped");
}

void ThreadPool::runTask(int workerId, const std::shared_ptr<Task>& task) {
    const std::string workerLabel = "Worker " + std::to_string(workerId);
    const std::string taskLabel = "task #" + std::to_string(task->getId()) + " '" +
                                  task->getName() + "'";

    setWorkerBusy(workerId, *task);
    logger_.info(workerLabel + " started " + taskLabel + " (waited " +
                 formatMs(task->snapshot().waitingMs) + ")");

    const Task::Clock::time_point begin = Task::Clock::now();
    bool succeeded = true;
    std::string errorMessage;

    // Nothing thrown by the task may escape the worker thread.
    try {
        task->execute();
    } catch (const std::exception& error) {
        succeeded = false;
        errorMessage = error.what();
    } catch (...) {
        succeeded = false;
        errorMessage = "Unknown error";
    }

    const double elapsedMs =
        std::chrono::duration<double, std::milli>(Task::Clock::now() - begin).count();

    // Order matters: free the worker and write the log line first, then
    // publish the final status. Anyone who waits for the task to finish
    // therefore also sees an idle worker and the finished log entry.
    setWorkerIdle(workerId);
    if (succeeded) {
        logger_.info(workerLabel + " completed " + taskLabel + " in " + formatMs(elapsedMs));
        task->markCompleted();
    } else {
        logger_.error(workerLabel + " failed " + taskLabel + " after " + formatMs(elapsedMs) +
                      ": " + errorMessage);
        task->markFailed(errorMessage);
    }
}

void ThreadPool::setWorkerBusy(int workerId, const Task& task) {
    std::lock_guard<std::mutex> lock(statusMutex_);
    WorkerInfo& info = workerStatus_[static_cast<std::size_t>(workerId) - 1];
    info.busy = true;
    info.currentTaskId = task.getId();
    info.currentTaskName = task.getName();
}

void ThreadPool::setWorkerIdle(int workerId) {
    std::lock_guard<std::mutex> lock(statusMutex_);
    WorkerInfo& info = workerStatus_[static_cast<std::size_t>(workerId) - 1];
    info.busy = false;
    info.currentTaskId = -1;
    info.currentTaskName.clear();
    ++info.tasksProcessed;
}
