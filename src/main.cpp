// Command-line interface for the multithreaded task scheduler.
//
// Usage: task_scheduler [--workers N] [--load FILE] [--help]

#include <algorithm>
#include <cctype>
#include <climits>
#include <cstddef>
#include <exception>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#include "TaskScheduler.h"

namespace {

constexpr std::size_t kDefaultWorkerCount = 4;
constexpr std::size_t kLogLinesToShow = 30;

// ---------------------------------------------------------------------------
// Command-line arguments
// ---------------------------------------------------------------------------

struct Options {
    std::size_t workers = kDefaultWorkerCount;
    std::string taskFile;  // empty = do not load anything
    bool showHelp = false;
};

void printUsage() {
    std::cout << "Usage: task_scheduler [options]\n\n"
              << "Options:\n"
              << "  --workers N    Number of worker threads (1-" << TaskScheduler::kMaxWorkerThreads
              << ", default " << kDefaultWorkerCount << ")\n"
              << "  --load FILE    Submit the tasks listed in FILE at start-up\n"
              << "  --help         Show this help text\n";
}

// Returns false and fills `error` when the arguments are invalid.
bool parseArguments(int argc, char* argv[], Options& options, std::string& error) {
    for (int i = 1; i < argc; ++i) {
        const std::string argument = argv[i];

        if (argument == "--help" || argument == "-h") {
            options.showHelp = true;
        } else if (argument == "--workers") {
            if (i + 1 >= argc) {
                error = "--workers needs a value";
                return false;
            }
            int count = 0;
            if (!tryParseInt(argv[++i], count) || count < 1 ||
                static_cast<std::size_t>(count) > TaskScheduler::kMaxWorkerThreads) {
                error = "--workers must be a number between 1 and " +
                        std::to_string(TaskScheduler::kMaxWorkerThreads);
                return false;
            }
            options.workers = static_cast<std::size_t>(count);
        } else if (argument == "--load") {
            if (i + 1 >= argc) {
                error = "--load needs a file name";
                return false;
            }
            options.taskFile = argv[++i];
        } else {
            error = "unknown option '" + argument + "'";
            return false;
        }
    }
    return true;
}

// ---------------------------------------------------------------------------
// Input helpers. Every prompt re-asks until the input is valid. An empty line
// means "go back" and end-of-input (Ctrl+Z / Ctrl+D) means "quit".
// ---------------------------------------------------------------------------

enum class PromptResult { Value, Back, EndOfInput };

PromptResult promptLine(const std::string& prompt, std::string& line) {
    std::cout << prompt << std::flush;
    if (!std::getline(std::cin, line)) {
        return PromptResult::EndOfInput;
    }
    line = trim(line);
    return line.empty() ? PromptResult::Back : PromptResult::Value;
}

PromptResult promptName(std::string& name) {
    while (true) {
        const PromptResult result = promptLine(
            "Task name (max " + std::to_string(kMaxTaskNameLength) + " characters, empty to go back): ", name);
        if (result != PromptResult::Value) {
            return result;
        }
        if (name.size() <= kMaxTaskNameLength) {
            return PromptResult::Value;
        }
        std::cout << "Invalid name: it is longer than " << kMaxTaskNameLength << " characters.\n";
    }
}

PromptResult promptInt(const std::string& prompt, int minValue, int maxValue, int& value) {
    std::string line;
    while (true) {
        const PromptResult result = promptLine(prompt, line);
        if (result != PromptResult::Value) {
            return result;
        }
        if (tryParseInt(line, value) && value >= minValue && value <= maxValue) {
            return PromptResult::Value;
        }
        std::cout << "Invalid input. Please enter a whole number between " << minValue
                  << " and " << maxValue << ".\n";
    }
}

PromptResult promptPriority(Priority& priority) {
    std::string line;
    while (true) {
        const PromptResult result = promptLine("Priority (1 = HIGH, 2 = MEDIUM, 3 = LOW): ", line);
        if (result != PromptResult::Value) {
            return result;
        }
        if (parsePriority(line, priority)) {
            return PromptResult::Value;
        }
        std::cout << "Invalid priority. Enter 1, 2, 3 or HIGH, MEDIUM, LOW.\n";
    }
}

PromptResult promptYesNo(const std::string& prompt, bool& answer) {
    std::string line;
    while (true) {
        const PromptResult result = promptLine(prompt, line);
        if (result == PromptResult::EndOfInput) {
            return result;
        }
        if (result == PromptResult::Back) {
            answer = false;  // pressing Enter means "no"
            return PromptResult::Value;
        }
        std::string lower = line;
        std::transform(lower.begin(), lower.end(), lower.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (lower == "y" || lower == "yes") {
            answer = true;
            return PromptResult::Value;
        }
        if (lower == "n" || lower == "no") {
            answer = false;
            return PromptResult::Value;
        }
        std::cout << "Please answer y or n.\n";
    }
}

// ---------------------------------------------------------------------------
// Output helpers
// ---------------------------------------------------------------------------

std::string formatMs(double milliseconds) {
    std::ostringstream stream;
    stream << std::fixed << std::setprecision(1) << milliseconds;
    return stream.str();
}

std::string shorten(const std::string& text, std::size_t maxLength) {
    if (text.size() <= maxLength) {
        return text;
    }
    return text.substr(0, maxLength - 3) + "...";
}

void printHeader(const std::string& title) {
    std::cout << "\n=== " << title << " ===\n";
}

void printTaskTable(const std::vector<TaskInfo>& tasks) {
    if (tasks.empty()) {
        std::cout << "No tasks to display.\n";
        return;
    }

    std::cout << std::left << std::setw(5) << "ID" << std::setw(24) << "Name"
              << std::setw(9) << "Priority" << std::setw(11) << "Status" << std::right
              << std::setw(10) << "Dur(ms)" << std::setw(12) << "Wait(ms)" << std::setw(12)
              << "Exec(ms)" << std::setw(8) << "Worker" << '\n';
    std::cout << std::string(91, '-') << '\n';

    for (const TaskInfo& task : tasks) {
        const std::string worker = task.workerId > 0 ? std::to_string(task.workerId) : "-";
        std::cout << std::left << std::setw(5) << task.id << std::setw(24)
                  << shorten(task.name, 23) << std::setw(9) << toString(task.priority)
                  << std::setw(11) << toString(task.status) << std::right << std::setw(10)
                  << task.durationMs << std::setw(12) << formatMs(task.waitingMs)
                  << std::setw(12) << formatMs(task.executionMs) << std::setw(8) << worker
                  << '\n';
    }

    // Failed tasks get an extra line with the reason.
    for (const TaskInfo& task : tasks) {
        if (task.status == TaskStatus::Failed) {
            std::cout << "  Task " << task.id << " failed: " << task.errorMessage << '\n';
        }
    }
}

void printWorkerTable(const std::vector<WorkerInfo>& workers) {
    std::cout << "\nWorker threads:\n";
    std::cout << std::left << std::setw(9) << "Worker" << std::setw(8) << "State"
              << std::setw(28) << "Current task" << std::right << std::setw(12) << "Processed"
              << '\n';
    std::cout << std::string(57, '-') << '\n';
    for (const WorkerInfo& worker : workers) {
        const std::string current =
            worker.busy ? "#" + std::to_string(worker.currentTaskId) + " " +
                              shorten(worker.currentTaskName, 22)
                        : "-";
        std::cout << std::left << std::setw(9) << worker.id << std::setw(8)
                  << (worker.busy ? "BUSY" : "IDLE") << std::setw(28) << current << std::right
                  << std::setw(12) << worker.tasksProcessed << '\n';
    }
}

void printMenu() {
    std::cout << "\n========================================\n"
              << "   MULTITHREADED TASK SCHEDULING SYSTEM\n"
              << "========================================\n\n"
              << "1. Add Task\n"
              << "2. View All Tasks\n"
              << "3. View Pending Tasks\n"
              << "4. View Running Tasks\n"
              << "5. View Completed Tasks\n"
              << "6. Cancel Task\n"
              << "7. Pause Scheduling\n"
              << "8. Resume Scheduling\n"
              << "9. View Execution Statistics\n"
              << "10. View Execution Logs\n"
              << "0. Exit\n\n"
              << "Enter your choice: " << std::flush;
}

// ---------------------------------------------------------------------------
// Menu actions. Each returns false only when input ended (EOF).
// ---------------------------------------------------------------------------

bool handleAddTask(TaskScheduler& scheduler) {
    std::string name;
    PromptResult result = promptName(name);
    if (result == PromptResult::EndOfInput) return false;
    if (result == PromptResult::Back) return true;

    int durationMs = 0;
    result = promptInt("Execution duration in ms (1-" + std::to_string(kMaxTaskDurationMs) +
                           ", empty to go back): ",
                       1, kMaxTaskDurationMs, durationMs);
    if (result == PromptResult::EndOfInput) return false;
    if (result == PromptResult::Back) return true;

    Priority priority = Priority::Medium;
    result = promptPriority(priority);
    if (result == PromptResult::EndOfInput) return false;
    if (result == PromptResult::Back) return true;

    bool simulateFailure = false;
    if (promptYesNo("Simulate a failure for this task? (y/N): ", simulateFailure) ==
        PromptResult::EndOfInput) {
        return false;
    }

    try {
        const int id = scheduler.submitTask(name, durationMs, priority, simulateFailure);
        std::cout << "Task #" << id << " '" << name << "' submitted with priority "
                  << toString(priority) << ".\n";
    } catch (const std::exception& error) {
        std::cout << "Could not add task: " << error.what() << '\n';
    }
    return true;
}

void handleViewAll(const TaskScheduler& scheduler) {
    printHeader("ALL TASKS");
    printTaskTable(scheduler.getAllTasks());
}

void handleViewPending(const TaskScheduler& scheduler) {
    std::vector<TaskInfo> pending = scheduler.getTasksByStatus(TaskStatus::Pending);
    // Show them in the order they will run: priority first, then submission order.
    std::stable_sort(pending.begin(), pending.end(), [](const TaskInfo& a, const TaskInfo& b) {
        return static_cast<int>(a.priority) > static_cast<int>(b.priority);
    });
    printHeader("PENDING TASKS (in execution order)");
    printTaskTable(pending);
    if (scheduler.isPaused()) {
        std::cout << "\nScheduling is PAUSED: pending tasks will not start until resumed.\n";
    }
}

void handleViewRunning(const TaskScheduler& scheduler) {
    printHeader("RUNNING TASKS");
    printTaskTable(scheduler.getTasksByStatus(TaskStatus::Running));
    printWorkerTable(scheduler.getWorkerStatus());
}

void handleViewCompleted(const TaskScheduler& scheduler) {
    std::vector<TaskInfo> finished = scheduler.getTasksByStatus(TaskStatus::Completed);
    const std::vector<TaskInfo> failed = scheduler.getTasksByStatus(TaskStatus::Failed);
    finished.insert(finished.end(), failed.begin(), failed.end());
    std::sort(finished.begin(), finished.end(),
              [](const TaskInfo& a, const TaskInfo& b) { return a.id < b.id; });
    printHeader("COMPLETED AND FAILED TASKS");
    printTaskTable(finished);
}

bool handleCancel(TaskScheduler& scheduler) {
    int taskId = 0;
    const PromptResult result =
        promptInt("Enter the ID of the pending task to cancel (empty to go back): ", 1, INT_MAX, taskId);
    if (result == PromptResult::EndOfInput) return false;
    if (result == PromptResult::Back) return true;

    switch (scheduler.cancelTask(taskId)) {
        case CancelResult::Cancelled:
            std::cout << "Task #" << taskId << " was cancelled.\n";
            break;
        case CancelResult::NotFound:
            std::cout << "No task with ID " << taskId << " exists.\n";
            break;
        case CancelResult::NotPending:
            std::cout << "Task #" << taskId
                      << " cannot be cancelled because it is not pending anymore.\n";
            break;
    }
    return true;
}

void handlePause(TaskScheduler& scheduler) {
    if (scheduler.pause()) {
        std::cout << "Scheduling paused. Running tasks continue; no new task will start.\n";
    } else {
        std::cout << "Scheduling is already paused.\n";
    }
}

void handleResume(TaskScheduler& scheduler) {
    if (scheduler.resume()) {
        std::cout << "Scheduling resumed.\n";
    } else {
        std::cout << "Scheduling is not paused.\n";
    }
}

void handleStatistics(const TaskScheduler& scheduler) {
    const SchedulerStats stats = scheduler.getStatistics();
    printHeader("EXECUTION STATISTICS");
    std::cout << "Scheduling state    : " << (stats.paused ? "PAUSED" : "ACTIVE") << '\n'
              << "Total tasks         : " << stats.total << '\n'
              << "  Pending           : " << stats.pending << '\n'
              << "  Running           : " << stats.running << '\n'
              << "  Completed         : " << stats.completed << '\n'
              << "  Failed            : " << stats.failed << '\n'
              << "  Cancelled         : " << stats.cancelled << '\n'
              << "Average waiting time: " << formatMs(stats.avgWaitingMs) << " ms\n"
              << "Maximum waiting time: " << formatMs(stats.maxWaitingMs) << " ms\n"
              << "Average run time    : " << formatMs(stats.avgExecutionMs) << " ms\n"
              << "Maximum run time    : " << formatMs(stats.maxExecutionMs) << " ms\n"
              << "Worker threads      : " << stats.workerCount << " (" << stats.busyWorkers
              << " busy)\n";
    printWorkerTable(scheduler.getWorkerStatus());
}

void handleLogs(const TaskScheduler& scheduler) {
    printHeader("EXECUTION LOG (last " + std::to_string(kLogLinesToShow) + " lines)");
    if (!scheduler.isLoggingToFile()) {
        std::cout << "Logging is disabled because " << scheduler.getLogFilePath()
                  << " could not be opened.\n";
        return;
    }
    const std::vector<std::string> lines = scheduler.getRecentLogs(kLogLinesToShow);
    if (lines.empty()) {
        std::cout << "The log is empty.\n";
    }
    for (const std::string& line : lines) {
        std::cout << line << '\n';
    }
    std::cout << "\nFull log file: " << scheduler.getLogFilePath() << '\n';
}

void loadInitialTasks(TaskScheduler& scheduler, const std::string& path) {
    try {
        const LoadResult result = scheduler.loadTasksFromFile(path);
        std::cout << "Loaded " << result.loaded << " task(s) from " << path << ".\n";
        for (const std::string& problem : result.errors) {
            std::cout << "  Skipped - " << problem << '\n';
        }
    } catch (const std::exception& error) {
        std::cout << "Could not load tasks: " << error.what() << '\n';
    }
}

}  // namespace

int main(int argc, char* argv[]) {
    Options options;
    std::string argumentError;
    if (!parseArguments(argc, argv, options, argumentError)) {
        std::cerr << "Error: " << argumentError << "\n\n";
        printUsage();
        return 1;
    }
    if (options.showHelp) {
        printUsage();
        return 0;
    }

    try {
        TaskScheduler scheduler(options.workers);

        std::cout << "Started " << scheduler.getWorkerCount() << " worker thread(s).\n";
        if (!scheduler.isLoggingToFile()) {
            std::cout << "Warning: cannot write to " << scheduler.getLogFilePath()
                      << ". Execution logging is disabled.\n";
        }
        if (!options.taskFile.empty()) {
            loadInitialTasks(scheduler, options.taskFile);
        }

        bool running = true;
        while (running) {
            printMenu();

            std::string input;
            if (!std::getline(std::cin, input)) {
                std::cout << "\nInput closed. Exiting.\n";
                break;
            }

            int choice = -1;
            if (!tryParseInt(input, choice)) {
                std::cout << "Invalid choice. Please enter a number from the menu.\n";
                continue;
            }

            switch (choice) {
                case 1:  running = handleAddTask(scheduler); break;
                case 2:  handleViewAll(scheduler); break;
                case 3:  handleViewPending(scheduler); break;
                case 4:  handleViewRunning(scheduler); break;
                case 5:  handleViewCompleted(scheduler); break;
                case 6:  running = handleCancel(scheduler); break;
                case 7:  handlePause(scheduler); break;
                case 8:  handleResume(scheduler); break;
                case 9:  handleStatistics(scheduler); break;
                case 10: handleLogs(scheduler); break;
                case 0:  running = false; break;
                default:
                    std::cout << "Invalid choice. Please enter a number from the menu.\n";
                    break;
            }
            if (!running && choice != 0) {
                std::cout << "\nInput closed. Exiting.\n";
            }
        }

        std::cout << "\nShutting down. Waiting for running tasks to finish...\n";
        scheduler.shutdown();
        const SchedulerStats stats = scheduler.getStatistics();
        std::cout << "All worker threads stopped. Completed: " << stats.completed
                  << ", failed: " << stats.failed << ", cancelled: " << stats.cancelled << ".\n"
                  << "Goodbye!\n";
    } catch (const std::exception& error) {
        std::cerr << "Fatal error: " << error.what() << '\n';
        return 1;
    }
    return 0;
}
