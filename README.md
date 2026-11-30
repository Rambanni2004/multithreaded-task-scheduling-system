# Multithreaded Task Scheduling System

A command-line task scheduler written in C++17 that demonstrates concurrent execution, priority-based scheduling, thread synchronization, and task lifecycle management. The application uses simulated workloads to illustrate how a worker pool processes tasks.

## Features

- Configurable thread pool (1–64 workers; default: 4).
- High, medium and low priority scheduling.
- Task submission, status tracking and cancellation of pending tasks.
- Pause and resume scheduling without interrupting running tasks.
- Execution statistics, including waiting time, execution time and worker activity.
- File-based task submission and execution logging.
- Simulated task failures and graceful shutdown.

## Architecture

| Component | Responsibility |
| --- | --- |
| Task | Task data and lifecycle |
| TaskQueue | Priority-based pending task queue |
| ThreadPool | Concurrent worker execution |
| TaskScheduler | Task management, statistics and coordination |
| Logger | Execution logging |
| main | Interactive command-line interface |

## Technologies

C++17, STL, threads, mutexes, condition variables, CMake and CTest.

## Project structure

```text
examples/       Sample task inputs
include/        C++ headers
src/            Application implementation
tests/          Automated tests
CMakeLists.txt  Build and test configuration
LICENSE         Project license
```

## Build and run

Requirements: a C++17-compatible compiler (GCC, Clang or MSVC), CMake 3.10 or newer, and Git if cloning.

```bash
git clone https://github.com/Rambanni2004/multithreaded-task-scheduling-system.git
cd multithreaded-task-scheduling-system
cmake -S . -B build
cmake --build build --config Release
```

Linux/macOS (single-config generator):

```bash
./build/task_scheduler --workers 4
```

Windows PowerShell (Visual Studio generator):

```powershell
.\build\Release\task_scheduler.exe --workers 4
```

For a single-config Windows generator, the executable is normally in the build directory instead.

## Usage

Use the interactive menu to add tasks, view pending or running tasks, cancel pending tasks, pause or resume scheduling, and inspect statistics or logs. Select 0 to exit.

The optional `--load FILE` argument submits tasks from a text file at startup. Each non-comment line uses the format `name,duration_ms,priority[,fail]`. Use `--help` to display command-line options.

Logs are written to `logs/scheduler.log` relative to the working directory when file logging is available.

## Testing

```bash
ctest --test-dir build -C Release --output-on-failure
```

The CMake configuration registers task queue and scheduler test executables.

## Limitations

The interactive application uses simulated workloads rather than operating-system process scheduling. Running tasks are not forcibly interrupted by cancellation or pause. Task history is maintained in memory; execution logs are written to a file.

## License

See [LICENSE](LICENSE).
