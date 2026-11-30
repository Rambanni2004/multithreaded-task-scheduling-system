cmake_minimum_required(VERSION 3.10)

project(MultithreadedTaskScheduler VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Single-config generators (Makefiles, Ninja) default to an optimised build.
# Multi-config generators (Visual Studio) pick the configuration with --config.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

find_package(Threads REQUIRED)

# ---------------------------------------------------------------------------
# Core library: everything except main(), shared by the application and tests
# ---------------------------------------------------------------------------
add_library(scheduler_core STATIC
    src/Task.cpp
    src/TaskQueue.cpp
    src/ThreadPool.cpp
    src/TaskScheduler.cpp
    src/Logger.cpp
)
target_include_directories(scheduler_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(scheduler_core PUBLIC Threads::Threads)

# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------
add_executable(task_scheduler src/main.cpp)
target_link_libraries(task_scheduler PRIVATE scheduler_core)

# ---------------------------------------------------------------------------
# Tests (run with: ctest --test-dir build -C Release --output-on-failure)
# ---------------------------------------------------------------------------
enable_testing()

add_executable(test_task_queue tests/test_task_queue.cpp)
target_link_libraries(test_task_queue PRIVATE scheduler_core)

add_executable(test_scheduler tests/test_scheduler.cpp)
target_link_libraries(test_scheduler PRIVATE scheduler_core)

# Tests write their log files into <build>/test_logs, never into the source tree.
add_test(NAME task_queue_tests
         COMMAND test_task_queue
         WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
add_test(NAME scheduler_tests
         COMMAND test_scheduler
         WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
set_tests_properties(task_queue_tests scheduler_tests PROPERTIES TIMEOUT 120)

# ---------------------------------------------------------------------------
# Compiler warnings
# ---------------------------------------------------------------------------
foreach(target scheduler_core task_scheduler test_task_queue test_scheduler)
    if(MSVC)
        target_compile_options(${target} PRIVATE /W4 /utf-8)
    else()
        target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
    endif()
endforeach()
