#ifndef LOGGER_H
#define LOGGER_H

#include <cstddef>
#include <fstream>
#include <mutex>
#include <string>
#include <vector>

enum class LogLevel { Info, Warning, Error };

// Thread-safe file logger. Every call writes one timestamped line and flushes
// it, so the log is up to date even if the program stops unexpectedly.
// If the file cannot be opened the logger stays silent instead of throwing;
// use isFileOpen() to check.
class Logger {
public:
    // Creates missing parent directories and opens the file in append mode.
    explicit Logger(const std::string& filePath);

    Logger(const Logger&) = delete;
    Logger& operator=(const Logger&) = delete;

    void log(LogLevel level, const std::string& message);
    void info(const std::string& message) { log(LogLevel::Info, message); }
    void warning(const std::string& message) { log(LogLevel::Warning, message); }
    void error(const std::string& message) { log(LogLevel::Error, message); }

    // Returns the last maxLines lines of the log file (oldest first).
    std::vector<std::string> readLastLines(std::size_t maxLines) const;

    bool isFileOpen() const;
    const std::string& getFilePath() const { return filePath_; }

private:
    static const char* levelToString(LogLevel level);
    static std::string currentTimestamp();

    const std::string filePath_;
    mutable std::mutex mutex_;
    std::ofstream file_;
};

#endif  // LOGGER_H
