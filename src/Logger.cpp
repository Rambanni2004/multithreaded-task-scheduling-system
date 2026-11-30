#include "Logger.h"

#include <chrono>
#include <ctime>
#include <deque>
#include <filesystem>
#include <iomanip>
#include <sstream>

Logger::Logger(const std::string& filePath) : filePath_(filePath) {
    try {
        const std::filesystem::path path(filePath_);
        if (path.has_parent_path()) {
            std::filesystem::create_directories(path.parent_path());
        }
    } catch (const std::exception&) {
        // Ignore: opening the file below will simply fail and disable logging.
    }
    file_.open(filePath_, std::ios::out | std::ios::app);
}

const char* Logger::levelToString(LogLevel level) {
    switch (level) {
        case LogLevel::Info:    return "INFO ";
        case LogLevel::Warning: return "WARN ";
        case LogLevel::Error:   return "ERROR";
    }
    return "INFO ";
}

// Must be called while holding mutex_: std::localtime returns a pointer to
// shared static storage, and the logger mutex is what makes the call safe.
std::string Logger::currentTimestamp() {
    const auto now = std::chrono::system_clock::now();
    const std::time_t seconds = std::chrono::system_clock::to_time_t(now);
    const auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(
                            now.time_since_epoch()).count() % 1000;

    std::tm localTime{};
#if defined(_MSC_VER)
    localtime_s(&localTime, &seconds);
#else
    localTime = *std::localtime(&seconds);
#endif

    std::ostringstream stream;
    stream << std::put_time(&localTime, "%Y-%m-%d %H:%M:%S") << '.' << std::setfill('0')
           << std::setw(3) << millis;
    return stream.str();
}

void Logger::log(LogLevel level, const std::string& message) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!file_.is_open()) {
        return;
    }
    file_ << currentTimestamp() << " [" << levelToString(level) << "] " << message << '\n';
    file_.flush();
}

std::vector<std::string> Logger::readLastLines(std::size_t maxLines) const {
    std::lock_guard<std::mutex> lock(mutex_);

    std::deque<std::string> lastLines;
    std::ifstream input(filePath_);
    std::string line;
    while (std::getline(input, line)) {
        lastLines.push_back(line);
        if (lastLines.size() > maxLines) {
            lastLines.pop_front();
        }
    }
    return std::vector<std::string>(lastLines.begin(), lastLines.end());
}

bool Logger::isFileOpen() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return file_.is_open();
}
