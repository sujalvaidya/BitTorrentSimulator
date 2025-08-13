#pragma once
#include <string>
#include <mutex>
#include <iostream>
#include <chrono>
#include <iomanip>
#include <sstream>
#include <fstream>

namespace bittorrent {

// Mutex for thread-safe logging
extern std::mutex log_mutex;

// Log severity levels
enum class LogLevel {
    DEBUG,   // Detailed information for debugging
    INFO,    // General information messages
    WARNING, // Potential issues that don't affect normal operation
    ERROR,   // Errors that affect functionality but don't halt execution
    FATAL    // Severe errors that will cause the program to terminate
};

// Convert LogLevel to string
inline std::string log_level_to_string(LogLevel level) {
    switch (level) {
        case LogLevel::DEBUG:   return "DEBUG";
        case LogLevel::INFO:    return "INFO";
        case LogLevel::WARNING: return "WARNING";
        case LogLevel::ERROR:   return "ERROR";
        case LogLevel::FATAL:   return "FATAL";
        default:                return "UNKNOWN";
    }
}

// Current log level threshold (can be changed at runtime)
extern LogLevel current_log_level;

// Set the current log level
inline void set_log_level(LogLevel level) {
    current_log_level = level;
}

// Thread-safe logger with time, rank, severity, and tag
inline void log_msg(int rank, LogLevel level, const std::string& tag, const std::string& message) {
    // Skip if below current log level
    if (level < current_log_level) return;

    std::lock_guard<std::mutex> guard(log_mutex);
    auto now = std::chrono::system_clock::now();
    auto t_c = std::chrono::system_clock::to_time_t(now);
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()) % 1000;
    std::tm tm;
#ifdef _WIN32
    localtime_s(&tm, &t_c);
#else
    localtime_r(&t_c, &tm);
#endif
    std::ostringstream oss;
    oss << "[" << std::put_time(&tm, "%H:%M:%S") << "." << std::setw(3) << std::setfill('0') << ms.count()
        << "][Rank " << rank << "][" << log_level_to_string(level) << "][" << tag << "] " << message << "\n";
    std::cout << oss.str() << std::flush;
}

} // namespace bittorrent