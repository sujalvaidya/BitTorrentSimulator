#include "../include/logging.h"

namespace bittorrent {

// Initialize the mutex for thread-safe logging
std::mutex log_mutex;

// Default log level (can be changed at runtime)
LogLevel current_log_level = LogLevel::DEBUG;

} // namespace bittorrent