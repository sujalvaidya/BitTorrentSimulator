#pragma once
#include "../include/logging.h"
#include <vector>
#include <set>
#include <string>
#include <mutex>
#include <atomic>
#include <condition_variable>
#include <queue>

namespace bittorrent {

class Peer {
public:
    Peer(int rank);
    void run();

private:
    int rank; // peer id (0-based, not the MPI rank)
    std::vector<std::vector<bool>> have; // [file][segment]
    std::set<std::pair<int, int>> needed; // (fileIdx, segIdx) needed
    std::vector<int> wantFiles;
    
    // Adaptive strategy variables
    enum class PeerSelectionStrategy {
        RANDOM,     // Select a random peer that has the segment
        RAREST_FIRST // Select the rarest segment first
    };
    PeerSelectionStrategy currentStrategy = PeerSelectionStrategy::RAREST_FIRST;
    // PeerSelectionStrategy currentStrategy = PeerSelectionStrategy::RANDOM;
    
    // Thread synchronization primitives
    std::mutex have_mutex;
    std::mutex needed_mutex;
    std::mutex log_mutex;
    std::atomic<bool> shutdown_flag{false};
    
    // Request queue for improved parallel serving
    struct SegmentRequest {
        int sourceRank;
        int fileIdx;
        int segIdx;
        int requesterRank;
    };
    std::queue<SegmentRequest> request_queue;
    std::mutex queue_mutex;
    std::condition_variable queue_cv;
    
    // Thread-safe operations
    bool all_wanted_segments_obtained() const;
    bool has_segment(int fileIdx, int segIdx) const;
    void mark_segment_obtained(int fileIdx, int segIdx);
    void register_with_tracker();
    void download_loop();
    void serve_loop();
    void process_segment_request(const SegmentRequest& req);
    void notify_tracker_done();
    
    // Rarest-first strategy methods
    std::pair<int, int> select_rarest_segment(); // returns (fileIdx, segIdx)
    
    // Thread-safe logging
    void log(LogLevel level, const std::string& category, const std::string& message) const;
};

} // namespace bittorrent