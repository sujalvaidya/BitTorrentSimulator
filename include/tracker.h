#pragma once
#include "../config/config.h"
#include "../include/logging.h"
#include <vector>
#include <set>
#include <map>
#include <string>
#include <unordered_map>
#include <mutex>
#include <atomic>
#include <chrono>

namespace bittorrent {

struct SegmentInfo {
    int fileIdx;
    int segIdx;
    std::set<int> owners; // ranks of owners
};

struct PeerStat {
    // Track unique segments for backward compatibility
    std::set<std::string> uploaded;   // Segment names uploaded
    std::set<std::string> downloaded; // Segment names downloaded
    
    // Track actual upload/download counts (new)
    std::unordered_map<std::string, int> uploadCounts;  // Segment name → count
    std::unordered_map<std::string, int> downloadCounts; // Segment name → count
    
    // Track peer health status
    bool isActive;
    std::chrono::time_point<std::chrono::steady_clock> lastActive;
    
    // Time-based performance metrics
    std::chrono::time_point<std::chrono::steady_clock> sessionStartTime;
    std::chrono::time_point<std::chrono::steady_clock> lastUploadTime;
    std::chrono::time_point<std::chrono::steady_clock> lastDownloadTime;
    std::chrono::time_point<std::chrono::steady_clock> sessionEndTime;
    
    // Advanced performance metrics
    double uploadRate{0.0};       // segments per second
    double downloadRate{0.0};     // segments per second
    double avgUploadLatency{0.0}; // average time between uploads in ms
    double avgDownloadLatency{0.0}; // average time between downloads in ms
    int uploadPeakCount{0};       // max segments uploaded in a time window
    int downloadPeakCount{0};     // max segments downloaded in a time window
    
    // Track connection quality
    int failedUploadAttempts{0};  // number of times peer failed to upload
    int failedDownloadAttempts{0}; // number of times peer failed to download
    
    // Default constructor
    PeerStat() : 
        isActive(true), 
        lastActive(std::chrono::steady_clock::now()),
        sessionStartTime(std::chrono::steady_clock::now()),
        lastUploadTime(std::chrono::steady_clock::now()),
        lastDownloadTime(std::chrono::steady_clock::now()) {}
    
    // Copy constructor
    PeerStat(const PeerStat& other) : 
        uploaded(other.uploaded),
        downloaded(other.downloaded),
        uploadCounts(other.uploadCounts),
        downloadCounts(other.downloadCounts),
        isActive(other.isActive),
        lastActive(other.lastActive),
        sessionStartTime(other.sessionStartTime),
        lastUploadTime(other.lastUploadTime),
        lastDownloadTime(other.lastDownloadTime),
        sessionEndTime(other.sessionEndTime),
        uploadRate(other.uploadRate),
        downloadRate(other.downloadRate),
        avgUploadLatency(other.avgUploadLatency),
        avgDownloadLatency(other.avgDownloadLatency),
        uploadPeakCount(other.uploadPeakCount),
        downloadPeakCount(other.downloadPeakCount),
        failedUploadAttempts(other.failedUploadAttempts),
        failedDownloadAttempts(other.failedDownloadAttempts) {}
    
    // Move constructor
    PeerStat(PeerStat&& other) noexcept :
        uploaded(std::move(other.uploaded)),
        downloaded(std::move(other.downloaded)),
        uploadCounts(std::move(other.uploadCounts)),
        downloadCounts(std::move(other.downloadCounts)),
        isActive(other.isActive),
        lastActive(other.lastActive),
        sessionStartTime(other.sessionStartTime),
        lastUploadTime(other.lastUploadTime),
        lastDownloadTime(other.lastDownloadTime),
        sessionEndTime(other.sessionEndTime),
        uploadRate(other.uploadRate),
        downloadRate(other.downloadRate),
        avgUploadLatency(other.avgUploadLatency),
        avgDownloadLatency(other.avgDownloadLatency),
        uploadPeakCount(other.uploadPeakCount),
        downloadPeakCount(other.downloadPeakCount),
        failedUploadAttempts(other.failedUploadAttempts),
        failedDownloadAttempts(other.failedDownloadAttempts) {}
    
    // Copy assignment operator
    PeerStat& operator=(const PeerStat& other) {
        if (this != &other) {
            uploaded = other.uploaded;
            downloaded = other.downloaded;
            uploadCounts = other.uploadCounts;
            downloadCounts = other.downloadCounts;
            isActive = other.isActive;
            lastActive = other.lastActive;
            sessionStartTime = other.sessionStartTime;
            lastUploadTime = other.lastUploadTime;
            lastDownloadTime = other.lastDownloadTime;
            sessionEndTime = other.sessionEndTime;
            uploadRate = other.uploadRate;
            downloadRate = other.downloadRate;
            avgUploadLatency = other.avgUploadLatency;
            avgDownloadLatency = other.avgDownloadLatency;
            uploadPeakCount = other.uploadPeakCount;
            downloadPeakCount = other.downloadPeakCount;
            failedUploadAttempts = other.failedUploadAttempts;
            failedDownloadAttempts = other.failedDownloadAttempts;
        }
        return *this;
    }
    
    // Move assignment operator
    PeerStat& operator=(PeerStat&& other) noexcept {
        if (this != &other) {
            uploaded = std::move(other.uploaded);
            downloaded = std::move(other.downloaded);
            uploadCounts = std::move(other.uploadCounts);
            downloadCounts = std::move(other.downloadCounts);
            isActive = other.isActive;
            lastActive = other.lastActive;
            sessionStartTime = other.sessionStartTime;
            lastUploadTime = other.lastUploadTime;
            lastDownloadTime = other.lastDownloadTime;
            sessionEndTime = other.sessionEndTime;
            uploadRate = other.uploadRate;
            downloadRate = other.downloadRate;
            avgUploadLatency = other.avgUploadLatency;
            avgDownloadLatency = other.avgDownloadLatency;
            uploadPeakCount = other.uploadPeakCount;
            downloadPeakCount = other.downloadPeakCount;
            failedUploadAttempts = other.failedUploadAttempts;
            failedDownloadAttempts = other.failedDownloadAttempts;
        }
        return *this;
    }
    
    // Get total upload/download counts
    int getTotalUploads() const {
        int total = 0;
        for (const auto& pair : uploadCounts) {
            total += pair.second;
        }
        return total;
    }
    
    int getTotalDownloads() const {
        int total = 0;
        for (const auto& pair : downloadCounts) {
            total += pair.second;
        }
        return total;
    }
    
    // Calculate session duration in seconds
    double getSessionDuration() const {
        auto endTime = isActive ? std::chrono::steady_clock::now() : sessionEndTime;
        return std::chrono::duration<double>(endTime - sessionStartTime).count();
    }
    
    // Calculate upload and download rates
    void updateRates() {
        double duration = getSessionDuration();
        if (duration > 0) {
            uploadRate = getTotalUploads() / duration;
            downloadRate = getTotalDownloads() / duration;
        }
    }
    
    // Record a successful upload
    void recordUpload(const std::string& segmentName) {
        auto now = std::chrono::steady_clock::now();
        auto latency = std::chrono::duration_cast<std::chrono::milliseconds>(
            now - lastUploadTime).count();
            
        // Update average upload latency using moving average
        if (getTotalUploads() > 0) {
            avgUploadLatency = (avgUploadLatency * (getTotalUploads() - 1) + latency) / getTotalUploads();
        } else {
            avgUploadLatency = latency;
        }
        
        lastUploadTime = now;
        uploaded.insert(segmentName);
        uploadCounts[segmentName]++;
    }
    
    // Record a successful download
    void recordDownload(const std::string& segmentName, int fileIdx, int segIdx) {
        auto now = std::chrono::steady_clock::now();
        auto latency = std::chrono::duration_cast<std::chrono::milliseconds>(
            now - lastDownloadTime).count();
            
        // Update average download latency using moving average
        if (getTotalDownloads() > 0) {
            avgDownloadLatency = (avgDownloadLatency * (getTotalDownloads() - 1) + latency) / getTotalDownloads();
        } else {
            avgDownloadLatency = latency;
        }
        
        lastDownloadTime = now;
        downloaded.insert(segmentName);
        downloadCounts[segmentName]++;
    }
    
    // Record peer completion
    void recordCompletion() {
        sessionEndTime = std::chrono::steady_clock::now();
        updateRates();
    }
};

class Tracker {
public:
    Tracker(int numPeers);
    void run();
    
    // New method to get rarity information for segments
    struct SegmentRarity {
        int fileIdx;
        int segIdx;
        int rarityScore; // Number of peers that have this segment - lower is rarer
    };

private:
    // fileIdx, segIdx -> set of owners (peer ranks)
    std::map<std::string, std::set<int>> segmentOwners;
    std::vector<std::set<int>> fileCompletePeers; // which peers have all segments for a file
    std::vector<PeerStat> peerStats;
    int numPeers;
    std::mutex stats_mutex;
    std::mutex segment_mutex;
    
    // Helper methods
    bool allSatisfied() const;
    void printSummary() const;
    void handleWhoHasRequest(int peer);
    void handleNotifyGotSegment(int peer);
    void handlePeerDone(int peer);
    void updatePeerActivity(int peer);
    bool isPeerActive(int peer) const;
    void handleRarityRequest(int peer); // New method to handle rarity information requests
};

} // namespace bittorrent