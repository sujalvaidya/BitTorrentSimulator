#include "../include/tracker.h"
#include "../include/logging.h"
#include "../include/message_tags.h"
#include <mpi.h>
#include <cassert>
#include <sstream>
#include <thread>
#include <chrono>

namespace bittorrent {

Tracker::Tracker(int numPeers_) : numPeers(numPeers_) {
    fileCompletePeers.resize(NUM_FILES);
    peerStats.resize(numPeers);
    
    // Initialize peer activity timestamps
    for (int peer = 0; peer < numPeers; ++peer) {
        peerStats[peer].lastActive = std::chrono::steady_clock::now();
        peerStats[peer].isActive = true;
    }
}

// Helper to check if all peers have all their wanted files (all segments)
bool Tracker::allSatisfied() const {
    std::lock_guard<std::mutex> lock(const_cast<std::mutex&>(segment_mutex));
    
    for (int peer = 0; peer < numPeers; ++peer) {
        // Skip inactive peers
        if (!isPeerActive(peer)) continue;
        
        for (int fileIdx : peerWants[peer]) {
            bool hasAll = true;
            for (int segIdx = 0; segIdx < SEGMENTS_PER_FILE; ++segIdx) {
                std::string segName = segment_name(fileIdx, segIdx);
                if (segmentOwners.find(segName) == segmentOwners.end() || 
                    !segmentOwners.at(segName).count(peer))
                    hasAll = false;
            }
            if (!hasAll) return false;
        }
    }
    return true;
}

bool Tracker::isPeerActive(int peer) const {
    std::lock_guard<std::mutex> lock(const_cast<std::mutex&>(stats_mutex));
    return peerStats[peer].isActive;
}

void Tracker::updatePeerActivity(int peer) {
    std::lock_guard<std::mutex> lock(stats_mutex);
    peerStats[peer].lastActive = std::chrono::steady_clock::now();
    peerStats[peer].isActive = true;
}

void Tracker::handleWhoHasRequest(int peer) {
    int data[2];
    MPI_Recv(data, 2, MPI_INT, peer, MsgTag::REQUEST_WHO_HAS, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    int fileIdx = data[0], segIdx = data[1];
    std::string segmentName = segment_name(fileIdx, segIdx);
    
    std::vector<int> owners;
    {
        std::lock_guard<std::mutex> lock(segment_mutex);
        // Check if segment exists in our mapping
        if (segmentOwners.find(segmentName) != segmentOwners.end()) {
            for (auto& o : segmentOwners[segmentName]) {
                // Only include active peers
                if (isPeerActive(o)) {
                    owners.push_back(o);
                }
            }
        }
    }
    
    int sz = static_cast<int>(owners.size());
    MPI_Send(&sz, 1, MPI_INT, peer, MsgTag::ACKNOWLEDGEMENT, MPI_COMM_WORLD);
    if (sz > 0) {
        MPI_Send(owners.data(), sz, MPI_INT, peer, MsgTag::ACKNOWLEDGEMENT, MPI_COMM_WORLD);
    }
    
    updatePeerActivity(peer - 1); // Update that this peer is active
    
    log_msg(0, LogLevel::DEBUG, "QUERY", "Peer " + std::to_string(peer-1) +
        " asked for owners of " + segmentName +
        ". Owners: " + [&](){std::ostringstream oss; for(auto x:owners) oss << x << " "; return oss.str();}());
}

void Tracker::handleNotifyGotSegment(int peer) {
    int data[3];
    MPI_Recv(data, 3, MPI_INT, peer, MsgTag::NOTIFY_GOT_SEG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    int fileIdx = data[0], segIdx = data[1], gotFrom = data[2];
    std::string segmentName = segment_name(fileIdx, segIdx);
    
    {
        std::lock_guard<std::mutex> lock_segment(segment_mutex);
        // Update segment owners
        segmentOwners[segmentName].insert(peer-1);
        
        // Check if peer completed file
        bool complete = true;
        for (int s = 0; s < SEGMENTS_PER_FILE; ++s) {
            std::string segName = segment_name(fileIdx, s);
            if (segmentOwners.find(segName) == segmentOwners.end() || 
                !segmentOwners[segName].count(peer-1)) {
                complete = false;
                break;
            }
        }
        if (complete) fileCompletePeers[fileIdx].insert(peer-1);
    }
    
    {
        std::lock_guard<std::mutex> lock_stats(stats_mutex);
        // Use enhanced PeerStat methods to record metrics
        peerStats[peer-1].recordDownload(segmentName, fileIdx, segIdx);
        peerStats[gotFrom].recordUpload(segmentName);
        
        // Update rates for real-time metrics
        peerStats[peer-1].updateRates();
        peerStats[gotFrom].updateRates();
    }
    
    // Update peer activity
    updatePeerActivity(peer - 1);
    updatePeerActivity(gotFrom);
    
    log_msg(0, LogLevel::INFO, "NOTIFY", "Peer " + std::to_string(peer-1) +
        " received " + segmentName +
        " from Peer " + std::to_string(gotFrom));
}

void Tracker::handlePeerDone(int peer) {
    int dummy;
    MPI_Recv(&dummy, 1, MPI_INT, peer, MsgTag::PEER_DONE, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    
    {
        std::lock_guard<std::mutex> lock(stats_mutex);
        // Record completion time and calculate final rates
        peerStats[peer-1].recordCompletion();
    }
    
    log_msg(0, LogLevel::INFO, "DONE", "Peer " + std::to_string(peer-1) + " reports done.");
}

void Tracker::handleRarityRequest(int peer) {
    // Peer is requesting rarity information for selecting downloads
    int fileIdx;
    MPI_Recv(&fileIdx, 1, MPI_INT, peer, MsgTag::REQUEST_RARITY, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    
    std::vector<SegmentRarity> rarities;
    
    {
        std::lock_guard<std::mutex> lock(segment_mutex);
        // Calculate rarity for each segment in this file
        for (int segIdx = 0; segIdx < SEGMENTS_PER_FILE; ++segIdx) {
            std::string segmentName = segment_name(fileIdx, segIdx);
            
            SegmentRarity segRarity;
            segRarity.fileIdx = fileIdx;
            segRarity.segIdx = segIdx;
            
            // Count how many active peers have this segment
            int count = 0;
            if (segmentOwners.find(segmentName) != segmentOwners.end()) {
                for (auto& o : segmentOwners[segmentName]) {
                    if (isPeerActive(o)) {
                        count++;
                    }
                }
            }
            segRarity.rarityScore = count;
            rarities.push_back(segRarity);
        }
    }
    
    // Send the number of rarity entries
    int size = static_cast<int>(rarities.size());
    MPI_Send(&size, 1, MPI_INT, peer, MsgTag::ACKNOWLEDGEMENT, MPI_COMM_WORLD);
    
    // Send the rarity data as flattened array: fileIdx, segIdx, rarityScore, fileIdx, segIdx, rarityScore, ...
    if (size > 0) {
        std::vector<int> rarityData(size * 3);
        for (int i = 0; i < size; ++i) {
            rarityData[i*3] = rarities[i].fileIdx;
            rarityData[i*3+1] = rarities[i].segIdx;
            rarityData[i*3+2] = rarities[i].rarityScore;
        }
        MPI_Send(rarityData.data(), size * 3, MPI_INT, peer, MsgTag::ACKNOWLEDGEMENT, MPI_COMM_WORLD);
    }
    
    updatePeerActivity(peer - 1);
    log_msg(0, LogLevel::DEBUG, "RARITY", "Peer " + std::to_string(peer-1) + 
            " requested rarity information for file " + FILE_NAMES[fileIdx]);
}

void Tracker::printSummary() const {
    log_msg(0, LogLevel::INFO, "SUMMARY", "==== Simulation Summary ====");
    
    // Track total uploads/downloads for verification
    int totalUploads = 0;
    int totalDownloads = 0;
    
    // Performance statistics across all peers
    double totalTime = 0.0;
    double maxUploadRate = 0.0;
    double maxDownloadRate = 0.0;
    double avgUploadRate = 0.0;
    double avgDownloadRate = 0.0;
    
    log_msg(0, LogLevel::INFO, "PERFORMANCE", "--- Detailed Performance Metrics ---");
    
    for (int peer = 0; peer < numPeers; ++peer) {
        // Calculate final rates for this peer
        const_cast<PeerStat&>(peerStats[peer]).updateRates();
        
        std::ostringstream basicStats;
        int uploads = peerStats[peer].getTotalUploads();
        int downloads = peerStats[peer].getTotalDownloads();
        
        totalUploads += uploads;
        totalDownloads += downloads;
        
        std::string status = peerStats[peer].isActive ? "active" : "inactive";
        
        basicStats << "Peer " << peer << " (" << status << "): Uploaded " << uploads
            << ", Downloaded " << downloads 
            << " (Unique segments: up=" << peerStats[peer].uploaded.size()
            << ", down=" << peerStats[peer].downloaded.size() << ")";
        log_msg(0, LogLevel::INFO, "STATS", basicStats.str());
        
        // Now print detailed performance stats
        std::ostringstream perfStats;
        double sessionTime = peerStats[peer].getSessionDuration();
        totalTime += sessionTime;
        
        // Get the rates
        double upRate = peerStats[peer].uploadRate;
        double downRate = peerStats[peer].downloadRate;
        
        // Update max rates
        maxUploadRate = std::max(maxUploadRate, upRate);
        maxDownloadRate = std::max(maxDownloadRate, downRate);
        
        // Add to averages
        avgUploadRate += upRate;
        avgDownloadRate += downRate;
        
        perfStats << "Peer " << peer << " Performance:"
                  << " Session time: " << std::fixed << std::setprecision(2) << sessionTime << "s"
                  << " | Upload rate: " << std::fixed << std::setprecision(2) << upRate << " segments/s"
                  << " | Download rate: " << std::fixed << std::setprecision(2) << downRate << " segments/s"
                  << " | Upload Latency: " << std::fixed << std::setprecision(2) 
                  << peerStats[peer].avgUploadLatency << "ms"
                  << " | Download Latency: " << std::fixed << std::setprecision(2) 
                  << peerStats[peer].avgDownloadLatency << "ms";
        log_msg(0, LogLevel::INFO, "PERF", perfStats.str());
    }
    
    // Calculate network-wide averages
    avgUploadRate /= numPeers;
    avgDownloadRate /= numPeers;
    double avgSessionTime = totalTime / numPeers;
    
    // Print network-wide stats
    std::ostringstream networkStats;
    networkStats << "Network Performance Summary:"
                << " Avg Session Time: " << std::fixed << std::setprecision(2) << avgSessionTime << "s"
                << " | Avg Upload Rate: " << std::fixed << std::setprecision(2) << avgUploadRate << " segments/s"
                << " | Avg Download Rate: " << std::fixed << std::setprecision(2) << avgDownloadRate << " segments/s"
                << " | Max Upload Rate: " << std::fixed << std::setprecision(2) << maxUploadRate << " segments/s"
                << " | Max Download Rate: " << std::fixed << std::setprecision(2) << maxDownloadRate << " segments/s";
    log_msg(0, LogLevel::INFO, "NETWORK", networkStats.str());
    
    // Verify that total uploads equals total downloads
    log_msg(0, LogLevel::INFO, "TOTAL", "Total uploads: " + std::to_string(totalUploads) + 
            ", Total downloads: " + std::to_string(totalDownloads));
    
    for (int fileIdx = 0; fileIdx < NUM_FILES; ++fileIdx) {
        std::ostringstream oss;
        oss << "File " << FILE_NAMES[fileIdx] << ": complete in peers [";
        for (auto p : fileCompletePeers[fileIdx]) oss << p << " ";
        oss << "]";
        log_msg(0, LogLevel::INFO, "FILESTATE", oss.str());
    }
    log_msg(0, LogLevel::INFO, "END", "==== End of Simulation ====");
}

void Tracker::run() {
    // Step 1: Receive initial segment registrations from peers
    for (int peer = 1; peer <= numPeers; ++peer) {
        int buf[NUM_FILES * SEGMENTS_PER_FILE] = {0};
        MPI_Recv(buf, NUM_FILES * SEGMENTS_PER_FILE, MPI_INT, peer, MsgTag::REGISTER_SEGMENTS, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        
        {
            std::lock_guard<std::mutex> lock(segment_mutex);
            for (int fileIdx = 0; fileIdx < NUM_FILES; ++fileIdx) {
                for (int segIdx = 0; segIdx < SEGMENTS_PER_FILE; ++segIdx) {
                    int owns = buf[fileIdx * SEGMENTS_PER_FILE + segIdx];
                    if (owns) {
                        segmentOwners[segment_name(fileIdx, segIdx)].insert(peer-1);
                    }
                }
            }
        }
        
        updatePeerActivity(peer - 1);
        log_msg(0, LogLevel::DEBUG, "REGISTRATION", "Received segments from Peer " + std::to_string(peer-1));
    }

    // Step 2: Receive wanted files from peers
    for (int peer = 1; peer <= numPeers; ++peer) {
        int wantBuf[NUM_FILES] = {0};
        MPI_Recv(wantBuf, NUM_FILES, MPI_INT, peer, MsgTag::REGISTER_WANTS, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        log_msg(0, LogLevel::INFO, "WANTS", "Peer " + std::to_string(peer-1) + " wants: " + [&](){
            std::ostringstream oss;
            for (int i = 0; i < NUM_FILES; ++i) if(wantBuf[i]) oss << FILE_NAMES[i] << " ";
            return oss.str();
        }());
    }

    // Step 3: Serve requests until all peers satisfied
    int donePeers = 0;
    while (!allSatisfied() || donePeers < numPeers) {
        MPI_Status status;
        int flag = 0;
        MPI_Iprobe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &flag, &status);
        if (!flag) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            continue;
        }
        int peer = status.MPI_SOURCE;
        
        // Check for communication errors with MPI_Iprobe
        if (peer < 0 || peer > numPeers) {
            log_msg(0, LogLevel::ERROR, "ERROR", "Invalid peer rank detected: " + std::to_string(peer));
            continue;
        }
        
        switch (status.MPI_TAG) {
            case MsgTag::REQUEST_WHO_HAS:
                handleWhoHasRequest(peer);
                break;
            
            case MsgTag::NOTIFY_GOT_SEG:
                handleNotifyGotSegment(peer);
                break;
            
            case MsgTag::PEER_DONE:
                handlePeerDone(peer);
                ++donePeers;
                break;

            case MsgTag::REQUEST_RARITY:
                handleRarityRequest(peer);
                break;
            
            default:
                log_msg(0, LogLevel::ERROR, "ERROR", "Unknown tag from Peer " + std::to_string(peer-1));
                int dummy;
                MPI_Recv(&dummy, 1, MPI_INT, peer, status.MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                break;
        }
        
        // Check for peer timeouts
        auto currentTime = std::chrono::steady_clock::now();
        for (int p = 0; p < numPeers; ++p) {
            std::lock_guard<std::mutex> lock(stats_mutex);
            auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                currentTime - peerStats[p].lastActive).count();
            
            // Mark peer as inactive if we haven't heard from it in a while (30 seconds)
            if (elapsed > 30 && peerStats[p].isActive) {
                peerStats[p].isActive = false;
                log_msg(0, LogLevel::WARNING, "TIMEOUT", "Peer " + std::to_string(p) + " appears to be inactive");
            }
        }
    }

    // Step 4: Tell peers to close
    for (int peer = 1; peer <= numPeers; ++peer) {
        // Only send close message to active peers
        if (isPeerActive(peer - 1)) {
            MPI_Send(nullptr, 0, MPI_BYTE, peer, MsgTag::CLOSE_CONNECTION, MPI_COMM_WORLD);
        }
    }
    
    printSummary();
}

} // namespace bittorrent