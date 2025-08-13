#include "../include/peer.h"
#include "../include/tracker.h"
#include "../include/logging.h"
#include "../include/message_tags.h"
#include <mpi.h>
#include <thread>
#include <chrono>
#include <random>
#include <cstring>
#include <algorithm>

namespace bittorrent {

Peer::Peer(int rank_) : rank(rank_) {
    // Initialize what we have
    have.resize(NUM_FILES, std::vector<bool>(SEGMENTS_PER_FILE, false));
    for (int fileIdx = 0; fileIdx < NUM_FILES; ++fileIdx)
        for (int seg : peerOwnedSegments[rank][fileIdx])
            have[fileIdx][seg] = true;
    wantFiles = peerWants[rank];
    for (int fileIdx : wantFiles) {
        for (int segIdx = 0; segIdx < SEGMENTS_PER_FILE; ++segIdx) {
            if (!have[fileIdx][segIdx])
                needed.insert({fileIdx, segIdx});
        }
    }
}

// Thread-safe logging wrapper
void Peer::log(LogLevel level, const std::string& category, const std::string& message) const {
    std::lock_guard<std::mutex> lock(const_cast<std::mutex&>(log_mutex));
    log_msg(rank+1, level, category, message);
}

// Thread-safe check if all wanted segments are obtained
bool Peer::all_wanted_segments_obtained() const {
    std::lock_guard<std::mutex> lock(const_cast<std::mutex&>(needed_mutex));
    return needed.empty();
}

// Thread-safe check if peer has a segment
bool Peer::has_segment(int fileIdx, int segIdx) const {
    std::lock_guard<std::mutex> lock(const_cast<std::mutex&>(have_mutex));
    return have[fileIdx][segIdx];
}

// Thread-safe marking of segment as obtained
void Peer::mark_segment_obtained(int fileIdx, int segIdx) {
    {
        std::lock_guard<std::mutex> lock_have(have_mutex);
        have[fileIdx][segIdx] = true;
    }
    {
        std::lock_guard<std::mutex> lock_needed(needed_mutex);
        needed.erase({fileIdx, segIdx});
    }
}

// Selects the rarest segment that we need based on tracker information
std::pair<int, int> Peer::select_rarest_segment() {
    std::lock_guard<std::mutex> lock(needed_mutex);
    if (needed.empty()) return {-1, -1}; // Nothing needed
    
    // Map to track rarity of each needed segment
    std::map<std::pair<int, int>, int> segmentRarityMap;
    
    // Initialize with a high default value (all segments we need start as equally rare)
    for (const auto& segment : needed) {
        segmentRarityMap[segment] = 999; // High default value
    }
    
    // Organize needed segments by file
    std::map<int, std::vector<int>> fileToSegments;
    for (const auto& segment : needed) {
        fileToSegments[segment.first].push_back(segment.second);
    }
    
    // Request rarity information for each file we need segments from
    for (const auto& [fileIdx, segments] : fileToSegments) {
        // Ask tracker for rarity information
        int request = fileIdx;
        MPI_Send(&request, 1, MPI_INT, 0, MsgTag::REQUEST_RARITY, MPI_COMM_WORLD);
        
        // Receive number of segments with rarity info
        int numSegments;
        MPI_Recv(&numSegments, 1, MPI_INT, 0, MsgTag::ACKNOWLEDGEMENT, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        
        if (numSegments > 0) {
            // Receive rarity data
            std::vector<int> rarityData(numSegments * 3);
            MPI_Recv(rarityData.data(), numSegments * 3, MPI_INT, 0, MsgTag::ACKNOWLEDGEMENT, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            
            // Process each segment's rarity
            for (int i = 0; i < numSegments; ++i) {
                int segFileIdx = rarityData[i*3];
                int segIdx = rarityData[i*3+1];
                int rarityScore = rarityData[i*3+2];
                
                // Update our map if we need this segment
                std::pair<int, int> segKey(segFileIdx, segIdx);
                if (needed.count(segKey) > 0) {
                    segmentRarityMap[segKey] = rarityScore;
                }
            }
        }
    }
    
    // Find the rarest segment we need (lowest rarityScore)
    std::pair<int, int> rarestSegment = *needed.begin(); // Default to first needed segment
    int lowestRarity = segmentRarityMap[rarestSegment];
    
    for (const auto& [segment, rarity] : segmentRarityMap) {
        if (rarity < lowestRarity) {
            lowestRarity = rarity;
            rarestSegment = segment;
        }
    }
    
    log(LogLevel::DEBUG, "RAREST", "Selected rarest segment " + segment_name(rarestSegment.first, rarestSegment.second) + 
         " with score " + std::to_string(lowestRarity));
    
    return rarestSegment;
}

void Peer::register_with_tracker() {
    // Send segments owned
    int segBuf[NUM_FILES * SEGMENTS_PER_FILE] = {0};
    {
        std::lock_guard<std::mutex> lock(have_mutex);
        for (int fileIdx = 0; fileIdx < NUM_FILES; ++fileIdx)
            for (int segIdx = 0; segIdx < SEGMENTS_PER_FILE; ++segIdx)
                segBuf[fileIdx * SEGMENTS_PER_FILE + segIdx] = have[fileIdx][segIdx] ? 1 : 0;
    }
    MPI_Send(segBuf, NUM_FILES * SEGMENTS_PER_FILE, MPI_INT, 0, MsgTag::REGISTER_SEGMENTS, MPI_COMM_WORLD);
    
    // Send wanted files
    int wantBuf[NUM_FILES] = {0};
    for (int idx : wantFiles) wantBuf[idx] = 1;
    MPI_Send(wantBuf, NUM_FILES, MPI_INT, 0, MsgTag::REGISTER_WANTS, MPI_COMM_WORLD);

    log(LogLevel::INFO, "REGISTER", "Registered segments and wants with tracker");
}

void Peer::notify_tracker_done() {
    int dummy = 0;
    MPI_Send(&dummy, 1, MPI_INT, 0, MsgTag::PEER_DONE, MPI_COMM_WORLD);
    log(LogLevel::INFO, "DONE", "Notified tracker of completion");
}

// Process a segment request from the request queue
void Peer::process_segment_request(const SegmentRequest& req) {
    int ack = 0;
    if (has_segment(req.fileIdx, req.segIdx)) {
        ack = 1;
        log(LogLevel::DEBUG, "SERVE", "Sent " + segment_name(req.fileIdx, req.segIdx) + 
            " to Peer " + std::to_string(req.requesterRank));
    } else {
        log(LogLevel::WARNING, "NOSEG", "Does NOT have " + segment_name(req.fileIdx, req.segIdx) + 
            " for Peer " + std::to_string(req.requesterRank));
    }
    MPI_Send(&ack, 1, MPI_INT, req.requesterRank+1, MsgTag::ACKNOWLEDGEMENT, MPI_COMM_WORLD);
}

// Simulates downloading needed segments from available peers
void Peer::download_loop() {
    std::mt19937 rng(rank+1 + static_cast<unsigned>(time(nullptr)));
    while (!all_wanted_segments_obtained() && !shutdown_flag) {
        int fileIdx, segIdx;
        
        // Use rarest-first strategy to select a segment
        if (currentStrategy == PeerSelectionStrategy::RAREST_FIRST) {
            auto segment = select_rarest_segment();
            fileIdx = segment.first;
            segIdx = segment.second;
            if (fileIdx == -1) {
                // No segments to download
                break;
            }
        } else {
            // Fall back to random selection if rarest-first is disabled
            std::lock_guard<std::mutex> lock(needed_mutex);
            if (needed.empty()) break;
            auto it = needed.begin();
            std::advance(it, rng() % needed.size());
            fileIdx = it->first;
            segIdx = it->second;
        }
        
        // Ask tracker who has this segment
        int query[2] = {fileIdx, segIdx};
        MPI_Send(query, 2, MPI_INT, 0, MsgTag::REQUEST_WHO_HAS, MPI_COMM_WORLD);
        int numOwners;
        MPI_Recv(&numOwners, 1, MPI_INT, 0, MsgTag::ACKNOWLEDGEMENT, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        std::vector<int> owners(numOwners, -1);
        if (numOwners > 0)
            MPI_Recv(owners.data(), numOwners, MPI_INT, 0, MsgTag::ACKNOWLEDGEMENT, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        
        // Remove self
        owners.erase(std::remove(owners.begin(), owners.end(), rank), owners.end());
        if (owners.empty()) {
            log(LogLevel::WARNING, "WAIT", "No available owner for " + segment_name(fileIdx, segIdx));
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            continue;
        }
        
        // Pick a random owner
        int fromPeer = owners[rng() % owners.size()];
        
        // Send segment request to peer
        int req[3] = {fileIdx, segIdx, rank};
        MPI_Send(req, 3, MPI_INT, fromPeer+1, MsgTag::REQUEST_SEGMENT, MPI_COMM_WORLD);
        int ack;
        MPI_Recv(&ack, 1, MPI_INT, fromPeer+1, MsgTag::ACKNOWLEDGEMENT, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        
        if (ack == 1) {
            mark_segment_obtained(fileIdx, segIdx);
            
            // Notify tracker of success
            int notify[3] = {fileIdx, segIdx, fromPeer};
            MPI_Send(notify, 3, MPI_INT, 0, MsgTag::NOTIFY_GOT_SEG, MPI_COMM_WORLD);
            log(LogLevel::INFO, "DOWNLOAD", "Got " + segment_name(fileIdx, segIdx) + " from Peer " + std::to_string(fromPeer));
        } else {
            log(LogLevel::ERROR, "FAIL", "Peer " + std::to_string(fromPeer) + " failed to send " + segment_name(fileIdx, segIdx));
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        
        std::this_thread::sleep_for(std::chrono::milliseconds(80 + rng()%60));
    }
}

// Serve requests from other peers for segments we have, until told to close
void Peer::serve_loop() {
    while (!shutdown_flag) {
        MPI_Status status;
        int flag;
        MPI_Iprobe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &flag, &status);
        
        if (!flag) { 
            std::this_thread::sleep_for(std::chrono::milliseconds(10)); 
            continue; 
        }
        
        if (status.MPI_TAG == MsgTag::CLOSE_CONNECTION) {
            MPI_Recv(nullptr, 0, MPI_BYTE, 0, MsgTag::CLOSE_CONNECTION, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            shutdown_flag = true;
            break;
        }
        
        if (status.MPI_TAG == MsgTag::REQUEST_SEGMENT) {
            int req[3];
            MPI_Recv(req, 3, MPI_INT, status.MPI_SOURCE, MsgTag::REQUEST_SEGMENT, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            
            SegmentRequest request;
            request.sourceRank = status.MPI_SOURCE;
            request.fileIdx = req[0];
            request.segIdx = req[1];
            request.requesterRank = req[2];
            
            // Process the request immediately rather than queueing
            // This is simpler and avoids introducing additional threads for a simple simulation
            process_segment_request(request);
        }
    }
}

void Peer::run() {
    register_with_tracker();
    std::thread server([&]{ serve_loop(); });
    download_loop();
    notify_tracker_done();
    
    // Wait for connection close message and server thread to finish
    server.join();
}

} // namespace bittorrent