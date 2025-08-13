#pragma once

namespace bittorrent {

/**
 * MsgTag - Unified message tag definitions for the BitTorrent simulator
 * 
 * These tags are used to identify the type of message being sent between
 * the tracker and peers using MPI communication.
 */
enum MsgTag {
    REGISTER_SEGMENTS = 1,  // Peer registering its initially owned segments with tracker
    REGISTER_WANTS    = 2,  // Peer registering which files it wants to download
    REQUEST_SEGMENT   = 3,  // Peer requesting a segment from another peer
    REQUEST_WHO_HAS   = 4,  // Peer asking tracker who has a specific segment
    NOTIFY_GOT_SEG    = 5,  // Peer notifying tracker it received a segment
    ACKNOWLEDGEMENT   = 6,  // General acknowledgement message
    CLOSE_CONNECTION  = 7,  // Tracker telling peer to close connection
    PEER_DONE         = 8,  // Peer notifying tracker it has completed all downloads
    REQUEST_RARITY    = 9   // Peer asking tracker for segment rarity information
};

} // namespace bittorrent