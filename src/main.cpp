#include "../config/config.h"
#include "../include/logging.h"
#include "../include/peer.h"
#include "../include/tracker.h"
#include <mpi.h>
#include <iostream>

using namespace bittorrent;

int main(int argc, char** argv) {
    int provided;
    MPI_Init_thread(&argc, &argv, MPI_THREAD_MULTIPLE, &provided);
    if (provided < MPI_THREAD_MULTIPLE) {
        std::cerr << "MPI does not provide required threading support.\n";
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    set_log_level(LogLevel::INFO);

    if (size < NUM_PEERS + 1) {
        if (rank == 0)
            log_msg(rank, LogLevel::ERROR, "STARTUP", 
                "You must run with at least " + std::to_string(NUM_PEERS + 1) + " processes.");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    if (rank == 0) {
        log_msg(rank, LogLevel::INFO, "START", "Tracker starting up");
        Tracker tracker(NUM_PEERS);
        tracker.run();
    } else if (rank <= NUM_PEERS) {
        log_msg(rank, LogLevel::INFO, "START", "Peer starting up");
        Peer peer(rank-1);
        peer.run();
    }
    MPI_Finalize();
    return 0;
}