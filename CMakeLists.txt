cmake_minimum_required(VERSION 3.10)
project(BitTorrentSim)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Find MPI package
find_package(MPI REQUIRED)
include_directories(${MPI_INCLUDE_PATH})

# Include directories
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/include)
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/config)
include_directories(${CMAKE_CURRENT_SOURCE_DIR})  # For backward compatibility

# Source files
set(SOURCE_FILES
    src/main.cpp
    src/logging.cpp
    src/peer.cpp
    src/tracker.cpp
)

# Define the main executable - use the original project name to match CLion settings
add_executable(BitTorrentSim ${SOURCE_FILES})
target_link_libraries(BitTorrentSim ${MPI_CXX_LIBRARIES})