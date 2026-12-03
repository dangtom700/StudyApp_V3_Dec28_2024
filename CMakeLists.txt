cmake_minimum_required(VERSION 3.20)
project(retrieval_engine CXX)

# The engine is a batch number-cruncher: an unoptimised (Debug, -g only)
# build runs its pairwise loops several times slower. Default to Release.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(SQLite3 REQUIRED)
find_package(Threads REQUIRED)

add_executable(retrieval_engine
    src/cpp/main.cpp
    src/cpp/relational_distance.cpp
    src/cpp/tfidf.cpp
    src/cpp/comparison.cpp
    src/cpp/prompt_ranking.cpp
)
target_include_directories(retrieval_engine PRIVATE src/cpp)
target_link_libraries(retrieval_engine PRIVATE SQLite3::SQLite3 Threads::Threads)
