cmake_minimum_required(VERSION 3.10)
project(rdma_project LANGUAGES CXX)

# -----------------------------------------------------------------------------
# Basic settings
# -----------------------------------------------------------------------------
set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Debug)
endif()

# Export compile_commands.json for editors
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# -----------------------------------------------------------------------------
# Protobuf
# -----------------------------------------------------------------------------
find_package(Protobuf REQUIRED)
message(STATUS "Protobuf include dirs: ${Protobuf_INCLUDE_DIRS}")
message(STATUS "Protobuf libraries: ${Protobuf_LIBRARIES}")
message(STATUS "Protobuf protoc: ${Protobuf_PROTOC_EXECUTABLE}")

# Generated proto files will be put into the build directory
include_directories(${Protobuf_INCLUDE_DIRS} ${CMAKE_CURRENT_BINARY_DIR})

# proto source(s)
set(PROTO_DIR ${CMAKE_SOURCE_DIR}/proto)
set(PROTO_FILES ${PROTO_DIR}/message.proto)

# Generate pb .cc/.h
protobuf_generate_cpp(PROTO_SRCS PROTO_HDRS ${PROTO_FILES})

# -----------------------------------------------------------------------------
# Include paths (public headers)
# -----------------------------------------------------------------------------
include_directories(${CMAKE_SOURCE_DIR})
include_directories(${CMAKE_SOURCE_DIR}/rdma)
include_directories(${CMAKE_SOURCE_DIR}/calc)

# -----------------------------------------------------------------------------
# rdma core library
# -----------------------------------------------------------------------------
set(RDMA_SOURCES
    rdma/rdma_buf_pool.cpp
    rdma/rdma_proto_utils.cpp
    ${PROTO_SRCS}
)

add_library(rdma_core STATIC ${RDMA_SOURCES})
target_include_directories(rdma_core PUBLIC
    ${CMAKE_SOURCE_DIR}
    ${CMAKE_CURRENT_BINARY_DIR}
)
# 在这里添加 mlx5
target_link_libraries(rdma_core PUBLIC ${Protobuf_LIBRARIES} rdmacm ibverbs mlx5)

# -----------------------------------------------------------------------------
# compute core library
# -----------------------------------------------------------------------------
set(CALC_SOURCES
    calc/dop_calc.cpp
)
add_library(calc_core STATIC ${CALC_SOURCES})
target_include_directories(calc_core PUBLIC ${CMAKE_SOURCE_DIR})

# -----------------------------------------------------------------------------
# main executable
# -----------------------------------------------------------------------------
set(APP_SOURCES
    main.cpp
    client.cpp
    server.cpp
    produce_tu/generate_job.cpp
    produce_tu/feed_server.cpp
)

add_executable(main ${APP_SOURCES})
target_include_directories(main PRIVATE ${CMAKE_SOURCE_DIR} ${CMAKE_CURRENT_BINARY_DIR})
# 添加 mlx5
target_link_libraries(main PRIVATE rdma_core calc_core ${Protobuf_LIBRARIES} rdmacm ibverbs mlx5)

# -----------------------------------------------------------------------------
# 状态信息
# -----------------------------------------------------------------------------
message(STATUS "Build type: ${CMAKE_BUILD_TYPE}")
message(STATUS "Project source dir: ${CMAKE_SOURCE_DIR}")