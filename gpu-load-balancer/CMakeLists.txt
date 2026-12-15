cmake_minimum_required(VERSION 3.20)
project(GPULoadBalancer LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)

set(PROTO_FILE ${CMAKE_CURRENT_SOURCE_DIR}/common/proto/gpu_lb.proto)
set(GENERATED_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
file(MAKE_DIRECTORY ${GENERATED_DIR})

set(PROTO_SRC ${GENERATED_DIR}/gpu_lb.pb.cc)
set(PROTO_HDR ${GENERATED_DIR}/gpu_lb.pb.h)
set(GRPC_SRC ${GENERATED_DIR}/gpu_lb.grpc.pb.cc)
set(GRPC_HDR ${GENERATED_DIR}/gpu_lb.grpc.pb.h)

add_custom_command(
    OUTPUT ${PROTO_SRC} ${PROTO_HDR} ${GRPC_SRC} ${GRPC_HDR}
    COMMAND $<TARGET_FILE:protobuf::protoc>
    ARGS
        --proto_path=${CMAKE_CURRENT_SOURCE_DIR}/common/proto
        --cpp_out=${GENERATED_DIR}
        --grpc_out=${GENERATED_DIR}
        --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
        ${PROTO_FILE}
    DEPENDS ${PROTO_FILE}
    VERBATIM
)

add_library(gpu_protocol STATIC ${PROTO_SRC} ${GRPC_SRC})
target_include_directories(gpu_protocol PUBLIC ${GENERATED_DIR})
target_link_libraries(gpu_protocol PUBLIC protobuf::libprotobuf gRPC::grpc++)

add_library(master_core STATIC
    src/client_manager.cpp
    src/task_queue.cpp
    src/resource_manager.cpp
    src/master_service.cpp
    src/supermaster_reporter.cpp
)
target_include_directories(master_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(master_core PUBLIC gpu_protocol gRPC::grpc++)

add_executable(master src/master_main.cpp)
target_link_libraries(master PRIVATE master_core)

add_executable(mock_supermaster src/mock_supermaster.cpp)
target_link_libraries(mock_supermaster PRIVATE gpu_protocol)

add_executable(simulated_client src/simulated_client.cpp)
target_link_libraries(simulated_client PRIVATE gpu_protocol)
