cmake_minimum_required(VERSION 3.20)
project(raft_kv VERSION 0.0.1 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

add_library(
    raft_kv
    src/version.cpp
    src/wal_record.cpp
    src/wal.cpp
    src/random.cpp
    src/core.cpp
    src/command.cpp
    src/state_machine.cpp
    src/history.cpp
    src/invariants.cpp
    src/linearizability.cpp
    src/simulator.cpp
)
target_include_directories(raft_kv PUBLIC include)
target_compile_options(raft_kv PRIVATE -Wall -Wextra -Wpedantic)

include(FetchContent)
FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG v1.15.2
    GIT_SHALLOW TRUE
)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

enable_testing()
add_executable(
    raft_kv_tests
    tests/version_test.cpp
    tests/wal_record_test.cpp
    tests/wal_test.cpp
    tests/wal_snapshot_test.cpp
    tests/random_test.cpp
    tests/core_test.cpp
    tests/cluster.cpp
    tests/core_vote_test.cpp
    tests/core_replication_test.cpp
    tests/core_snapshot_test.cpp
    tests/core_read_test.cpp
    tests/cluster_test.cpp
    tests/command_test.cpp
    tests/state_machine_test.cpp
    tests/kv_cluster_test.cpp
    tests/simulator_test.cpp
    tests/simulator_snapshot_test.cpp
    tests/simulator_read_test.cpp
    tests/linearizability_test.cpp
    tests/invariants_test.cpp
    tests/history_test.cpp
    tests/campaign.cpp
    tests/hunt_test.cpp
)
target_include_directories(raft_kv_tests PRIVATE tests)
target_link_libraries(raft_kv_tests raft_kv GTest::gtest_main)
include(GoogleTest)
gtest_discover_tests(raft_kv_tests)

option(RAFT_KV_GRPC "Build the gRPC transport" ON)
if(RAFT_KV_GRPC)
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(GRPCPP REQUIRED IMPORTED_TARGET grpc++)
    find_package(Protobuf REQUIRED)
    find_program(GRPC_CPP_PLUGIN grpc_cpp_plugin REQUIRED)

    set(PROTO_DIR ${CMAKE_SOURCE_DIR}/proto)
    set(GEN_DIR ${CMAKE_BINARY_DIR}/generated)
    file(MAKE_DIRECTORY ${GEN_DIR})
    add_custom_command(
        OUTPUT ${GEN_DIR}/raft.pb.cc ${GEN_DIR}/raft.pb.h
               ${GEN_DIR}/raft.grpc.pb.cc ${GEN_DIR}/raft.grpc.pb.h
               ${GEN_DIR}/kv.pb.cc ${GEN_DIR}/kv.pb.h
               ${GEN_DIR}/kv.grpc.pb.cc ${GEN_DIR}/kv.grpc.pb.h
        COMMAND protobuf::protoc
        ARGS --proto_path=${PROTO_DIR} --cpp_out=${GEN_DIR}
             --grpc_out=${GEN_DIR}
             --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
             ${PROTO_DIR}/raft.proto ${PROTO_DIR}/kv.proto
        DEPENDS ${PROTO_DIR}/raft.proto ${PROTO_DIR}/kv.proto
    )

    add_library(
        raft_kv_rpc
        src/rpc_convert.cpp
        src/grpc_transport.cpp
        src/node.cpp
        src/kv_client.cpp
        ${GEN_DIR}/raft.pb.cc
        ${GEN_DIR}/raft.grpc.pb.cc
        ${GEN_DIR}/kv.pb.cc
        ${GEN_DIR}/kv.grpc.pb.cc
    )
    target_include_directories(raft_kv_rpc PUBLIC include ${GEN_DIR})
    target_link_libraries(raft_kv_rpc PUBLIC raft_kv PkgConfig::GRPCPP protobuf::libprotobuf)
    set_source_files_properties(
        ${GEN_DIR}/raft.pb.cc ${GEN_DIR}/raft.grpc.pb.cc
        ${GEN_DIR}/kv.pb.cc ${GEN_DIR}/kv.grpc.pb.cc
        PROPERTIES COMPILE_OPTIONS "-w"
    )
    target_compile_options(raft_kv_rpc PRIVATE -Wall -Wextra)

    add_executable(
        raft_kv_rpc_tests
        tests/rpc_convert_test.cpp
        tests/grpc_transport_test.cpp
        tests/node_test.cpp
    )
    target_link_libraries(raft_kv_rpc_tests raft_kv_rpc GTest::gtest_main)
    gtest_discover_tests(raft_kv_rpc_tests)

    add_executable(raft_kv_node app/node_main.cpp)
    target_link_libraries(raft_kv_node raft_kv_rpc)
    add_executable(raft_kv_cli app/cli_main.cpp)
    target_link_libraries(raft_kv_cli raft_kv_rpc)
endif()
