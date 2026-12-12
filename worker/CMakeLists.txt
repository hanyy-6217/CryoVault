cmake_minimum_required(VERSION 3.20)
project(cryovault_workers LANGUAGES CXX)

find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)

set(PROTO_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../api/proto")
set(PROTO "${PROTO_DIR}/worker_inventory.proto")
set(GENERATED "${CMAKE_CURRENT_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${GENERATED}")

add_custom_command(
    OUTPUT "${GENERATED}/worker_inventory.pb.cc"
           "${GENERATED}/worker_inventory.pb.h"
           "${GENERATED}/worker_inventory.grpc.pb.cc"
           "${GENERATED}/worker_inventory.grpc.pb.h"
    COMMAND protobuf::protoc
    ARGS --proto_path=${PROTO_DIR}
         --cpp_out=${GENERATED}
         --grpc_out=${GENERATED}
         --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
         "${PROTO}"
    DEPENDS "${PROTO}" protobuf::protoc gRPC::grpc_cpp_plugin
    VERBATIM
)

add_library(worker_proto STATIC
    "${GENERATED}/worker_inventory.pb.cc"
    "${GENERATED}/worker_inventory.grpc.pb.cc"
)
target_include_directories(worker_proto PUBLIC "${GENERATED}")
target_link_libraries(worker_proto PUBLIC protobuf::libprotobuf gRPC::grpc++)

add_library(worker_inventory STATIC agent/inventory.cc)
target_compile_features(worker_inventory PUBLIC cxx_std_17)
target_link_libraries(worker_inventory PUBLIC worker_proto)

add_executable(cryo-tape-worker agent/server.cc agent/command_gate.cc)
target_compile_definitions(cryo-tape-worker PRIVATE CRYO_TAPE_WORKER)
target_link_libraries(cryo-tape-worker PRIVATE worker_inventory)

add_executable(cryo-changer-worker agent/server.cc agent/command_gate.cc)
target_link_libraries(cryo-changer-worker PRIVATE worker_inventory)

include(CTest)
set(CRYOVAULT_GO_CTL "" CACHE FILEPATH "Optional Go CLI binary for cross-language worker verification")
if(BUILD_TESTING)
    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    add_executable(worker-inventory-client tests/client.cc)
    target_compile_features(worker-inventory-client PRIVATE cxx_std_17)
    target_link_libraries(worker-inventory-client PRIVATE worker_proto)
    add_test(
        NAME worker_process_isolation
        COMMAND Python3::Interpreter "${CMAKE_CURRENT_SOURCE_DIR}/tests/worker_smoke.py"
                $<TARGET_FILE:cryo-tape-worker> $<TARGET_FILE:cryo-changer-worker>
                $<TARGET_FILE:worker-inventory-client> ${CRYOVAULT_GO_CTL}
    )
    set_tests_properties(worker_process_isolation PROPERTIES TIMEOUT 20)

    add_executable(worker-command-client tests/command_client.cc)
    target_compile_features(worker-command-client PRIVATE cxx_std_17)
    target_link_libraries(worker-command-client PRIVATE worker_proto)
    add_test(
        NAME worker_command_gate
        COMMAND Python3::Interpreter "${CMAKE_CURRENT_SOURCE_DIR}/tests/worker_command_gate.py"
                $<TARGET_FILE:cryo-tape-worker> $<TARGET_FILE:cryo-changer-worker>
                $<TARGET_FILE:worker-command-client>
    )
    set_tests_properties(worker_command_gate PROPERTIES TIMEOUT 35)
endif()
