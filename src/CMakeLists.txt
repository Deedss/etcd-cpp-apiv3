include("${PROJECT_SOURCE_DIR}/cmake/EtcdGenerateProtos.cmake")

# Generated code lands in gen/proto/. Sources include it as "proto/rpc.pb.h",
# and the generated files include each other as "kv.pb.h", so both gen/ and
# gen/proto/ are (private) include directories.
set(ETCD_GEN_DIR "${CMAKE_CURRENT_BINARY_DIR}/gen")

etcd_generate_protos(ETCD_PROTO_SRCS
  PROTO_DIR "${PROJECT_SOURCE_DIR}/proto"
  OUT_DIR   "${ETCD_GEN_DIR}/proto"
  PROTOS
    auth.proto
    etcdserver.proto
    kv.proto
    rpc.proto
    v3election.proto
    v3lock.proto
    gogoproto/gogo.proto
    google/api/annotations.proto
    google/api/http.proto
  GRPC_PROTOS
    rpc.proto
    v3election.proto
    v3lock.proto
)

add_library(etcd-cpp-api
  Connection.cpp
  KeepAlive.cpp
  Response.cpp
  SyncClient.cpp
  Value.cpp
  Watcher.cpp
  v3/Action.cpp
  v3/AsyncGRPC.cpp
  v3/KeyValue.cpp
  v3/Member.cpp
  v3/Transaction.cpp
  v3/V3Response.cpp
  v3/action_constants.cpp
  ${ETCD_PROTO_SRCS}
)
add_library(etcd-cpp-api::etcd-cpp-api ALIAS etcd-cpp-api)

target_include_directories(etcd-cpp-api
  PUBLIC
    $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${ETCD_GEN_DIR}
    ${ETCD_GEN_DIR}/proto
)

# SyncClient.hpp forward-declares grpc::Channel only when this is defined;
# with gRPC >= 1.32 it must always be set, for the library and its users.
target_compile_definitions(etcd-cpp-api PUBLIC WITH_GRPC_CHANNEL_CLASS)
target_compile_features(etcd-cpp-api PUBLIC cxx_std_11)

# gRPC/protobuf only appear in private headers, so users never need their headers.
target_link_libraries(etcd-cpp-api PRIVATE gRPC::grpc++ protobuf::libprotobuf)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_compile_options(etcd-cpp-api PRIVATE -Wall $<$<BOOL:${ETCD_WERROR}>:-Werror>)
endif()
