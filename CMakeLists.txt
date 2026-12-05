cmake_minimum_required(VERSION 3.16)
project(etcd-cpp-api VERSION 0.15.4 LANGUAGES CXX)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

option(BUILD_SHARED_LIBS "Build etcd-cpp-api as a shared library" ON)
option(ETCD_BUILD_TESTS "Build the tests (running them needs an etcd server)"
       OFF)
option(ETCD_WERROR       "Treat compiler warnings as errors" OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()
if(NOT CMAKE_CXX_STANDARD)
  set(CMAKE_CXX_STANDARD 17)
endif()
set(CMAKE_CXX_STANDARD_REQUIRED ON)
# PIC also for the static build, so it can be linked into shared modules.
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# --- dependencies ------------------------------------------------------------
find_package(gRPC CONFIG REQUIRED)
if(gRPC_VERSION VERSION_LESS 1.32)
  message(FATAL_ERROR "etcd-cpp-api needs gRPC >= 1.32, found ${gRPC_VERSION}")
endif()
if(NOT TARGET protobuf::libprotobuf OR NOT TARGET protobuf::protoc)
  find_package(Protobuf REQUIRED)
endif()

# --- library -----------------------------------------------------------------
add_subdirectory(src)

if(ETCD_BUILD_TESTS)
  enable_testing()
  add_subdirectory(test)
endif()

# --- install / export --------------------------------------------------------
set(ETCD_CMAKE_DIR "${CMAKE_INSTALL_LIBDIR}/cmake/etcd-cpp-api")

install(TARGETS etcd-cpp-api EXPORT etcd-cpp-api-targets)
install(DIRECTORY include/ DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}")
install(EXPORT etcd-cpp-api-targets
        NAMESPACE etcd-cpp-api::
        DESTINATION "${ETCD_CMAKE_DIR}")

configure_package_config_file(cmake/etcd-cpp-api-config.cmake.in
  "${PROJECT_BINARY_DIR}/etcd-cpp-api-config.cmake"
  INSTALL_DESTINATION "${ETCD_CMAKE_DIR}")
write_basic_package_version_file(
  "${PROJECT_BINARY_DIR}/etcd-cpp-api-config-version.cmake"
  COMPATIBILITY SameMinorVersion)
install(FILES "${PROJECT_BINARY_DIR}/etcd-cpp-api-config.cmake"
              "${PROJECT_BINARY_DIR}/etcd-cpp-api-config-version.cmake"
        DESTINATION "${ETCD_CMAKE_DIR}")
