find_package(Threads REQUIRED)

# Each test talks to an etcd server, by default at http://127.0.0.1:2379
# (override with the ETCD_ENDPOINTS environment variable).
foreach(name EtcdSyncTest WatcherTest)
  add_executable(${name} ${name}.cpp)
  target_include_directories(${name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
  target_link_libraries(${name} PRIVATE etcd-cpp-api::etcd-cpp-api
                        Threads::Threads)
  add_test(NAME ${name} COMMAND ${name} WORKING_DIRECTORY
           ${CMAKE_CURRENT_SOURCE_DIR})
endforeach()
