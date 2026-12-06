find_package(Threads REQUIRED)

# All tests talk to a real etcd server, by default at http://127.0.0.1:2379
# (override with the ETCD_ENDPOINTS environment variable).
#
# Tests are grouped with CTest labels by the etcd setup they need:
#
#   basic    a plain etcd                                  ctest -L basic
#   ipv6     etcd also listening on http://[::1]:2379      ctest -L ipv6
#   cluster  starts a 2nd etcd member (etcd on PATH,       ctest -L cluster
#            or ETCD_BIN), changes cluster membership
#   auth     etcd with auth enabled, user root/root        ctest -L auth
#   tls      etcd with TLS + client certs, see             ctest -L tls
#            security-config/setup-ca.sh
#
# RewatchTest is built but not registered with CTest: it runs for a long time
# while you restart etcd by hand to check that the Watcher reconnects.

set(ETCD_TESTS_BASIC
  AsyncTest
  CampaignTest
  ElectionTest
  EtcdSyncTest
  EtcdTest
  ForkTest
  KeepAliveTest
  LockTest
  MemLeakTest
  MemLeakWatcherTest
  TransactionTest
  WatcherTest
)

function(etcd_add_test name label)
  add_executable(${name} ${name}.cpp)
  target_include_directories(${name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})  # catch.hpp
  target_link_libraries(${name} PRIVATE etcd-cpp-api::etcd-cpp-api Threads::Threads)
  if(label)
    add_test(NAME ${name} COMMAND ${name} WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR})
    set_tests_properties(${name} PROPERTIES LABELS ${label})
  endif()
endfunction()

foreach(name IN LISTS ETCD_TESTS_BASIC)
  etcd_add_test(${name} basic)
endforeach()

etcd_add_test(EtcdResolverTest    ipv6)
etcd_add_test(EtcdMemberTest      cluster)
etcd_add_test(AuthTest            auth)
etcd_add_test(SecurityChannelTest tls)
etcd_add_test(RewatchTest         "")
