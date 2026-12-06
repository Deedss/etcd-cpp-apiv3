#define CATCH_CONFIG_MAIN
#include <catch.hpp>

#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>

#include "etcd/SyncClient.hpp"
#include "etcd/KeepAlive.hpp"
#include "etcd/Response.hpp"
#include "etcd/Value.hpp"

static std::string etcd_uri =
    etcdv3::detail::resolve_etcd_endpoints("http://127.0.0.1:2379");

TEST_CASE("keepalive revoke and check if alive") {
  etcd::SyncClient etcd(etcd_uri);

  // create a lease with 30 seconds TTL
  auto keepalive = etcd.leasekeepalive(30);
  auto lease_id = keepalive->Lease();

  // revoke the lease before it reaches its TTL
  etcd.leaserevoke(lease_id);

  // retrieves its TTL again, and it is now -1
  auto response = etcd.leasetimetolive(lease_id);
  REQUIRE(response.value().ttl() == -1);

  // shorter than the TLL, or no sleep
  std::this_thread::sleep_for(std::chrono::seconds(1));

  // expect keep_alive->Check() to throw exception
#ifndef _ETCD_NO_EXCEPTIONS
  REQUIRE_THROWS(keepalive->Check());
#endif
}

TEST_CASE("keepalive won't expire") {
  etcd::SyncClient etcd(etcd_uri);

  const int64_t ttl = 3;
  const std::string key = "key";
  const std::string meta_str = "meta ....";

  etcd::Response resp = etcd.leasegrant(ttl);
  auto lease_id = resp.value().lease();
  etcd.add(key, meta_str, lease_id);

#ifndef _ETCD_NO_EXCEPTIONS
  std::function<void(std::exception_ptr)> handler =
      [](std::exception_ptr eptr) {
        try {
          if (eptr) {
            std::rethrow_exception(eptr);
          }
        } catch (const std::runtime_error& e) {
          std::cerr << "Connection failure \"" << e.what() << "\"\n";
        } catch (const std::out_of_range& e) {
          std::cerr << "Lease expiry \"" << e.what() << "\"\n";
        }
      };
#else
  std::function<void(std::exception_ptr)> handler;
#endif
  etcd::KeepAlive keepalive(etcd, handler, ttl, lease_id);
  std::this_thread::sleep_for(std::chrono::seconds(5));
}

TEST_CASE("keepalive auto-grant") {
  etcd::SyncClient etcd(etcd_uri);

  // create a lease without pre-granted lease id
  auto keepalive = std::make_shared<etcd::KeepAlive>(etcd, 10 /* ttl */);
  auto lease_id = keepalive->Lease();
  REQUIRE(lease_id != 0);

  // sleep for a while, and cancel
  std::this_thread::sleep_for(std::chrono::seconds(5));
  keepalive->Cancel();
}

TEST_CASE("keepalive cancel interrupts the wait for the next refresh") {
  etcd::SyncClient etcd(etcd_uri);
  // refreshes every 10 seconds
  etcd::KeepAlive keepalive(etcd, 30);
  REQUIRE(keepalive.Lease() != 0);
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  auto start = std::chrono::steady_clock::now();
  keepalive.Cancel();
  CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(1));
  auto finished = keepalive.Finished();
  REQUIRE(finished.wait_for(std::chrono::seconds(0)) ==
          std::future_status::ready);
  CHECK_NOTHROW(finished.get());
  CHECK_NOTHROW(keepalive.Check());
  etcd.leaserevoke(keepalive.Lease());
}

#ifndef _ETCD_NO_EXCEPTIONS
TEST_CASE("keepalive handler may destroy the keepalive") {
  etcd::SyncClient etcd(etcd_uri);
  std::shared_ptr<etcd::KeepAlive> keepalive;
  std::promise<std::exception_ptr> failed;
  std::mutex mutex;
  {
    std::lock_guard<std::mutex> lock(mutex);
    keepalive = std::make_shared<etcd::KeepAlive>(
        etcd,
        [&](std::exception_ptr error) {
          std::lock_guard<std::mutex> lock(mutex);
          keepalive.reset();  // must not deadlock (self-join)
          failed.set_value(error);
        },
        3);
  }
  int64_t lease;
  std::shared_future<void> finished;
  {
    std::lock_guard<std::mutex> lock(mutex);
    lease = keepalive->Lease();
    finished = keepalive->Finished();
  }
  // the next refresh finds the lease gone
  etcd.leaserevoke(lease);
  auto error = failed.get_future();
  REQUIRE(error.wait_for(std::chrono::seconds(5)) ==
          std::future_status::ready);
  CHECK_THROWS_AS(std::rethrow_exception(error.get()), std::out_of_range);
  CHECK_THROWS_AS(finished.get(), std::out_of_range);
}
#endif
