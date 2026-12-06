#define CATCH_CONFIG_MAIN
#include <catch.hpp>

#include <chrono>
#include <future>
#include <string>
#include <vector>

#include "etcd/AsyncClient.hpp"
#include "etcd/SyncClient.hpp"

static const std::string etcd_url =
    etcdv3::detail::resolve_etcd_endpoints("http://127.0.0.1:2379");

TEST_CASE("many requests in flight at once") {
  etcd::SyncClient client(etcd_url);
  client.rmdir("/async", true);
  etcd::AsyncClient async = client.async();

  std::vector<std::future<etcd::Response>> puts;
  for (int i = 0; i < 100; ++i) {
    puts.push_back(
        async.put("/async/" + std::to_string(i), std::to_string(i)));
  }
  for (auto& put : puts) {
    REQUIRE(put.get().is_ok());
  }

  std::vector<std::future<etcd::Response>> gets;
  for (int i = 0; i < 100; ++i) {
    gets.push_back(async.get("/async/" + std::to_string(i)));
  }
  for (int i = 0; i < 100; ++i) {
    etcd::Response resp = gets[i].get();
    REQUIRE(resp.is_ok());
    CHECK(resp.value().as_string() == std::to_string(i));
    CHECK(resp.action() == "get");
  }
  CHECK(async.ls("/async").get().keys().size() == 100);
  CHECK(async.rmdir("/async", true).get().is_ok());
}

TEST_CASE("errors are reported in the response") {
  etcd::SyncClient client(etcd_url);
  etcd::AsyncClient async = client.async();
  client.rm("/async-missing");

  etcd::Response resp = async.get("/async-missing").get();
  CHECK(resp.error_code() == etcd::ERROR_KEY_NOT_FOUND);
  CHECK(async.add("/async-missing", "1").get().is_ok());
  CHECK(async.add("/async-missing", "2").get().error_code() ==
        etcd::ERROR_KEY_ALREADY_EXISTS);
  CHECK(async.modify_if("/async-missing", "3", "wrong").get().error_code() ==
        etcd::ERROR_COMPARE_FAILED);
  CHECK(async.rm("/async-missing").get().is_ok());
}

TEST_CASE("the async client outlives the sync client") {
  std::unique_ptr<etcd::SyncClient> client(new etcd::SyncClient(etcd_url));
  etcd::AsyncClient async = client->async();
  client.reset();
  CHECK(async.put("/async-outlive", "x").get().is_ok());
  CHECK(async.rm("/async-outlive").get().is_ok());
}

TEST_CASE("locks are shared by the sync and async interface") {
  etcd::SyncClient client(etcd_url);
  etcd::AsyncClient async = client.async();

  etcd::Response locked = async.lock("/async-lock").get();
  REQUIRE(locked.is_ok());
  CHECK(locked.value().lease() != 0);

  // a second lock waits until it times out
  etcd::SyncClient other(etcd_url);
  other.set_grpc_timeout(std::chrono::seconds(1));
  auto start = std::chrono::steady_clock::now();
  etcd::Response second = other.async().lock("/async-lock").get();
  CHECK(second.is_grpc_timeout());
  CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(3));

  // unlocked through the sync interface: the lease is revoked too
  CHECK(client.unlock(locked.lock_key()).is_ok());
  CHECK(client.leasetimetolive(locked.value().lease()).value().ttl() == -1);

  etcd::Response again = other.lock("/async-lock");
  CHECK(again.is_ok());
  CHECK(other.unlock(again.lock_key()).is_ok());
}

TEST_CASE("the timeout is shared by all handles") {
  etcd::SyncClient client(etcd_url);
  etcd::AsyncClient async = client.async();
  client.set_grpc_timeout(std::chrono::milliseconds(1500));
  CHECK(async.get_grpc_timeout() == std::chrono::milliseconds(1500));
  async.set_grpc_timeout(std::chrono::seconds(0));
  CHECK(client.get_grpc_timeout() == std::chrono::seconds(0));
}
