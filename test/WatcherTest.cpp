#define CATCH_CONFIG_MAIN
#include <catch.hpp>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>

#include "etcd/SyncClient.hpp"
#include "etcd/Watcher.hpp"

static const std::string etcd_url =
    etcdv3::detail::resolve_etcd_endpoints("http://127.0.0.1:2379");

static int watcher_called = 0;

void printResponse(etcd::Response const& resp) {
  if (resp.error_code()) {
    std::cout << "Watcher " << resp.watch_id() << " fails with "
              << resp.error_code() << ": " << resp.error_message() << std::endl;
  } else {
    std::cout << "Watcher " << resp.watch_id() << " responses with "
              << resp.action() << " " << resp.value().as_string() << std::endl;
    std::cout << "Previous value: " << resp.prev_value().as_string()
              << std::endl;

    std::cout << "Events size: " << resp.events().size() << std::endl;
    for (auto const& ev : resp.events()) {
      if (ev.prev_kv().key().find("/leader") == 0 ||
          ev.kv().key().find("/leader") == 0) {
        return;
      }
      std::cout << "Value change in events: "
                << static_cast<int>(ev.event_type())
                << ", prev kv = " << ev.prev_kv().key() << " -> "
                << ev.prev_kv().as_string() << ", kv = " << ev.kv().key()
                << " -> " << ev.kv().as_string() << std::endl;
    }
  }
  std::cout << "print response called" << std::endl;
  ++watcher_called;
}

TEST_CASE("create watcher") {
  etcd::SyncClient etcd(etcd_url);
  etcd.rmdir("/test", true);

  watcher_called = 0;
  {
    etcd::Watcher watcher(etcd_url, "/test", printResponse, true);
    std::this_thread::sleep_for(std::chrono::seconds(5));
    etcd.set("/test/key", "42");
    std::this_thread::sleep_for(std::chrono::seconds(5));
    etcd.set("/test/key", "43");
    std::this_thread::sleep_for(std::chrono::seconds(5));
  }
  CHECK(2 == watcher_called);
  etcd.rmdir("/test", true);
}

TEST_CASE("watch with correct prefix") {
  etcd::SyncClient etcd(etcd_url);
  etcd.rmdir("/test", true);

  watcher_called = 0;
  etcd::Watcher watcher(etcd_url, "/test/key_prefix", printResponse, true);

  {
    etcd.set("/test/key1", "42");
    std::this_thread::sleep_for(std::chrono::seconds(5));
    CHECK(0 == watcher_called);
  }
  {
    etcd.set("/test/key_prefix", "42");
    std::this_thread::sleep_for(std::chrono::seconds(5));
    CHECK(1 == watcher_called);
  }
  {
    etcd.set("/test/key_prefix1", "42");
    std::this_thread::sleep_for(std::chrono::seconds(5));
    CHECK(2 == watcher_called);
  }
  {
    etcd.set("/test/key_prefiy", "42");
    std::this_thread::sleep_for(std::chrono::seconds(5));
    CHECK(2 == watcher_called);
  }
  {
    etcd.set("/test/key1", "42");
    std::this_thread::sleep_for(std::chrono::seconds(5));
    CHECK(2 == watcher_called);
  }

  etcd.rmdir("/test", true);
}

TEST_CASE("create watcher with cancel") {
  etcd::SyncClient etcd(etcd_url);
  etcd.rmdir("/test", true);

  watcher_called = 0;
  etcd::Watcher watcher(etcd_url, "/test", printResponse, true);
  std::this_thread::sleep_for(std::chrono::seconds(5));
  etcd.set("/test/key", "42");
  etcd.set("/test/key", "43");
  etcd.rm("/test/key");
  etcd.set("/test/key", "44");
  std::this_thread::sleep_for(std::chrono::seconds(5));
  CHECK(4 == watcher_called);
  watcher.Cancel();
  etcd.set("/test/key", "50");
  etcd.set("/test/key", "51");
  std::this_thread::sleep_for(std::chrono::seconds(5));
  CHECK(4 == watcher_called);

  etcd.rmdir("/test", true);
}

TEST_CASE("create watcher on ranges with cancel") {
  etcd::SyncClient etcd(etcd_url);
  etcd.rmdir("/test", true);

  watcher_called = 0;
  etcd::Watcher watcher(etcd_url, "/test/key1", "/test/key5", printResponse);
  std::this_thread::sleep_for(std::chrono::seconds(5));
  etcd.set("/test/key1", "42");
  etcd.set("/test/key2", "43");
  etcd.rm("/test/key1");
  etcd.set("/test/key5", "44");
  std::this_thread::sleep_for(std::chrono::seconds(5));
  CHECK(3 == watcher_called);
  watcher.Cancel();
  etcd.set("/test/key3", "50");
  etcd.set("/test/key4", "51");
  std::this_thread::sleep_for(std::chrono::seconds(5));
  CHECK(3 == watcher_called);

  etcd.rmdir("/test", true);
}

TEST_CASE("watch should exit normally") {
  // cancel immediately after start watch.
  etcd::Watcher watcher(etcd_url, "/test", printResponse, true);
  watcher.Cancel();
}

TEST_CASE("watch should can be cancelled repeatedly") {
  etcd::Watcher watcher(etcd_url, "/test", printResponse, true);
  std::vector<std::thread> threads(10);
  for (size_t i = 0; i < 10; ++i) {
    threads[i] = std::thread([&]() { watcher.Cancel(); });
  }
  for (size_t i = 0; i < 10; ++i) {
    threads[i].join();
  }
}

TEST_CASE("watch changes on the same key (#212)") {
  std::string key_watch = "key watch";
  etcd::SyncClient client(etcd_url);
  client.put(key_watch, "inittt");

  auto current_index = client.head().index();
  std::cout << "Current index " << current_index << std::endl;
  auto internal_cb = [&](etcd::Response resp) -> void {
    if (!resp.is_ok()) {
      std::cout << "Error: " << resp.error_message() << std::endl;
      return;
    }
    for (auto const& event : resp.events()) {
      std::cout << "Watch '" << event.kv().key()
                << "'. ModifedRevision : " << event.kv().modified_index()
                << "', Vision : " << event.kv().version()
                << ", value = " << event.kv().as_string() << std::endl;
    }
  };
  etcd::Watcher w(client, key_watch, current_index, std::move(internal_cb),
                  false);

  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  for (int i = 0; i < 10; ++i) {
    std::string value = "watch_" + std::to_string(i);
    client.put(key_watch, value);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  w.Cancel();
  // the key is outside /test: don't leave it for other tests (EtcdTest's
  // ranges up to "\xC0\x80" would see it)
  client.rm(key_watch);
}

TEST_CASE("create two watcher") {
  etcd::Watcher w1(etcd_url, "/test", printResponse, true);
  etcd::Watcher w2(etcd_url, "/test", printResponse, true);

  std::this_thread::sleep_for(std::chrono::seconds(5));
}

TEST_CASE("using two watcher") {
  etcd::SyncClient etcd(etcd_url);

  int watched1 = 0;
  int watched2 = 0;

  etcd::Watcher w1(
      etcd, "/test/def",
      [&](etcd::Response const& resp) {
        std::cout << "w1 called: " << resp.events().at(0).event_type() << " on "
                  << resp.events().at(0).kv().key() << std::endl;
        ++watched1;
      },
      true);
  etcd::Watcher w2(
      etcd, "/test",
      [&](etcd::Response const& resp) {
        std::cout << "w2 called: " << resp.events().at(0).event_type() << " on "
                  << resp.events().at(0).kv().key() << std::endl;
        ++watched2;
      },
      true);

  std::this_thread::sleep_for(std::chrono::seconds(5));

  etcd.put("/test/def/xxx", "42");
  etcd.put("/test/abc", "42");
  etcd.rm("/test/def/xxx");
  etcd.rm("/test/abc");

  std::this_thread::sleep_for(std::chrono::seconds(5));
  CHECK(2 == watched1);
  CHECK(4 == watched2);
}

// TEST_CASE("request cancellation")
// {
//   etcd::SyncClient etcd(etcd_url);
//   etcd.set("/test/key1", "42");

//   pplx::task<etcd::Response> res = etcd.watch("/test/key1");
//   CHECK(!res.is_done());

//   etcd.cancel_operations();

//   std::this_thread::sleep_for(std::chrono::seconds(1));
//   REQUIRE(res.is_done());
//   try {
//     res.wait();
//   }
//   catch(pplx::task_canceled const & ex) {
//     std::cout << "pplx::task_canceled: " << ex.what() << "\n";
//   }
//   catch(std::exception const & ex) {
//     std::cout << "std::exception: " << ex.what() << "\n";
//   }
// }

TEST_CASE("watcher finished future and callbacks that cancel or throw") {
  etcd::SyncClient client(etcd_url);
  client.rmdir("/test-finished", true);

  {
    etcd::Watcher watcher(client, "/test-finished", printResponse, true);
    auto finished = watcher.Finished();
    CHECK(finished.wait_for(std::chrono::milliseconds(100)) ==
          std::future_status::timeout);
    watcher.Cancel();
    REQUIRE(finished.wait_for(std::chrono::seconds(1)) ==
            std::future_status::ready);
    CHECK(finished.get() == true);
    CHECK(watcher.Wait() == true);
  }

  {
    // a callback that throws stops the watcher, Finished() has the exception
    etcd::Watcher watcher(
        client, "/test-finished",
        [](etcd::Response) { throw std::runtime_error("callback failed"); },
        true);
    client.put("/test-finished/a", "1");
    auto finished = watcher.Finished();
    REQUIRE(finished.wait_for(std::chrono::seconds(5)) ==
            std::future_status::ready);
    CHECK_THROWS_AS(finished.get(), std::runtime_error);
    CHECK(watcher.Wait() == false);
  }

  {
    // the callback destroys the watcher: must not deadlock (self-join)
    std::shared_ptr<etcd::Watcher> watcher;
    std::promise<void> destroyed;
    std::mutex mutex;
    {
      std::lock_guard<std::mutex> lock(mutex);
      watcher = std::make_shared<etcd::Watcher>(
          client, "/test-finished",
          [&](etcd::Response) {
            std::lock_guard<std::mutex> lock(mutex);
            watcher.reset();
            destroyed.set_value();
          },
          true);
    }
    client.put("/test-finished/b", "2");
    CHECK(destroyed.get_future().wait_for(std::chrono::seconds(5)) ==
          std::future_status::ready);
  }

  client.rmdir("/test-finished", true);
}

TEST_CASE("changes right after the watcher is created are seen") {
  etcd::SyncClient client(etcd_url);
  client.rmdir("/test-immediate", true);
  std::atomic<int> events{0};
  etcd::Watcher watcher(client, "/test-immediate",
                        [&](etcd::Response resp) {
                          events += resp.events().size();
                        },
                        true);
  client.put("/test-immediate/a", "1");
  for (int i = 0; i < 50 && events.load() == 0; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  CHECK(events.load() == 1);
  client.rmdir("/test-immediate", true);
}
