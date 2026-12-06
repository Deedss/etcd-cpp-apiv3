#define CATCH_CONFIG_MAIN
#include <catch.hpp>

#include <chrono>
#include <future>
#include <thread>

#include "etcd/SyncClient.hpp"
#include "etcd/Watcher.hpp"

static const std::string etcd_url =
    etcdv3::detail::resolve_etcd_endpoints("http://127.0.0.1:2379");

static int watcher_called = 0;

void print_response(etcd::Response const& resp) {
  ++watcher_called;
  std::cout << "print response called" << std::endl;
  if (resp.error_code()) {
    std::cout << resp.error_code() << ": " << resp.error_message() << std::endl;
  } else {
    std::cout << resp.action() << " " << resp.value().as_string() << std::endl;
    std::cout << "Previous value: " << resp.prev_value().as_string()
              << std::endl;

    std::cout << "Events size: " << resp.events().size() << std::endl;
    for (auto const& ev : resp.events()) {
      std::cout << "Value change in events: "
                << static_cast<int>(ev.event_type())
                << ", prev kv = " << ev.prev_kv().key() << " -> "
                << ev.prev_kv().as_string() << ", kv = " << ev.kv().key()
                << " -> " << ev.kv().as_string() << std::endl;
    }
  }
}

void wait_for_connection(std::string endpoints) {
  // wait until the client connects to etcd server
  while (true) {
#ifndef _ETCD_NO_EXCEPTIONS
    try {
      etcd::SyncClient client(endpoints);
      if (client.head().is_ok()) {
        break;
      }
    } catch (...) {
      // pass
    }
#else
    etcd::SyncClient client(endpoints);
    if (client.head().is_ok()) {
      break;
    }
#endif
    sleep(1);
  }
}

// The watcher reconnects by itself when etcd restarts. It only stops on
// errors that reconnecting can't fix (e.g. its revision was compacted): then
// start a new one.
void initialize_watcher(const std::string& endpoints, const std::string& prefix,
                        std::function<void(etcd::Response)> callback,
                        std::shared_ptr<etcd::Watcher>& watcher) {
  // wait until the endpoints turn to be available
  wait_for_connection(endpoints);
  etcd::SyncClient client(endpoints);
  watcher.reset(new etcd::Watcher(client, prefix, callback, true));
}

// Whether the watcher has stopped by itself, without being cancelled.
bool watcher_failed(std::shared_ptr<etcd::Watcher> const& watcher) {
  auto finished = watcher->Finished();
  if (finished.wait_for(std::chrono::seconds(0)) !=
      std::future_status::ready) {
    return false;
  }
#ifndef _ETCD_NO_EXCEPTIONS
  try {
    return !finished.get();
  } catch (...) {
    return true;  // the callback threw
  }
#else
  return !finished.get();
#endif
}

TEST_CASE("watch should can be re-established") {
  const std::string my_prefix = "/test";

  // the watcher initialized in this way will auto re-connect to etcd
  std::shared_ptr<etcd::Watcher> watcher;
  initialize_watcher(etcd_url, my_prefix, print_response, watcher);

  // issue some changes to see if the watcher works
  for (int round = 0; round < 100000; ++round) {
#ifndef _ETCD_NO_EXCEPTIONS
    try {
      etcd::SyncClient client(etcd_url);
      auto response =
          client.set(my_prefix + "/foo", "bar-" + std::to_string(round));
    } catch (...) {
      // pass
    }
#else
    etcd::SyncClient client(etcd_url);
    auto response =
        client.set(my_prefix + "/foo", "bar-" + std::to_string(round));
#endif

    std::this_thread::sleep_for(std::chrono::seconds(2));
    if (watcher_failed(watcher)) {
      std::cout << "watcher stopped, starting a new one" << std::endl;
      initialize_watcher(etcd_url, my_prefix, print_response, watcher);
    }
  }

  // cancel the worker
  watcher->Cancel();

  // the watcher has been cancelled and shouldn't work anymore
  for (int round = 10; round < 20; ++round) {
#ifndef _ETCD_NO_EXCEPTIONS
    try {
      etcd::SyncClient client(etcd_url);
      auto response =
          client.set(my_prefix + "/foo", "bar-" + std::to_string(round));
    } catch (...) {
      // pass
    }
#else
    etcd::SyncClient client(etcd_url);
    auto response =
        client.set(my_prefix + "/foo", "bar-" + std::to_string(round));
#endif

    std::this_thread::sleep_for(std::chrono::seconds(2));
  }
}
