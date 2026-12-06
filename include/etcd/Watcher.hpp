#ifndef __ETCD_WATCHER_HPP__
#define __ETCD_WATCHER_HPP__

#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>  // not needed here, kept for code that relied on it

#include "etcd/Response.hpp"

namespace etcd {
class SyncClient;
namespace detail {
class Worker;
}  // namespace detail

/**
 * Watches a key or a range of keys in a background thread, and passes every
 * response with events to the callback.
 *
 * When the watch stream breaks (etcd restarted, the connection was lost, the
 * etcd member lost its leader), the watcher reconnects with backoff and
 * resumes after the last revision it saw, so no events are lost or repeated.
 * It only stops when cancelled, or on an error that retrying can't fix:
 *
 *  - the revision to resume from has been compacted: the callback receives a
 *    response with error code OUT_OF_RANGE (see compact_revision())
 *  - etcd refuses the watch (e.g. permission denied) or authentication fails:
 *    the callback receives a response with the error
 *
 * Wait() and Finished() tell when and how it stopped. The callbacks run on the
 * watcher's own thread, one at a time; a callback may cancel or destroy the
 * watcher. If a callback throws, the watcher stops and Finished() holds the
 * exception.
 */
class Watcher {
 public:
  Watcher(SyncClient const& client, std::string const& key,
          std::function<void(Response)> callback, bool recursive = false);
  Watcher(SyncClient const& client, std::string const& key,
          std::string const& range_end, std::function<void(Response)> callback);
  Watcher(SyncClient const& client, std::string const& key, int64_t fromIndex,
          std::function<void(Response)> callback, bool recursive = false);
  Watcher(SyncClient const& client, std::string const& key,
          std::string const& range_end, int64_t fromIndex,
          std::function<void(Response)> callback);
  Watcher(std::string const& address, std::string const& key,
          std::function<void(Response)> callback, bool recursive = false);
  Watcher(std::string const& address, std::string const& key,
          std::string const& range_end, std::function<void(Response)> callback);
  Watcher(std::string const& address, std::string const& key, int64_t fromIndex,
          std::function<void(Response)> callback, bool recursive = false);
  Watcher(std::string const& address, std::string const& key,
          std::string const& range_end, int64_t fromIndex,
          std::function<void(Response)> callback);
  Watcher(std::string const& address, std::string const& username,
          std::string const& password, std::string const& key,
          std::function<void(Response)> callback, bool recursive = false,
          int const auth_token_ttl = 300);
  Watcher(std::string const& address, std::string const& username,
          std::string const& password, std::string const& key,
          std::string const& range_end, std::function<void(Response)> callback,
          int const auth_token_ttl = 300);
  Watcher(std::string const& address, std::string const& username,
          std::string const& password, std::string const& key,
          int64_t fromIndex, std::function<void(Response)> callback,
          bool recursive = false, int const auth_token_ttl = 300);
  Watcher(std::string const& address, std::string const& username,
          std::string const& password, std::string const& key,
          std::string const& range_end, int64_t fromIndex,
          std::function<void(Response)> callback,
          int const auth_token_ttl = 300);
  Watcher(std::string const& address, std::string const& ca,
          std::string const& cert, std::string const& privkey,
          std::string const& key, int64_t fromIndex,
          std::function<void(Response)> callback, bool recursive = false,
          std::string const& target_name_override = "");
  Watcher(std::string const& address, std::string const& ca,
          std::string const& cert, std::string const& privkey,
          std::string const& key, std::string const& range_end,
          int64_t fromIndex, std::function<void(Response)> callback,
          std::string const& target_name_override = "");

  Watcher(Watcher const&) = delete;
  Watcher(Watcher&&) = delete;

  /**
   * Wait until the watcher has stopped: it was cancelled, or failed with an
   * error that reconnecting can't fix. A broken connection doesn't stop it;
   * it reconnects instead. Called from the watcher's own callback, it returns
   * right away.
   *
   * Returns true if the watcher has been cancelled.
   */
  bool Wait();

  /**
   * Becomes ready when the watcher stops, with the same value Wait() returns,
   * or with the exception that a callback threw. Use it to be told when the
   * watcher stops without blocking a thread, e.g. by polling with
   * wait_for(), or to wait with a timeout.
   */
  std::shared_future<bool> Finished() const;

  /**
   * Stop watching, and wait for the watcher's thread to finish (unless called
   * from the watcher's own callback). Safe to call more than once, from any
   * thread. Returns true.
   */
  bool Cancel();

  /**
   * Whether the watcher has been cancelled.
   */
  bool Cancelled() const;

  ~Watcher();

 private:
  void doWatch(SyncClient const& client, std::string const& key,
               std::string const& range_end, int64_t fromIndex,
               bool recursive, std::function<void(Response)> callback);

  // shared with the watcher's thread
  struct State;
  std::shared_ptr<State> state_;
  std::unique_ptr<detail::Worker> worker_;
};
}  // namespace etcd

#endif
