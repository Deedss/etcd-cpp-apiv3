#ifndef __ETCD_KEEPALIVE_HPP__
#define __ETCD_KEEPALIVE_HPP__

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <functional>
#include <mutex>
#include <string>
#include <thread>

#include "etcd/Response.hpp"
#include "etcd/SyncClient.hpp"

namespace etcd {
/**
 * Keeps a lease alive in a background thread.
 *
 * If ID is set to 0, the library grants a lease with the given TTL, and its ID
 * can be accessed from ".Lease()" (0 if the grant failed; the error is then
 * reported like any other failure: through the handler and Check()).
 *
 * The lease is refreshed every TTL/3. When a refresh fails, e.g. because etcd
 * restarted or the connection broke, it reconnects and retries until the
 * lease would have expired; only then is the failure reported.
 */
class KeepAlive {
 public:
  KeepAlive(SyncClient const& client, int ttl, int64_t lease_id = 0);
  KeepAlive(std::string const& address, int ttl, int64_t lease_id = 0);
  KeepAlive(std::string const& address, std::string const& username,
            std::string const& password, int ttl, int64_t lease_id = 0,
            int const auth_token_ttl = 300);

  KeepAlive(SyncClient const& client,
            std::function<void(std::exception_ptr)> const& handler, int ttl,
            int64_t lease_id = 0);
  KeepAlive(std::string const& address,
            std::function<void(std::exception_ptr)> const& handler, int ttl,
            int64_t lease_id = 0);
  KeepAlive(std::string const& address, std::string const& username,
            std::string const& password,
            std::function<void(std::exception_ptr)> const& handler, int ttl,
            int64_t lease_id = 0, int const auth_token_ttl = 300);
  KeepAlive(std::string const& address, std::string const& ca,
            std::string const& cert, std::string const& privkey,
            std::function<void(std::exception_ptr)> const& handler, int ttl,
            int64_t lease_id = 0, std::string const& target_name_override = "");

  KeepAlive(KeepAlive const&) = delete;
  KeepAlive(KeepAlive&&) = delete;

  int64_t Lease() const { return lease_id; }

  /**
   * Stop the keep alive action.
   */
  void Cancel();

  /**
   * Check if the keep alive is still valid (invalid when there's an async
   * exception).
   *
   * Nothing will happen if valid and an exception will be rethrowed if invalid.
   */
  void Check();

  /**
   * Set a timeout value for each lease refresh. Without one, a refresh times
   * out after TTL/3 (at least 1 and at most 5 seconds).
   */
  template <typename Rep, typename Period>
  void set_grpc_timeout(std::chrono::duration<Rep, Period> const& timeout) {
    this->grpc_timeout =
        std::chrono::duration_cast<std::chrono::microseconds>(timeout);
  }

  /**
   * Get the current timeout value for grpc operations.
   */
  std::chrono::microseconds get_grpc_timeout() const {
    return this->grpc_timeout;
  }

  ~KeepAlive();

 protected:
  // automatically refresh loop, returns the error message if failed
  std::string refresh();
  // refresh once immediately, returns the error message if failed
  std::string refresh_once();

  struct EtcdServerStubs;
  struct EtcdServerStubsDeleter {
    void operator()(EtcdServerStubs* stubs);
  };
  std::unique_ptr<EtcdServerStubs, EtcdServerStubsDeleter> stubs;

 private:
  // grant the lease if needed and start the refresh thread
  void start(SyncClient const& client);
  // One refresh, over the current keep-alive stream or a new one. Returns an
  // error message on failure; `expired` tells whether the lease is gone.
  // Must be called with `mutex_for_refresh_` held.
  std::string refresh_attempt(int64_t& new_ttl, bool& expired);
  std::chrono::microseconds refresh_timeout() const;

  // error handling
  std::exception_ptr eptr_;
  std::function<void(std::exception_ptr)> handler_;

  // Don't use `pplx::task` to avoid sharing thread pool with other actions on
  // the client to avoid any potential blocking, which may block the keepalive
  // loop and evict the lease.
  std::thread refresh_task_;

  int ttl;
  int64_t lease_id;

  // protect the initializing status of `timer`.
  std::mutex mutex_for_refresh_;
  std::condition_variable cv_for_refresh_;
  std::atomic_bool continue_next;

  // grpc timeout in `refresh()`
  mutable std::chrono::microseconds grpc_timeout =
      std::chrono::microseconds::zero();
};
}  // namespace etcd

#endif
