#ifndef __ETCD_KEEPALIVE_HPP__
#define __ETCD_KEEPALIVE_HPP__

#include <chrono>
#include <cstdint>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>  // not needed here, kept for code that relied on it

#include "etcd/Response.hpp"
#include "etcd/SyncClient.hpp"

namespace etcd {
namespace detail {
class Worker;
}  // namespace detail

/**
 * Keeps a lease alive in a background thread.
 *
 * If ID is set to 0, the library grants a lease with the given TTL, and its ID
 * can be accessed from ".Lease()" (0 if the grant failed; the error is then
 * reported like any other failure: through the handler and Check()).
 *
 * The lease is refreshed every TTL/3. When a refresh fails, e.g. because etcd
 * restarted or the connection broke, it reconnects and retries until the
 * lease would have expired; only then is the failure reported: to the handler
 * (on the keep-alive's thread), by Check(), and through Finished().
 *
 * The handler may destroy or cancel the KeepAlive.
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
   * Stop keeping the lease alive (the lease itself is left as it is). Interrupts
   * a refresh that is in progress. Safe to call more than once, from any
   * thread, including the handler.
   */
  void Cancel();

  /**
   * Check if the keep alive is still valid: rethrows the error that stopped
   * it, if any. Otherwise refreshes the lease once right away, and throws if
   * that fails (std::out_of_range if the lease has expired, std::runtime_error
   * for other errors).
   */
  void Check();

  /**
   * Becomes ready when the keep-alive stops: without a value after Cancel(),
   * and with the error (as for Check()) when it failed.
   */
  std::shared_future<void> Finished() const;

  /**
   * Set a timeout value for each lease refresh. Without one, a refresh times
   * out after TTL/3 (at least 1 and at most 5 seconds).
   */
  template <typename Rep, typename Period>
  void set_grpc_timeout(std::chrono::duration<Rep, Period> const& timeout) {
    set_timeout(std::chrono::duration_cast<std::chrono::microseconds>(timeout));
  }

  /**
   * Get the current timeout value for grpc operations.
   */
  std::chrono::microseconds get_grpc_timeout() const;

  ~KeepAlive();

 private:
  // for lock(): keeps a lease that was just granted alive
  KeepAlive(std::shared_ptr<detail::Connection> connection,
            std::chrono::microseconds timeout, int ttl, int64_t lease_id);

  // starts the refresh thread, which first reports `grant_error` if any
  void start(std::string const& grant_error);
  void set_timeout(std::chrono::microseconds timeout);
  // stops without waiting for the thread
  void Abandon();

  // shared with the refresh thread
  struct State;
  std::shared_ptr<State> state_;
  std::unique_ptr<detail::Worker> worker_;
  int64_t lease_id = 0;

  friend class AsyncClient;
};
}  // namespace etcd

#endif
