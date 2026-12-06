#ifndef __ETCD_ASYNC_CLIENT_HPP__
#define __ETCD_ASYNC_CLIENT_HPP__

#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <string>

#include "etcd/Response.hpp"

namespace etcdv3 {
class Transaction;
}  // namespace etcdv3

namespace etcd {
namespace detail {
class Connection;
}  // namespace detail

class KeepAlive;
class SyncClient;
class Watcher;

/**
 * The non-blocking counterpart of SyncClient: each operation starts the
 * request and returns a std::future that gets etcd's Response. Requests run on
 * gRPC's callback API, so no thread waits while they are in flight; only
 * calling get() or wait() on the future blocks.
 *
 * Get one from SyncClient::async(). It is a cheap handle: copies share the
 * connection, the timeout and the locks taken with lock(), with each other and
 * with the SyncClient, and keep working after the SyncClient is gone.
 *
 * As with SyncClient, failures (including connection problems and timeouts)
 * are reported as the error code and message of the Response; the futures
 * never hold an exception.
 *
 *     etcd::SyncClient client("http://127.0.0.1:2379");
 *     etcd::AsyncClient async = client.async();
 *     std::future<etcd::Response> a = async.put("/a", "1");
 *     std::future<etcd::Response> b = async.put("/b", "2");
 *     if (a.get().is_ok() && b.get().is_ok()) { ... }
 *
 * Watches, lease keep-alives and election observers are long-running streams:
 * use Watcher, KeepAlive and SyncClient::observe() for those.
 */
class AsyncClient {
 public:
  std::future<Response> head();

  std::future<Response> get(std::string const& key);
  std::future<Response> get(std::string const& key, int64_t revision);

  std::future<Response> set(std::string const& key, std::string const& value,
                            int64_t leaseId = 0);
  std::future<Response> add(std::string const& key, std::string const& value,
                            int64_t leaseId = 0);
  std::future<Response> put(std::string const& key, std::string const& value);
  std::future<Response> put(std::string const& key, std::string const& value,
                            int64_t leaseId);
  std::future<Response> modify(std::string const& key,
                               std::string const& value, int64_t leaseId = 0);
  std::future<Response> modify_if(std::string const& key,
                                  std::string const& value,
                                  std::string const& old_value,
                                  int64_t leaseId = 0);
  std::future<Response> modify_if(std::string const& key,
                                  std::string const& value, int64_t old_index,
                                  int64_t leaseId = 0);

  std::future<Response> rm(std::string const& key);
  std::future<Response> rm_if(std::string const& key,
                              std::string const& old_value);
  std::future<Response> rm_if(std::string const& key, int64_t old_index);
  std::future<Response> rmdir(std::string const& key, bool recursive = false);
  std::future<Response> rmdir(std::string const& key, const char* range_end);
  std::future<Response> rmdir(std::string const& key,
                              std::string const& range_end);

  std::future<Response> ls(std::string const& key);
  std::future<Response> ls(std::string const& key, size_t const limit);
  std::future<Response> ls(std::string const& key, size_t const limit,
                           int64_t revision);
  std::future<Response> ls(std::string const& key,
                           std::string const& range_end);
  std::future<Response> ls(std::string const& key, std::string const& range_end,
                           size_t const limit);
  std::future<Response> ls(std::string const& key, std::string const& range_end,
                           size_t const limit, int64_t revision);

  std::future<Response> keys(std::string const& key);
  std::future<Response> keys(std::string const& key, size_t const limit);
  std::future<Response> keys(std::string const& key, size_t const limit,
                             int64_t revision);
  std::future<Response> keys(std::string const& key,
                             std::string const& range_end);
  std::future<Response> keys(std::string const& key,
                             std::string const& range_end, size_t const limit);
  std::future<Response> keys(std::string const& key,
                             std::string const& range_end, size_t const limit,
                             int64_t revision);

  std::future<Response> leasegrant(int ttl);
  std::future<Response> leaserevoke(int64_t lease_id);
  std::future<Response> leasetimetolive(int64_t lease_id);
  std::future<Response> leases();

  std::future<Response> add_member(std::string const& peer_urls,
                                   bool is_learner);
  std::future<Response> list_member();
  std::future<Response> remove_member(uint64_t member_id);

  /**
   * Gains a lock at a key, with a lease of `lease_ttl` seconds (10 by default)
   * that the library keeps alive until unlock().
   */
  std::future<Response> lock(std::string const& key);
  std::future<Response> lock(std::string const& key, int lease_ttl);
  std::future<Response> lock_with_lease(std::string const& key,
                                        int64_t lease_id);
  std::future<Response> unlock(std::string const& lock_key);

  std::future<Response> txn(etcdv3::Transaction const& txn);

  std::future<Response> campaign(std::string const& name, int64_t lease_id,
                                 std::string const& value);
  std::future<Response> proclaim(std::string const& name, int64_t lease_id,
                                 std::string const& key, int64_t revision,
                                 std::string const& value);
  std::future<Response> leader(std::string const& name);
  std::future<Response> resign(std::string const& name, int64_t lease_id,
                               std::string const& key, int64_t revision);

  /**
   * Set the timeout of each request (zero: none). Shared with the SyncClient
   * and all other handles to the same client.
   */
  template <typename Rep, typename Period>
  void set_grpc_timeout(std::chrono::duration<Rep, Period> const& timeout) {
    set_timeout(std::chrono::duration_cast<std::chrono::microseconds>(timeout));
  }

  std::chrono::microseconds get_grpc_timeout() const;

 private:
  explicit AsyncClient(std::shared_ptr<detail::Connection> connection);

  void set_timeout(std::chrono::microseconds timeout);
  std::shared_ptr<detail::Connection> const& connection() const;

  struct State;
  std::shared_ptr<State> state_;

  friend class KeepAlive;
  friend class SyncClient;
  friend class Watcher;
};

}  // namespace etcd

#endif
