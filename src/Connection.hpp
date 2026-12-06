#ifndef __ETCD_CONNECTION_HPP__
#define __ETCD_CONNECTION_HPP__

#include <chrono>
#include <memory>
#include <mutex>
#include <random>
#include <string>

#include <grpc++/grpc++.h>

#include "proto/rpc.grpc.pb.h"
#include "proto/v3election.grpc.pb.h"
#include "proto/v3lock.grpc.pb.h"

namespace etcd {
namespace detail {

/**
 * The gRPC channel and the stubs on it, as they are at one point in time.
 *
 * A request takes a snapshot (a shared_ptr) and keeps it while it runs, so the
 * connection can swap in a new channel, e.g. after the endpoints resolve to
 * other addresses, without pulling the stubs from under a running call.
 */
struct Stubs {
  std::shared_ptr<grpc::Channel> channel;
  // resolved gRPC target, e.g. "ipv4:///10.0.0.1:2379"; empty if none of the
  // endpoints could be resolved (the channel then fails every call)
  std::string target;

  std::unique_ptr<etcdserverpb::KV::Stub> kv;
  std::unique_ptr<etcdserverpb::Watch::Stub> watch;
  std::unique_ptr<etcdserverpb::Cluster::Stub> cluster;
  std::unique_ptr<etcdserverpb::Lease::Stub> lease;
  std::unique_ptr<v3lockpb::Lock::Stub> lock;
  std::unique_ptr<v3electionpb::Election::Stub> election;
};

/**
 * Everything a client needs to talk to etcd: the channel (re-created when the
 * endpoints resolve differently) and, with username/password, the auth token.
 *
 * It is shared by a SyncClient and the Watchers and KeepAlives made from it,
 * so those keep working (and can reconnect) after the SyncClient is gone.
 */
class Connection {
 public:
  Connection(std::string const& endpoints,
             std::shared_ptr<grpc::ChannelCredentials> const& credentials,
             grpc::ChannelArguments const& arguments,
             std::string const& username = "",
             std::string const& password = "", int auth_token_ttl = 300);

  Connection(Connection const&) = delete;
  Connection& operator=(Connection const&) = delete;

  /**
   * The current channel and stubs. If no endpoint could be resolved so far,
   * this retries the resolution first (at most once per second).
   */
  std::shared_ptr<Stubs const> stubs();

  /**
   * Tell the connection that a call failed with UNAVAILABLE. It then resolves
   * the endpoints again (at most every few seconds) and switches to a new
   * channel if they now resolve to other addresses.
   */
  void report_unavailable();

  bool auth_enabled() const { return !username_.empty() && !password_.empty(); }

  /**
   * Get the auth token to send with a request, authenticating first if there
   * is no token yet or it is about to expire. `token` is empty when auth is
   * disabled. On failure returns the error of the Authenticate call.
   *
   * @param timeout timeout for the Authenticate call, zero for the default.
   */
  grpc::Status auth_token(std::string& token,
                          std::chrono::microseconds timeout =
                              std::chrono::microseconds::zero());

  /**
   * Drop `token` after etcd rejected it (e.g. etcd restarted and forgot its
   * simple tokens), so the next auth_token() authenticates again. Does nothing
   * if the token has already been replaced.
   */
  void invalidate_token(std::string const& token);

 private:
  void resolve_again(std::chrono::steady_clock::duration min_interval);

  const std::string endpoints_;
  const std::shared_ptr<grpc::ChannelCredentials> credentials_;
  const grpc::ChannelArguments arguments_;

  std::mutex stubs_mutex_;
  std::shared_ptr<Stubs const> stubs_;

  // held while resolving, so only one thread resolves at a time
  std::mutex resolve_mutex_;
  std::chrono::steady_clock::time_point last_resolve_;

  const std::string username_, password_;
  const std::chrono::seconds token_ttl_;
  std::mutex auth_mutex_;
  bool has_token_ = false;  // token_ is valid (it is empty if etcd has no auth)
  std::string token_;
  std::chrono::steady_clock::time_point token_updated_at_;
};

/**
 * Exponential backoff with jitter, for reconnect loops.
 */
class Backoff {
 public:
  Backoff(std::chrono::milliseconds initial, std::chrono::milliseconds max);

  // the next delay, which doubles every time up to the maximum
  std::chrono::milliseconds next();
  void reset() { current_ = initial_; }

 private:
  std::chrono::milliseconds initial_, max_, current_;
  std::minstd_rand random_;
};

/**
 * Resolve "http://host:port,https://host2:port" to a gRPC target like
 * "ipv4:///1.2.3.4:2379,5.6.7.8:2379". IPv4 addresses are preferred; returns
 * an empty string if no endpoint resolves.
 */
std::string resolve_endpoints(std::string const& endpoints);

}  // namespace detail
}  // namespace etcd

#endif
