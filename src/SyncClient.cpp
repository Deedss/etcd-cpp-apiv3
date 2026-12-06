#if defined(_WIN32)
// see also:
// https://stackoverflow.com/questions/2561368/illegal-token-on-right-side-of
#define NOMINMAX
#endif

#include <cerrno>
#include <cstring>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <sstream>

#include <grpcpp/grpcpp.h>

#include "Calls.hpp"
#include "Connection.hpp"
#include "ResponseAccess.hpp"
#include "etcd/KeepAlive.hpp"
#include "etcd/SyncClient.hpp"
#include "etcd/v3/Transaction.hpp"
#include "etcd/v3/action_constants.hpp"
#include "proto/rpc.grpc.pb.h"
#include "proto/v3election.grpc.pb.h"
#include "v3/Requests.hpp"
#include "v3/Responses.hpp"

namespace etcd {
namespace detail {

static std::string read_from_file(std::string const& filename) {
  std::ifstream file(filename.c_str(), std::ios::in);
  if (file.is_open()) {
    std::stringstream ss;
    ss << file.rdbuf();
    file.close();
    return ss.str();
  } else {
#ifndef NDEBUG
    std::cerr << "[error] failed to load given file '" << filename << "', "
              << strerror(errno) << std::endl;
#endif
    return std::string{};
  }
}

static std::shared_ptr<grpc::ChannelCredentials> make_ssl_credentials(
    std::string const& ca, std::string const& cert, std::string const& key) {
  grpc::SslCredentialsOptions options;
  options.pem_root_certs = read_from_file(ca);
  options.pem_cert_chain = read_from_file(cert);
  options.pem_private_key = read_from_file(key);
  return grpc::SslCredentials(options);
}

// The channel arguments every client uses, on top of the given ones.
static grpc::ChannelArguments client_arguments(
    grpc::ChannelArguments arguments, std::string const& load_balancer = "",
    std::string const& target_name_override = "") {
  arguments.SetMaxSendMessageSize(std::numeric_limits<int>::max());
  arguments.SetMaxReceiveMessageSize(std::numeric_limits<int>::max());
  if (!load_balancer.empty()) {
    arguments.SetLoadBalancingPolicyName(load_balancer);
  }
  if (!target_name_override.empty()) {
    arguments.SetString(GRPC_SSL_TARGET_NAME_OVERRIDE_ARG,
                        target_name_override);
  }
  return arguments;
}

}  // namespace detail
}  // namespace etcd

etcd::SyncClient::SyncClient(std::string const& address,
                             std::string const& load_balancer)
    : async_(std::make_shared<detail::Connection>(
          address, grpc::InsecureChannelCredentials(),
          detail::client_arguments(grpc::ChannelArguments(), load_balancer))) {}

etcd::SyncClient::SyncClient(std::string const& address,
                             grpc::ChannelArguments const& arguments)
    : async_(std::make_shared<detail::Connection>(
          address, grpc::InsecureChannelCredentials(),
          detail::client_arguments(arguments))) {}

etcd::SyncClient::SyncClient(std::string const& address,
                             std::string const& username,
                             std::string const& password,
                             int const auth_token_ttl,
                             std::string const& load_balancer)
    : async_(std::make_shared<detail::Connection>(
          address, grpc::InsecureChannelCredentials(),
          detail::client_arguments(grpc::ChannelArguments(), load_balancer),
          username, password, auth_token_ttl)) {}

etcd::SyncClient::SyncClient(std::string const& address,
                             std::string const& username,
                             std::string const& password,
                             int const auth_token_ttl,
                             grpc::ChannelArguments const& arguments)
    : async_(std::make_shared<detail::Connection>(
          address, grpc::InsecureChannelCredentials(),
          detail::client_arguments(arguments), username, password,
          auth_token_ttl)) {}

etcd::SyncClient::SyncClient(std::string const& address, std::string const& ca,
                             std::string const& cert,
                             std::string const& privkey,
                             std::string const& target_name_override,
                             std::string const& load_balancer)
    : async_(std::make_shared<detail::Connection>(
          address, detail::make_ssl_credentials(ca, cert, privkey),
          detail::client_arguments(grpc::ChannelArguments(), load_balancer,
                                   target_name_override))) {}

etcd::SyncClient::SyncClient(std::string const& address, std::string const& ca,
                             std::string const& cert,
                             std::string const& privkey,
                             std::string const& target_name_override,
                             grpc::ChannelArguments const& arguments)
    : async_(std::make_shared<detail::Connection>(
          address, detail::make_ssl_credentials(ca, cert, privkey),
          detail::client_arguments(arguments, "", target_name_override))) {}

std::unique_ptr<etcd::SyncClient> etcd::SyncClient::WithUrl(
    std::string const& etcd_url, std::string const& load_balancer) {
  return std::unique_ptr<SyncClient>(new SyncClient(etcd_url, load_balancer));
}

std::unique_ptr<etcd::SyncClient> etcd::SyncClient::WithUrl(
    std::string const& etcd_url, grpc::ChannelArguments const& arguments) {
  return std::unique_ptr<SyncClient>(new SyncClient(etcd_url, arguments));
}

std::unique_ptr<etcd::SyncClient> etcd::SyncClient::WithUser(
    std::string const& etcd_url, std::string const& username,
    std::string const& password, int const auth_token_ttl,
    std::string const& load_balancer) {
  return std::unique_ptr<SyncClient>(new SyncClient(
      etcd_url, username, password, auth_token_ttl, load_balancer));
}

std::unique_ptr<etcd::SyncClient> etcd::SyncClient::WithUser(
    std::string const& etcd_url, std::string const& username,
    std::string const& password, int const auth_token_ttl,
    grpc::ChannelArguments const& arguments) {
  return std::unique_ptr<SyncClient>(
      new SyncClient(etcd_url, username, password, auth_token_ttl, arguments));
}

std::unique_ptr<etcd::SyncClient> etcd::SyncClient::WithSSL(
    std::string const& etcd_url, std::string const& ca, std::string const& cert,
    std::string const& privkey, std::string const& target_name_override,
    std::string const& load_balancer) {
  return std::unique_ptr<SyncClient>(new SyncClient(
      etcd_url, ca, cert, privkey, target_name_override, load_balancer));
}

std::unique_ptr<etcd::SyncClient> etcd::SyncClient::WithSSL(
    std::string const& etcd_url, grpc::ChannelArguments const& arguments,
    std::string const& ca, std::string const& cert, std::string const& privkey,
    std::string const& target_name_override) {
  return std::unique_ptr<SyncClient>(new SyncClient(
      etcd_url, ca, cert, privkey, target_name_override, arguments));
}

etcd::SyncClient::~SyncClient() = default;

etcd::AsyncClient etcd::SyncClient::async() const { return async_; }

etcd::Response etcd::SyncClient::head() { return async_.head().get(); }

etcd::Response etcd::SyncClient::get(std::string const& key) {
  return async_.get(key).get();
}

etcd::Response etcd::SyncClient::get(std::string const& key,
                                     const int64_t revision) {
  return async_.get(key, revision).get();
}

etcd::Response etcd::SyncClient::set(std::string const& key,
                                     std::string const& value,
                                     const int64_t leaseid) {
  return async_.set(key, value, leaseid).get();
}

etcd::Response etcd::SyncClient::add(std::string const& key,
                                     std::string const& value,
                                     const int64_t leaseid) {
  return async_.add(key, value, leaseid).get();
}

etcd::Response etcd::SyncClient::put(std::string const& key,
                                     std::string const& value) {
  return async_.put(key, value).get();
}

etcd::Response etcd::SyncClient::put(std::string const& key,
                                     std::string const& value,
                                     const int64_t leaseId) {
  return async_.put(key, value, leaseId).get();
}

etcd::Response etcd::SyncClient::modify(std::string const& key,
                                        std::string const& value,
                                        const int64_t leaseid) {
  return async_.modify(key, value, leaseid).get();
}

etcd::Response etcd::SyncClient::modify_if(std::string const& key,
                                           std::string const& value,
                                           std::string const& old_value,
                                           const int64_t leaseid) {
  return async_.modify_if(key, value, old_value, leaseid).get();
}

etcd::Response etcd::SyncClient::modify_if(std::string const& key,
                                           std::string const& value,
                                           int64_t old_index, int64_t leaseid) {
  return async_.modify_if(key, value, old_index, leaseid).get();
}

etcd::Response etcd::SyncClient::rm(std::string const& key) {
  return async_.rm(key).get();
}

etcd::Response etcd::SyncClient::rm_if(std::string const& key,
                                       std::string const& old_value) {
  return async_.rm_if(key, old_value).get();
}

etcd::Response etcd::SyncClient::rm_if(std::string const& key,
                                       int64_t old_index) {
  return async_.rm_if(key, old_index).get();
}

etcd::Response etcd::SyncClient::rmdir(std::string const& key, bool recursive) {
  return async_.rmdir(key, recursive).get();
}

etcd::Response etcd::SyncClient::rmdir(std::string const& key,
                                       const char* range_end) {
  return async_.rmdir(key, range_end).get();
}

etcd::Response etcd::SyncClient::rmdir(std::string const& key,
                                       std::string const& range_end) {
  return async_.rmdir(key, range_end).get();
}

etcd::Response etcd::SyncClient::ls(std::string const& key) {
  return async_.ls(key).get();
}

etcd::Response etcd::SyncClient::ls(std::string const& key,
                                    size_t const limit) {
  return async_.ls(key, limit).get();
}

etcd::Response etcd::SyncClient::ls(std::string const& key, size_t const limit,
                                    int64_t revision) {
  return async_.ls(key, limit, revision).get();
}

etcd::Response etcd::SyncClient::ls(std::string const& key,
                                    std::string const& range_end) {
  return async_.ls(key, range_end).get();
}

etcd::Response etcd::SyncClient::ls(std::string const& key,
                                    std::string const& range_end,
                                    size_t const limit) {
  return async_.ls(key, range_end, limit).get();
}

etcd::Response etcd::SyncClient::ls(std::string const& key,
                                    std::string const& range_end,
                                    size_t const limit, int64_t revision) {
  return async_.ls(key, range_end, limit, revision).get();
}

etcd::Response etcd::SyncClient::keys(std::string const& key) {
  return async_.keys(key).get();
}

etcd::Response etcd::SyncClient::keys(std::string const& key,
                                      size_t const limit) {
  return async_.keys(key, limit).get();
}

etcd::Response etcd::SyncClient::keys(std::string const& key,
                                      size_t const limit, int64_t revision) {
  return async_.keys(key, limit, revision).get();
}

etcd::Response etcd::SyncClient::keys(std::string const& key,
                                      std::string const& range_end) {
  return async_.keys(key, range_end).get();
}

etcd::Response etcd::SyncClient::keys(std::string const& key,
                                      std::string const& range_end,
                                      size_t const limit) {
  return async_.keys(key, range_end, limit).get();
}

etcd::Response etcd::SyncClient::keys(std::string const& key,
                                      std::string const& range_end,
                                      size_t const limit, int64_t revision) {
  return async_.keys(key, range_end, limit, revision).get();
}

namespace {

// Waits on a new watch stream for the first change after `revision`
// (0: from now), within the client's timeout.
etcd::Response watch_once(std::shared_ptr<etcd::detail::Connection> const& conn,
                          std::chrono::microseconds timeout,
                          etcdserverpb::WatchCreateRequest const& create,
                          bool& unauthenticated, std::string& token) {
  using etcd::detail::ResponseAccess;
  const auto started_at = std::chrono::high_resolution_clock::now();
  auto stubs = conn->stubs();
  grpc::Status status = conn->auth_token(token, timeout);
  if (!status.ok()) {
    return etcd::detail::auth_error(status);
  }

  grpc::ClientContext context;
  etcd::detail::add_metadata(context, token, true);
  if (timeout > std::chrono::microseconds::zero()) {
    context.set_deadline(std::chrono::system_clock::now() + timeout);
  }
  auto stream = stubs->watch->Watch(&context);
  etcdserverpb::WatchRequest request;
  *request.mutable_create_request() = create;

  etcdserverpb::WatchResponse reply;
  bool replied = false;
  if (stream->Write(request)) {
    while (stream->Read(&reply)) {
      // stop at: etcd cancelled the watch (the response says why), a watch
      // for a future revision (returns right away without events), or the
      // first change
      if (reply.canceled() ||
          (reply.created() &&
           reply.header().revision() < create.start_revision()) ||
          reply.events_size() > 0) {
        replied = true;
        break;
      }
    }
  }
  if (replied) {
    // done with the stream (this also cancels the watch in etcd); otherwise
    // the stream has ended already, and Finish() tells why
    context.TryCancel();
  }
  status = stream->Finish();

  etcdv3::AsyncWatchResponse parsed;
  parsed.set_action(etcdv3::WATCH_ACTION);
  parsed.set_watch_id(reply.watch_id());
  if (replied) {
    parsed.ParseResponse(reply);
  } else {
    unauthenticated =
        status.error_code() == grpc::StatusCode::UNAUTHENTICATED;
    if (status.error_code() == grpc::StatusCode::UNAVAILABLE) {
      conn->report_unavailable();
    }
    parsed.set_error_code(status.error_code());
    parsed.set_error_message(status.error_message());
  }
  return ResponseAccess::from(parsed,
                              etcd::detail::duration_till_now(started_at));
}

etcd::Response watch(etcd::AsyncClient const& client,
                     std::shared_ptr<etcd::detail::Connection> const& conn,
                     std::string const& key, std::string const& range_end,
                     bool recursive, int64_t revision) {
  etcdserverpb::WatchCreateRequest create;
  etcdv3::detail::make_request_with_ranges(create, key, range_end, recursive);
  create.set_prev_kv(true);
  create.set_start_revision(revision);
  for (int attempt = 0;; ++attempt) {
    bool unauthenticated = false;
    std::string token;
    etcd::Response response = watch_once(conn, client.get_grpc_timeout(),
                                         create, unauthenticated, token);
    if (unauthenticated && attempt == 0 && conn->auth_enabled()) {
      // e.g. etcd restarted and forgot its simple tokens
      conn->invalidate_token(token);
      continue;
    }
    return response;
  }
}

}  // namespace

etcd::Response etcd::SyncClient::watch(std::string const& key, bool recursive) {
  return watch(key, 0 /* from current location */, recursive);
}

etcd::Response etcd::SyncClient::watch(std::string const& key,
                                       int64_t fromIndex, bool recursive) {
  return ::watch(async_, async_.connection(), key, "", recursive, fromIndex);
}

etcd::Response etcd::SyncClient::watch(std::string const& key,
                                       const char* range_end) {
  return watch(key, std::string(range_end));
}

etcd::Response etcd::SyncClient::watch(std::string const& key,
                                       std::string const& range_end) {
  return watch(key, range_end, 0 /* from current location */);
}

etcd::Response etcd::SyncClient::watch(std::string const& key,
                                       std::string const& range_end,
                                       int64_t fromIndex) {
  return ::watch(async_, async_.connection(), key, range_end, false,
                 fromIndex);
}

etcd::Response etcd::SyncClient::leasegrant(int ttl) {
  return async_.leasegrant(ttl).get();
}

std::shared_ptr<etcd::KeepAlive> etcd::SyncClient::leasekeepalive(int ttl) {
  // the KeepAlive grants the lease and starts keeping it alive right away; if
  // the grant fails its Lease() is 0 and Check() reports the error
  return std::make_shared<etcd::KeepAlive>(*this, ttl);
}

etcd::Response etcd::SyncClient::leaserevoke(int64_t lease_id) {
  return async_.leaserevoke(lease_id).get();
}

etcd::Response etcd::SyncClient::leasetimetolive(int64_t lease_id) {
  return async_.leasetimetolive(lease_id).get();
}

etcd::Response etcd::SyncClient::leases() { return async_.leases().get(); }

etcd::Response etcd::SyncClient::add_member(std::string const& peer_urls,
                                            bool is_learner) {
  return async_.add_member(peer_urls, is_learner).get();
}

etcd::Response etcd::SyncClient::list_member() {
  return async_.list_member().get();
}

etcd::Response etcd::SyncClient::remove_member(const uint64_t member_id) {
  return async_.remove_member(member_id).get();
}

etcd::Response etcd::SyncClient::lock(std::string const& key) {
  return async_.lock(key).get();
}

etcd::Response etcd::SyncClient::lock(std::string const& key, int lease_ttl) {
  return async_.lock(key, lease_ttl).get();
}

etcd::Response etcd::SyncClient::lock_with_lease(std::string const& key,
                                                 int64_t lease_id) {
  return async_.lock_with_lease(key, lease_id).get();
}

etcd::Response etcd::SyncClient::unlock(std::string const& lock_key) {
  return async_.unlock(lock_key).get();
}

etcd::Response etcd::SyncClient::txn(etcdv3::Transaction const& txn) {
  return async_.txn(txn).get();
}

etcd::Response etcd::SyncClient::campaign(std::string const& name,
                                          int64_t lease_id,
                                          std::string const& value) {
  return async_.campaign(name, lease_id, value).get();
}

etcd::Response etcd::SyncClient::proclaim(std::string const& name,
                                          int64_t lease_id,
                                          std::string const& key,
                                          int64_t revision,
                                          std::string const& value) {
  return async_.proclaim(name, lease_id, key, revision, value).get();
}

etcd::Response etcd::SyncClient::leader(std::string const& name) {
  return async_.leader(name).get();
}

etcd::Response etcd::SyncClient::resign(std::string const& name,
                                        int64_t lease_id,
                                        std::string const& key,
                                        int64_t revision) {
  return async_.resign(name, lease_id, key, revision).get();
}

// An election observe stream, read on the caller's thread.
struct etcd::SyncClient::Observer::Stream {
  std::shared_ptr<detail::Connection> conn;  // keeps the channel alive
  grpc::ClientContext context;
  std::unique_ptr<grpc::ClientReader<v3electionpb::LeaderResponse>> reader;
  // set once the stream has ended: returned by every WaitOnce()
  bool ended = false;
  Response error;

  void end(grpc::Status status) {
    if (status.ok()) {
      status = grpc::Status(grpc::StatusCode::CANCELLED,
                            "the election observe stream has ended");
    }
    ended = true;
    error = detail::ResponseAccess::error(status.error_code(),
                                          status.error_message());
  }
};

etcd::SyncClient::Observer::Observer() : stream_(new Stream()) {}

std::unique_ptr<etcd::SyncClient::Observer> etcd::SyncClient::observe(
    std::string const& name) {
  std::unique_ptr<Observer> observer(new Observer());
  Observer::Stream& s = *observer->stream_;
  s.conn = async_.connection();

  std::string token;
  grpc::Status status = s.conn->auth_token(token, get_grpc_timeout());
  if (!status.ok()) {
    s.ended = true;
    s.error = detail::auth_error(status);
    return observer;
  }
  // n.b.: no deadline: the stream runs until the observer is destroyed
  detail::add_metadata(s.context, token, false);
  v3electionpb::LeaderRequest request;
  request.set_name(name);
  s.reader = s.conn->stubs()->election->Observe(&s.context, request);
  return observer;
}

etcd::SyncClient::Observer::~Observer() {
  Stream& s = *stream_;
  if (s.reader && !s.ended) {
    // ends the stream; Finish() then returns right away
    s.context.TryCancel();
    s.reader->Finish();
  }
}

etcd::Response etcd::SyncClient::Observer::WaitOnce() {
  Stream& s = *stream_;
  if (s.ended) {
    return s.error;
  }
  const auto started_at = std::chrono::high_resolution_clock::now();
  v3electionpb::LeaderResponse reply;
  if (!s.reader->Read(&reply)) {
    s.end(s.reader->Finish());
    if (s.error.error_code() == grpc::StatusCode::UNAVAILABLE) {
      s.conn->report_unavailable();
    }
    return s.error;
  }
  etcdv3::AsyncObserveResponse parsed;
  parsed.set_action(etcdv3::OBSERVE_ACTION);
  parsed.ParseResponse(reply);
  return detail::ResponseAccess::from(parsed,
                                      detail::duration_till_now(started_at));
}

std::string etcd::SyncClient::current_auth_token() const {
  std::string token;
  async_.connection()->auth_token(token, get_grpc_timeout());
  return token;
}

std::shared_ptr<grpc::Channel> etcd::SyncClient::grpc_channel() const {
  return async_.connection()->stubs()->channel;
}
