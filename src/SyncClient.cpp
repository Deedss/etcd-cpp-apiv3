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
#include <mutex>
#include <sstream>
#include <utility>

#include <grpc++/grpc++.h>
#include <grpc++/security/credentials.h>
#include <grpc++/support/status_code_enum.h>

#include "Connection.hpp"
#include "etcd/KeepAlive.hpp"
#include "etcd/SyncClient.hpp"
#include "etcd/v3/Transaction.hpp"
#include "etcd/v3/action_constants.hpp"
#include "v3/Action.hpp"
#include "v3/AsyncGRPC.hpp"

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
    : conn_(std::make_shared<detail::Connection>(
          address, grpc::InsecureChannelCredentials(),
          detail::client_arguments(grpc::ChannelArguments(), load_balancer))) {}

etcd::SyncClient::SyncClient(std::string const& address,
                             grpc::ChannelArguments const& arguments)
    : conn_(std::make_shared<detail::Connection>(
          address, grpc::InsecureChannelCredentials(),
          detail::client_arguments(arguments))) {}

etcd::SyncClient::SyncClient(std::string const& address,
                             std::string const& username,
                             std::string const& password,
                             int const auth_token_ttl,
                             std::string const& load_balancer)
    : conn_(std::make_shared<detail::Connection>(
          address, grpc::InsecureChannelCredentials(),
          detail::client_arguments(grpc::ChannelArguments(), load_balancer),
          username, password, auth_token_ttl)) {}

etcd::SyncClient::SyncClient(std::string const& address,
                             std::string const& username,
                             std::string const& password,
                             int const auth_token_ttl,
                             grpc::ChannelArguments const& arguments)
    : conn_(std::make_shared<detail::Connection>(
          address, grpc::InsecureChannelCredentials(),
          detail::client_arguments(arguments), username, password,
          auth_token_ttl)) {}

etcd::SyncClient::SyncClient(std::string const& address, std::string const& ca,
                             std::string const& cert,
                             std::string const& privkey,
                             std::string const& target_name_override,
                             std::string const& load_balancer)
    : conn_(std::make_shared<detail::Connection>(
          address, detail::make_ssl_credentials(ca, cert, privkey),
          detail::client_arguments(grpc::ChannelArguments(), load_balancer,
                                   target_name_override))) {}

etcd::SyncClient::SyncClient(std::string const& address, std::string const& ca,
                             std::string const& cert,
                             std::string const& privkey,
                             std::string const& target_name_override,
                             grpc::ChannelArguments const& arguments)
    : conn_(std::make_shared<detail::Connection>(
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

bool etcd::SyncClient::prepare(etcdv3::ActionParameters& params,
                               Response& error) {
  std::string token;
  grpc::Status status = conn_->auth_token(token, grpc_timeout);
  if (!status.ok()) {
    error = Response(status.error_code(),
                     "etcd authentication failed: " + status.error_message());
    return false;
  }
  params.auth_token = token;
  params.grpc_timeout = grpc_timeout;

  auto stubs = conn_->stubs();
  params.kv_stub = stubs->kv.get();
  params.watch_stub = stubs->watch.get();
  params.cluster_stub = stubs->cluster.get();
  params.lease_stub = stubs->lease.get();
  params.lock_stub = stubs->lock.get();
  params.election_stub = stubs->election.get();
  params.stubs_owner = stubs;
  return true;
}

template <typename T, typename... Extra>
etcd::Response etcd::SyncClient::run(etcdv3::ActionParameters const& base,
                                     Extra const&... extra) {
  for (int attempt = 0;; ++attempt) {
    etcdv3::ActionParameters params = base;
    Response error;
    if (!prepare(params, error)) {
      return error;
    }
    const std::string token = params.auth_token;
    Response resp =
        Response::create(std::make_shared<T>(std::move(params), extra...));

    // etcd rejected the token, e.g. it restarted and forgot its simple
    // tokens: authenticate again, and retry (the request wasn't applied)
    if (attempt == 0 && conn_->auth_enabled() &&
        resp.error_code() == grpc::StatusCode::UNAUTHENTICATED) {
      conn_->invalidate_token(token);
      continue;
    }
    if (resp.is_network_unavailable()) {
      conn_->report_unavailable();
    }
    return resp;
  }
}

etcd::Response etcd::SyncClient::head() {
  return run<etcdv3::AsyncHeadAction>(etcdv3::ActionParameters());
}

etcd::Response etcd::SyncClient::get(std::string const& key) {
  return get(key, 0);
}

etcd::Response etcd::SyncClient::get(std::string const& key,
                                     const int64_t revision) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.revision = revision;
  return run<etcdv3::AsyncRangeAction>(params);
}

etcd::Response etcd::SyncClient::set(std::string const& key,
                                     std::string const& value,
                                     const int64_t leaseid) {
  return put(key, value, leaseid);
}

etcd::Response etcd::SyncClient::add(std::string const& key,
                                     std::string const& value,
                                     const int64_t leaseid) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.value = value;
  params.lease_id = leaseid;
  return run<etcdv3::AsyncSetAction>(params, true /* create */);
}

etcd::Response etcd::SyncClient::put(std::string const& key,
                                     std::string const& value) {
  return put(key, value, 0);
}

etcd::Response etcd::SyncClient::put(std::string const& key,
                                     std::string const& value,
                                     const int64_t leaseId) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.value = value;
  params.lease_id = leaseId;
  return run<etcdv3::AsyncPutAction>(params);
}

etcd::Response etcd::SyncClient::modify(std::string const& key,
                                        std::string const& value,
                                        const int64_t leaseid) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.value = value;
  params.lease_id = leaseid;
  return run<etcdv3::AsyncUpdateAction>(params);
}

etcd::Response etcd::SyncClient::modify_if(std::string const& key,
                                           std::string const& value,
                                           std::string const& old_value,
                                           const int64_t leaseid) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.value = value;
  params.lease_id = leaseid;
  params.old_value = old_value;
  return run<etcdv3::AsyncCompareAndSwapAction>(
      params, etcdv3::AtomicityType::PREV_VALUE);
}

etcd::Response etcd::SyncClient::modify_if(std::string const& key,
                                           std::string const& value,
                                           int64_t old_index, int64_t leaseid) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.value = value;
  params.lease_id = leaseid;
  params.old_revision = old_index;
  return run<etcdv3::AsyncCompareAndSwapAction>(
      params, etcdv3::AtomicityType::PREV_INDEX);
}

etcd::Response etcd::SyncClient::rm(std::string const& key) {
  etcdv3::ActionParameters params;
  params.key = key;
  return run<etcdv3::AsyncDeleteAction>(params);
}

etcd::Response etcd::SyncClient::rm_if(std::string const& key,
                                       std::string const& old_value) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.old_value = old_value;
  return run<etcdv3::AsyncCompareAndDeleteAction>(
      params, etcdv3::AtomicityType::PREV_VALUE);
}

etcd::Response etcd::SyncClient::rm_if(std::string const& key,
                                       int64_t old_index) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.old_revision = old_index;
  return run<etcdv3::AsyncCompareAndDeleteAction>(
      params, etcdv3::AtomicityType::PREV_INDEX);
}

etcd::Response etcd::SyncClient::rmdir(std::string const& key, bool recursive) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.withPrefix = recursive;
  return run<etcdv3::AsyncDeleteAction>(params);
}

etcd::Response etcd::SyncClient::rmdir(std::string const& key,
                                       const char* range_end) {
  return rmdir(key, std::string(range_end));
}

etcd::Response etcd::SyncClient::rmdir(std::string const& key,
                                       std::string const& range_end) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.range_end = range_end;
  return run<etcdv3::AsyncDeleteAction>(params);
}

namespace {
// parameters of ls() and keys()
// (`prefix`: list all keys starting with `key`, else [key, range_end))
etcdv3::ActionParameters list_params(std::string const& key, bool prefix,
                                     std::string const& range_end,
                                     size_t const limit, bool const keys_only,
                                     int64_t revision) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.range_end = range_end;
  params.withPrefix = prefix;
  params.limit = static_cast<int64_t>(limit);
  params.keys_only = keys_only;
  params.revision = revision;
  return params;
}
}  // namespace

etcd::Response etcd::SyncClient::ls(std::string const& key) {
  return ls(key, 0 /* default: no limit */);
}

etcd::Response etcd::SyncClient::ls(std::string const& key,
                                    size_t const limit) {
  return ls(key, limit, 0);
}

etcd::Response etcd::SyncClient::ls(std::string const& key, size_t const limit,
                                    int64_t revision) {
  return run<etcdv3::AsyncRangeAction>(
      list_params(key, true, "", limit, false, revision));
}

etcd::Response etcd::SyncClient::ls(std::string const& key,
                                    std::string const& range_end) {
  return ls(key, range_end, 0 /* default: no limit */);
}

etcd::Response etcd::SyncClient::ls(std::string const& key,
                                    std::string const& range_end,
                                    size_t const limit) {
  return ls(key, range_end, limit, 0);
}

etcd::Response etcd::SyncClient::ls(std::string const& key,
                                    std::string const& range_end,
                                    size_t const limit, int64_t revision) {
  return run<etcdv3::AsyncRangeAction>(
      list_params(key, false, range_end, limit, false, revision));
}

etcd::Response etcd::SyncClient::keys(std::string const& key) {
  return keys(key, 0 /* default: no limit */);
}

etcd::Response etcd::SyncClient::keys(std::string const& key,
                                      size_t const limit) {
  return keys(key, limit, 0);
}

etcd::Response etcd::SyncClient::keys(std::string const& key,
                                      size_t const limit, int64_t revision) {
  return run<etcdv3::AsyncRangeAction>(
      list_params(key, true, "", limit, true, revision));
}

etcd::Response etcd::SyncClient::keys(std::string const& key,
                                      std::string const& range_end) {
  return keys(key, range_end, 0 /* default: no limit */);
}

etcd::Response etcd::SyncClient::keys(std::string const& key,
                                      std::string const& range_end,
                                      size_t const limit) {
  return keys(key, range_end, limit, 0);
}

etcd::Response etcd::SyncClient::keys(std::string const& key,
                                      std::string const& range_end,
                                      size_t const limit, int64_t revision) {
  return run<etcdv3::AsyncRangeAction>(
      list_params(key, false, range_end, limit, true, revision));
}

etcd::Response etcd::SyncClient::watch(std::string const& key, bool recursive) {
  return watch(key, 0 /* from current location */, recursive);
}

etcd::Response etcd::SyncClient::watch(std::string const& key,
                                       int64_t fromIndex, bool recursive) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.withPrefix = recursive;
  params.revision = fromIndex;
  return run<etcdv3::AsyncWatchAction>(params);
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
  etcdv3::ActionParameters params;
  params.key = key;
  params.range_end = range_end;
  params.revision = fromIndex;
  return run<etcdv3::AsyncWatchAction>(params);
}

etcd::Response etcd::SyncClient::leasegrant(int ttl) {
  etcdv3::ActionParameters params;
  params.ttl = ttl;
  return run<etcdv3::AsyncLeaseGrantAction>(params);
}

std::shared_ptr<etcd::KeepAlive> etcd::SyncClient::leasekeepalive(int ttl) {
  // the KeepAlive grants the lease and starts keeping it alive right away; if
  // the grant fails its Lease() is 0 and Check() reports the error
  return std::make_shared<etcd::KeepAlive>(*this, ttl);
}

etcd::Response etcd::SyncClient::leaserevoke(int64_t lease_id) {
  etcdv3::ActionParameters params;
  params.lease_id = lease_id;
  return run<etcdv3::AsyncLeaseRevokeAction>(params);
}

etcd::Response etcd::SyncClient::leasetimetolive(int64_t lease_id) {
  etcdv3::ActionParameters params;
  params.lease_id = lease_id;
  return run<etcdv3::AsyncLeaseTimeToLiveAction>(params);
}

etcd::Response etcd::SyncClient::leases() {
  return run<etcdv3::AsyncLeaseLeasesAction>(etcdv3::ActionParameters());
}

etcd::Response etcd::SyncClient::add_member(std::string const& peer_urls,
                                            bool is_learner) {
  etcdv3::ActionParameters params;
  std::istringstream iss(peer_urls);
  std::string peer_url;
  while (std::getline(iss, peer_url, ',')) {
    params.peer_urls.push_back(peer_url);
  }
  params.is_learner = is_learner;
  return run<etcdv3::AsyncAddMemberAction>(params);
}

etcd::Response etcd::SyncClient::list_member() {
  return run<etcdv3::AsyncListMemberAction>(etcdv3::ActionParameters());
}

etcd::Response etcd::SyncClient::remove_member(const uint64_t member_id) {
  etcdv3::ActionParameters params;
  params.member_id = member_id;
  return run<etcdv3::AsyncRemoveMemberAction>(params);
}

etcd::Response etcd::SyncClient::lock(std::string const& key) {
  // routines in lock usually will be fast, less than 10 seconds.
  //
  // (base on our experiences in vineyard and GraphScope).
  static const int DEFAULT_LEASE_TTL_FOR_LOCK = 10;
  return this->lock(key, DEFAULT_LEASE_TTL_FOR_LOCK);
}

etcd::Response etcd::SyncClient::lock(std::string const& key, int lease_ttl) {
  // grant the lease here, so that a failure is reported as the lock's error
  // instead of locking with no lease at all
  Response grant = this->leasegrant(lease_ttl);
  if (!grant.is_ok()) {
    return grant;
  }
  auto keepalive = std::make_shared<etcd::KeepAlive>(*this, lease_ttl,
                                                     grant.value().lease());
  return this->lock_internal(key, keepalive);
}

etcd::Response etcd::SyncClient::lock_internal(
    std::string const& key, std::shared_ptr<etcd::KeepAlive> const& keepalive) {
  const int64_t lease_id = keepalive->Lease();
  {
    std::lock_guard<std::mutex> lexical_scope_lock(mutex_for_keepalives);
    this->keep_alive_for_locks[lease_id] = keepalive;
  }

  etcdv3::ActionParameters params;
  params.key = key;
  params.lease_id = lease_id;
  Response lock_resp = run<etcdv3::AsyncLockAction>(params);
  // attach the lease id to the lock response
  lock_resp._value.leaseId = lease_id;

  if (lock_resp.is_ok()) {
    std::lock_guard<std::mutex> lexical_scope_lock(mutex_for_keepalives);
    this->leases_for_locks[lock_resp.lock_key()] = lease_id;
    return lock_resp;
  }

  // Failed, e.g. on a timeout. etcd may still grant the lock after we gave up
  // on it: revoking the lease releases it in that case.
  std::shared_ptr<KeepAlive> unused;
  {
    std::lock_guard<std::mutex> lexical_scope_lock(mutex_for_keepalives);
    auto it = this->keep_alive_for_locks.find(lease_id);
    if (it != this->keep_alive_for_locks.end()) {
      unused = std::move(it->second);
      this->keep_alive_for_locks.erase(it);
    }
  }
  if (unused) {
    unused->Cancel();
  }
  this->leaserevoke(lease_id);
  return lock_resp;
}

etcd::Response etcd::SyncClient::lock_with_lease(std::string const& key,
                                                 int64_t lease_id) {
  etcdv3::ActionParameters params;
  params.key = key;
  params.lease_id = lease_id;
  return run<etcdv3::AsyncLockAction>(params);
}

etcd::Response etcd::SyncClient::unlock(std::string const& lock_key) {
  etcdv3::ActionParameters params;
  params.key = lock_key;
  Response resp = run<etcdv3::AsyncUnlockAction>(params);

  // For a lock taken by lock(): stop keeping its lease alive, and revoke the
  // lease (which also releases the lock if the unlock above failed). The
  // network calls happen outside of the mutex.
  int64_t lease_id = 0;
  std::shared_ptr<KeepAlive> keepalive;
  {
    std::lock_guard<std::mutex> lexical_scope_lock(mutex_for_keepalives);
    auto p_lease = this->leases_for_locks.find(lock_key);
    if (p_lease != this->leases_for_locks.end()) {
      lease_id = p_lease->second;
      this->leases_for_locks.erase(p_lease);
      auto p_keepalive = this->keep_alive_for_locks.find(lease_id);
      if (p_keepalive != this->keep_alive_for_locks.end()) {
        keepalive = std::move(p_keepalive->second);
        this->keep_alive_for_locks.erase(p_keepalive);
      }
    }
  }
  if (keepalive) {
    keepalive->Cancel();
  }
  if (lease_id != 0) {
    this->leaserevoke(lease_id);
  }
  return resp;
}

etcd::Response etcd::SyncClient::txn(etcdv3::Transaction const& txn) {
  return run<etcdv3::AsyncTxnAction>(etcdv3::ActionParameters(), txn);
}

etcd::Response etcd::SyncClient::campaign(std::string const& name,
                                          int64_t lease_id,
                                          std::string const& value) {
  etcdv3::ActionParameters params;
  params.name = name;
  params.lease_id = lease_id;
  params.value = value;
  return run<etcdv3::AsyncCampaignAction>(params);
}

etcd::Response etcd::SyncClient::proclaim(std::string const& name,
                                          int64_t lease_id,
                                          std::string const& key,
                                          int64_t revision,
                                          std::string const& value) {
  etcdv3::ActionParameters params;
  params.name = name;
  params.lease_id = lease_id;
  params.key = key;
  params.revision = revision;
  params.value = value;
  return run<etcdv3::AsyncProclaimAction>(params);
}

etcd::Response etcd::SyncClient::leader(std::string const& name) {
  etcdv3::ActionParameters params;
  params.name = name;
  return run<etcdv3::AsyncLeaderAction>(params);
}

std::unique_ptr<etcd::SyncClient::Observer> etcd::SyncClient::observe(
    std::string const& name) {
  std::unique_ptr<etcd::SyncClient::Observer> observer(new Observer());
  etcdv3::ActionParameters params;
  params.name = name;
  if (prepare(params, observer->init_error)) {
    observer->action =
        std::make_shared<etcdv3::AsyncObserveAction>(std::move(params));
  }
  return observer;
}

etcd::Response etcd::SyncClient::resign(std::string const& name,
                                        int64_t lease_id,
                                        std::string const& key,
                                        int64_t revision) {
  etcdv3::ActionParameters params;
  params.name = name;
  params.lease_id = lease_id;
  params.key = key;
  params.revision = revision;
  return run<etcdv3::AsyncResignAction>(params);
}

std::string etcd::SyncClient::current_auth_token() const {
  std::string token;
  conn_->auth_token(token, grpc_timeout);
  return token;
}

std::shared_ptr<grpc::Channel> etcd::SyncClient::grpc_channel() const {
  return conn_->stubs()->channel;
}

etcd::SyncClient::Observer::~Observer() {
  if (this->action != nullptr) {
    this->action->CancelObserve();
    this->action = nullptr;
  }
}

etcd::Response etcd::SyncClient::Observer::WaitOnce() {
  if (this->action != nullptr) {
    return Response::create(this->action);
  } else {
    return init_error;
  }
}
