#include "etcd/AsyncClient.hpp"

#include <atomic>
#include <map>
#include <mutex>
#include <sstream>
#include <utility>

#include "Calls.hpp"
#include "Connection.hpp"
#include "ResponseAccess.hpp"
#include "etcd/KeepAlive.hpp"
#include "etcd/v3/Transaction.hpp"
#include "etcd/v3/action_constants.hpp"
#include "proto/rpc.grpc.pb.h"
#include "proto/v3election.grpc.pb.h"
#include "proto/v3lock.grpc.pb.h"
#include "v3/Requests.hpp"
#include "v3/Responses.hpp"

using etcdserverpb::DeleteRangeRequest;
using etcdserverpb::LeaseGrantRequest;
using etcdserverpb::LeaseLeasesRequest;
using etcdserverpb::LeaseRevokeRequest;
using etcdserverpb::LeaseTimeToLiveRequest;
using etcdserverpb::MemberAddRequest;
using etcdserverpb::MemberListRequest;
using etcdserverpb::MemberRemoveRequest;
using etcdserverpb::PutRequest;
using etcdserverpb::RangeRequest;
using etcdserverpb::TxnRequest;
using v3electionpb::CampaignRequest;
using v3electionpb::LeaderKey;
using v3electionpb::LeaderRequest;
using v3electionpb::ProclaimRequest;
using v3electionpb::ResignRequest;
using v3lockpb::LockRequest;
using v3lockpb::UnlockRequest;

// Starts `method` of the `stub` in Stubs on gRPC's callback API.
#define ETCD_RPC(stub, method)                                              \
  [](::etcd::detail::Stubs const& s, ::grpc::ClientContext* context,        \
     auto const* request, auto* reply, ::etcd::detail::Completion done) {   \
    s.stub->async()->method(context, request, reply, std::move(done));     \
  }

struct etcd::AsyncClient::State {
  std::shared_ptr<detail::Connection> conn;
  std::atomic<int64_t> timeout_us{0};

  // lock() keeps the lease of each lock alive until unlock()
  std::mutex lock_mutex;
  std::map<std::string, int64_t> leases_for_locks;
  std::map<int64_t, std::shared_ptr<KeepAlive>> keep_alive_for_locks;

  std::chrono::microseconds timeout() const {
    return std::chrono::microseconds(timeout_us.load());
  }
};

namespace {

using etcd::Response;
using etcd::detail::UnaryCall;

// parses a successful reply with the parser P
template <typename P, typename Resp>
etcdv3::V3Response parse(Resp& reply) {
  P parsed;
  parsed.ParseResponse(reply);
  return parsed;
}

etcdv3::V3Response parse_range(etcdserverpb::RangeResponse& reply,
                               bool prefix) {
  etcdv3::AsyncRangeResponse parsed;
  parsed.ParseResponse(reply, prefix);
  return parsed;
}

// Parses a transaction reply; if the transaction failed (and parsing found
// no error), reports `error_code` with `error_message`.
etcdv3::V3Response parse_txn(etcdserverpb::TxnResponse& reply,
                             int error_code, std::string const& error_message,
                             bool overwrite_error = false) {
  etcdv3::AsyncTxnResponse parsed;
  parsed.ParseResponse(reply);
  if (!reply.succeeded() &&
      (overwrite_error || parsed.get_error_code() == 0)) {
    parsed.set_error_code(error_code);
    parsed.set_error_message(error_message);
  }
  return parsed;
}

std::function<void(Response)> fulfil(
    std::shared_ptr<std::promise<Response>> const& promise) {
  return [promise](Response response) {
    promise->set_value(std::move(response));
  };
}

// Runs one unary call with the client's connection and timeout, and calls
// `done` with the response.
template <typename Req, typename Resp, typename S, typename Start,
          typename Parse>
void start_call(S const& state,
                std::shared_ptr<etcd::detail::Stubs const> stubs, Req request,
                Start start, Parse parse, char const* action,
                std::function<void(Response)> done) {
  UnaryCall<Req, Resp>::run(state->conn, std::move(stubs), state->timeout(),
                            std::move(request), start, parse, action,
                            std::move(done));
}

// Runs one unary call; the future gets the response.
template <typename Req, typename Resp, typename S, typename Start,
          typename Parse>
std::future<Response> call(S const& state, Req request, Start start,
                           Parse parse, char const* action) {
  auto promise = std::make_shared<std::promise<Response>>();
  auto future = promise->get_future();
  start_call<Req, Resp>(state, state->conn->stubs(), std::move(request), start,
                        parse, action, fulfil(promise));
  return future;
}

template <typename S>
std::future<Response> range(S const& state, std::string const& key,
                            std::string const& range_end, bool prefix,
                            int64_t limit, bool keys_only, int64_t revision) {
  RangeRequest request;
  etcdv3::detail::make_request_with_ranges(request, key, range_end, prefix);
  if (revision > 0) {
    request.set_revision(revision);
  }
  request.set_limit(limit);
  request.set_sort_order(RangeRequest::NONE);
  request.set_keys_only(keys_only);
  // a key alone must exist, a prefix or range may be empty
  const bool many = prefix || !range_end.empty();
  return call<RangeRequest, etcdserverpb::RangeResponse>(
      state, std::move(request), ETCD_RPC(kv, Range),
      [many](etcdserverpb::RangeResponse& reply) {
        return parse_range(reply, many);
      },
      etcdv3::GET_ACTION);
}

template <typename S>
std::future<Response> delete_range(S const& state, std::string const& key,
                                   std::string const& range_end,
                                   bool recursive) {
  DeleteRangeRequest request;
  etcdv3::detail::make_request_with_ranges(request, key, range_end, recursive);
  request.set_prev_kv(true);
  return call<DeleteRangeRequest, etcdserverpb::DeleteRangeResponse>(
      state, std::move(request), ETCD_RPC(kv, DeleteRange),
      parse<etcdv3::AsyncDeleteResponse, etcdserverpb::DeleteRangeResponse>,
      etcdv3::DELETE_ACTION);
}

template <typename S, typename Parse>
std::future<Response> transaction(S const& state, etcdv3::Transaction const& txn,
                                  Parse parse, char const* action) {
  return call<TxnRequest, etcdserverpb::TxnResponse>(
      state, *txn.txn_request, ETCD_RPC(kv, Txn), parse, action);
}

LeaderKey* leader_key(std::string const& name, int64_t lease_id,
                      std::string const& key, int64_t revision) {
  auto leader = new LeaderKey();
  leader->set_name(name);
  leader->set_key(key);
  leader->set_rev(revision);
  leader->set_lease(lease_id);
  return leader;
}

}  // namespace

etcd::AsyncClient::AsyncClient(std::shared_ptr<detail::Connection> connection)
    : state_(std::make_shared<State>()) {
  state_->conn = std::move(connection);
}

void etcd::AsyncClient::set_timeout(std::chrono::microseconds timeout) {
  state_->timeout_us.store(timeout.count());
}

std::chrono::microseconds etcd::AsyncClient::get_grpc_timeout() const {
  return state_->timeout();
}

std::shared_ptr<etcd::detail::Connection> const&
etcd::AsyncClient::connection() const {
  return state_->conn;
}

std::future<Response> etcd::AsyncClient::head() {
  RangeRequest request;
  request.set_key(etcdv3::NUL);
  request.set_limit(1);
  return call<RangeRequest, etcdserverpb::RangeResponse>(
      state_, std::move(request), ETCD_RPC(kv, Range),
      parse<etcdv3::AsyncHeadResponse, etcdserverpb::RangeResponse>,
      etcdv3::GET_ACTION);
}

std::future<Response> etcd::AsyncClient::get(std::string const& key) {
  return get(key, 0);
}

std::future<Response> etcd::AsyncClient::get(std::string const& key,
                                             int64_t revision) {
  return range(state_, key, "", false, 0, false, revision);
}

std::future<Response> etcd::AsyncClient::set(std::string const& key,
                                             std::string const& value,
                                             int64_t leaseId) {
  return put(key, value, leaseId);
}

std::future<Response> etcd::AsyncClient::add(std::string const& key,
                                             std::string const& value,
                                             int64_t leaseId) {
  etcdv3::Transaction txn;
  txn.add_compare_mod(key, 0 /* doesn't exist */);
  txn.add_success_put(key, value, leaseId);
  // backwards compatibility: return the value
  txn.add_success_range(key);
  txn.add_failure_range(key);
  return transaction(
      state_, txn,
      [](etcdserverpb::TxnResponse& reply) {
        etcdv3::AsyncTxnResponse parsed;
        parsed.ParseResponse(reply);
        if (!reply.succeeded()) {
          parsed.set_error_code(etcdv3::ERROR_KEY_ALREADY_EXISTS);
          parsed.set_error_message("etcd-cpp-apiv3: key already exists");
        }
        return etcdv3::V3Response(parsed);
      },
      etcdv3::CREATE_ACTION);
}

std::future<Response> etcd::AsyncClient::put(std::string const& key,
                                             std::string const& value) {
  return put(key, value, 0);
}

std::future<Response> etcd::AsyncClient::put(std::string const& key,
                                             std::string const& value,
                                             int64_t leaseId) {
  PutRequest request;
  request.set_key(key);
  request.set_value(value);
  request.set_lease(leaseId);
  request.set_prev_kv(true);
  return call<PutRequest, etcdserverpb::PutResponse>(
      state_, std::move(request), ETCD_RPC(kv, Put),
      parse<etcdv3::AsyncPutResponse, etcdserverpb::PutResponse>,
      etcdv3::PUT_ACTION);
}

std::future<Response> etcd::AsyncClient::modify(std::string const& key,
                                                std::string const& value,
                                                int64_t leaseId) {
  etcdv3::Transaction txn;
  txn.add_compare_version(key, etcdv3::CompareResult::GREATER, 0);  // exists
  txn.add_success_put(key, value, leaseId, true /* prev_kv */);
  // backwards compatibility: return the value
  txn.add_success_range(key);
  txn.add_failure_range(key);
  return transaction(
      state_, txn,
      [](etcdserverpb::TxnResponse& reply) {
        etcdv3::AsyncTxnResponse parsed;
        if (reply.succeeded()) {
          parsed.ParseResponse(reply);
        } else {
          parsed.set_error_code(etcdv3::ERROR_KEY_NOT_FOUND);
          parsed.set_error_message("etcd-cpp-apiv3: key not found");
        }
        return etcdv3::V3Response(parsed);
      },
      etcdv3::UPDATE_ACTION);
}

std::future<Response> etcd::AsyncClient::modify_if(std::string const& key,
                                                   std::string const& value,
                                                   std::string const& old_value,
                                                   int64_t leaseId) {
  etcdv3::Transaction txn;
  txn.setup_compare_and_swap(key, old_value, value, leaseId);
  // backwards compatibility: return the value
  txn.add_success_range(key);
  return transaction(
      state_, txn,
      [](etcdserverpb::TxnResponse& reply) {
        return parse_txn(reply, etcdv3::ERROR_COMPARE_FAILED,
                         "etcd-cpp-apiv3: compare failed");
      },
      etcdv3::COMPARESWAP_ACTION);
}

std::future<Response> etcd::AsyncClient::modify_if(std::string const& key,
                                                   std::string const& value,
                                                   int64_t old_index,
                                                   int64_t leaseId) {
  etcdv3::Transaction txn;
  txn.setup_compare_and_swap(key, old_index, value, leaseId);
  // backwards compatibility: return the value
  txn.add_success_range(key);
  return transaction(
      state_, txn,
      [](etcdserverpb::TxnResponse& reply) {
        return parse_txn(reply, etcdv3::ERROR_COMPARE_FAILED,
                         "etcd-cpp-apiv3: compare failed");
      },
      etcdv3::COMPARESWAP_ACTION);
}

std::future<Response> etcd::AsyncClient::rm(std::string const& key) {
  return delete_range(state_, key, "", false);
}

std::future<Response> etcd::AsyncClient::rm_if(std::string const& key,
                                               std::string const& old_value) {
  etcdv3::Transaction txn;
  txn.setup_compare_and_delete(key, old_value, key);
  return transaction(
      state_, txn,
      [](etcdserverpb::TxnResponse& reply) {
        return parse_txn(reply, etcdv3::ERROR_COMPARE_FAILED,
                         "etcd-cpp-apiv3: compare failed", true);
      },
      etcdv3::COMPAREDELETE_ACTION);
}

std::future<Response> etcd::AsyncClient::rm_if(std::string const& key,
                                               int64_t old_index) {
  etcdv3::Transaction txn;
  txn.setup_compare_and_delete(key, old_index, key);
  return transaction(
      state_, txn,
      [](etcdserverpb::TxnResponse& reply) {
        return parse_txn(reply, etcdv3::ERROR_COMPARE_FAILED,
                         "etcd-cpp-apiv3: compare failed", true);
      },
      etcdv3::COMPAREDELETE_ACTION);
}

std::future<Response> etcd::AsyncClient::rmdir(std::string const& key,
                                               bool recursive) {
  return delete_range(state_, key, "", recursive);
}

std::future<Response> etcd::AsyncClient::rmdir(std::string const& key,
                                               const char* range_end) {
  return rmdir(key, std::string(range_end));
}

std::future<Response> etcd::AsyncClient::rmdir(std::string const& key,
                                               std::string const& range_end) {
  return delete_range(state_, key, range_end, false);
}

std::future<Response> etcd::AsyncClient::ls(std::string const& key) {
  return ls(key, 0);
}

std::future<Response> etcd::AsyncClient::ls(std::string const& key,
                                            size_t const limit) {
  return ls(key, limit, 0);
}

std::future<Response> etcd::AsyncClient::ls(std::string const& key,
                                            size_t const limit,
                                            int64_t revision) {
  return range(state_, key, "", true, static_cast<int64_t>(limit), false,
               revision);
}

std::future<Response> etcd::AsyncClient::ls(std::string const& key,
                                            std::string const& range_end) {
  return ls(key, range_end, 0);
}

std::future<Response> etcd::AsyncClient::ls(std::string const& key,
                                            std::string const& range_end,
                                            size_t const limit) {
  return ls(key, range_end, limit, 0);
}

std::future<Response> etcd::AsyncClient::ls(std::string const& key,
                                            std::string const& range_end,
                                            size_t const limit,
                                            int64_t revision) {
  return range(state_, key, range_end, false, static_cast<int64_t>(limit),
               false, revision);
}

std::future<Response> etcd::AsyncClient::keys(std::string const& key) {
  return keys(key, 0);
}

std::future<Response> etcd::AsyncClient::keys(std::string const& key,
                                              size_t const limit) {
  return keys(key, limit, 0);
}

std::future<Response> etcd::AsyncClient::keys(std::string const& key,
                                              size_t const limit,
                                              int64_t revision) {
  return range(state_, key, "", true, static_cast<int64_t>(limit), true,
               revision);
}

std::future<Response> etcd::AsyncClient::keys(std::string const& key,
                                              std::string const& range_end) {
  return keys(key, range_end, 0);
}

std::future<Response> etcd::AsyncClient::keys(std::string const& key,
                                              std::string const& range_end,
                                              size_t const limit) {
  return keys(key, range_end, limit, 0);
}

std::future<Response> etcd::AsyncClient::keys(std::string const& key,
                                              std::string const& range_end,
                                              size_t const limit,
                                              int64_t revision) {
  return range(state_, key, range_end, false, static_cast<int64_t>(limit),
               true, revision);
}

std::future<Response> etcd::AsyncClient::leasegrant(int ttl) {
  LeaseGrantRequest request;
  request.set_ttl(ttl);
  return call<LeaseGrantRequest, etcdserverpb::LeaseGrantResponse>(
      state_, std::move(request), ETCD_RPC(lease, LeaseGrant),
      parse<etcdv3::AsyncLeaseGrantResponse, etcdserverpb::LeaseGrantResponse>,
      etcdv3::LEASEGRANT);
}

std::future<Response> etcd::AsyncClient::leaserevoke(int64_t lease_id) {
  LeaseRevokeRequest request;
  request.set_id(lease_id);
  return call<LeaseRevokeRequest, etcdserverpb::LeaseRevokeResponse>(
      state_, std::move(request), ETCD_RPC(lease, LeaseRevoke),
      parse<etcdv3::AsyncLeaseRevokeResponse,
            etcdserverpb::LeaseRevokeResponse>,
      etcdv3::LEASEREVOKE);
}

std::future<Response> etcd::AsyncClient::leasetimetolive(int64_t lease_id) {
  LeaseTimeToLiveRequest request;
  request.set_id(lease_id);
  return call<LeaseTimeToLiveRequest, etcdserverpb::LeaseTimeToLiveResponse>(
      state_, std::move(request), ETCD_RPC(lease, LeaseTimeToLive),
      parse<etcdv3::AsyncLeaseTimeToLiveResponse,
            etcdserverpb::LeaseTimeToLiveResponse>,
      etcdv3::LEASETIMETOLIVE);
}

std::future<Response> etcd::AsyncClient::leases() {
  return call<LeaseLeasesRequest, etcdserverpb::LeaseLeasesResponse>(
      state_, LeaseLeasesRequest(), ETCD_RPC(lease, LeaseLeases),
      parse<etcdv3::AsyncLeaseLeasesResponse,
            etcdserverpb::LeaseLeasesResponse>,
      etcdv3::LEASELEASES);
}

std::future<Response> etcd::AsyncClient::add_member(
    std::string const& peer_urls, bool is_learner) {
  MemberAddRequest request;
  std::istringstream iss(peer_urls);
  std::string peer_url;
  while (std::getline(iss, peer_url, ',')) {
    request.add_peerurls(peer_url);
  }
  request.set_islearner(is_learner);
  return call<MemberAddRequest, etcdserverpb::MemberAddResponse>(
      state_, std::move(request), ETCD_RPC(cluster, MemberAdd),
      parse<etcdv3::AsyncMemberAddResponse, etcdserverpb::MemberAddResponse>,
      etcdv3::ADDMEMBER);
}

std::future<Response> etcd::AsyncClient::list_member() {
  return call<MemberListRequest, etcdserverpb::MemberListResponse>(
      state_, MemberListRequest(), ETCD_RPC(cluster, MemberList),
      parse<etcdv3::AsyncMemberListResponse, etcdserverpb::MemberListResponse>,
      etcdv3::LISTMEMBER);
}

std::future<Response> etcd::AsyncClient::remove_member(uint64_t member_id) {
  MemberRemoveRequest request;
  request.set_id(member_id);
  return call<MemberRemoveRequest, etcdserverpb::MemberRemoveResponse>(
      state_, std::move(request), ETCD_RPC(cluster, MemberRemove),
      parse<etcdv3::AsyncMemberRemoveResponse,
            etcdserverpb::MemberRemoveResponse>,
      etcdv3::REMOVEMEMBER);
}

std::future<Response> etcd::AsyncClient::lock(std::string const& key) {
  // routines in lock usually will be fast, less than 10 seconds.
  //
  // (base on our experiences in vineyard and GraphScope).
  static const int DEFAULT_LEASE_TTL_FOR_LOCK = 10;
  return lock(key, DEFAULT_LEASE_TTL_FOR_LOCK);
}

std::future<Response> etcd::AsyncClient::lock(std::string const& key,
                                              int lease_ttl) {
  // grant a lease, keep it alive, then lock with it; each step runs when the
  // previous one completes, on a gRPC thread
  auto promise = std::make_shared<std::promise<Response>>();
  auto future = promise->get_future();
  auto state = state_;
  auto stubs = state->conn->stubs();

  // Revokes the lease of a lock that failed, then reports the failure. etcd
  // may still grant the lock after we gave up on it (e.g. on a timeout):
  // revoking the lease releases it in that case.
  auto give_up = [state, stubs, promise](int64_t lease, Response failure) {
    std::shared_ptr<KeepAlive> unused;
    {
      std::lock_guard<std::mutex> guard(state->lock_mutex);
      auto it = state->keep_alive_for_locks.find(lease);
      if (it != state->keep_alive_for_locks.end()) {
        unused = std::move(it->second);
        state->keep_alive_for_locks.erase(it);
      }
    }
    if (unused) {
      // don't wait for its thread here, on a gRPC thread (its destructor
      // would)
      unused->Abandon();
      detail::release_later(std::move(unused));
    }
    LeaseRevokeRequest request;
    request.set_id(lease);
    start_call<LeaseRevokeRequest, etcdserverpb::LeaseRevokeResponse>(
        state, stubs, std::move(request), ETCD_RPC(lease, LeaseRevoke),
        parse<etcdv3::AsyncLeaseRevokeResponse,
              etcdserverpb::LeaseRevokeResponse>,
        etcdv3::LEASEREVOKE, [promise, failure](Response) {
          promise->set_value(failure);
        });
  };

  auto locked = [state, promise, give_up](int64_t lease, Response response) {
    detail::ResponseAccess::set_lease(response, lease);
    if (!response.is_ok()) {
      give_up(lease, std::move(response));
      return;
    }
    {
      std::lock_guard<std::mutex> guard(state->lock_mutex);
      state->leases_for_locks[response.lock_key()] = lease;
    }
    promise->set_value(std::move(response));
  };

  auto granted = [state, stubs, key, lease_ttl, promise,
                  locked](Response response) {
    if (!response.is_ok()) {
      promise->set_value(std::move(response));
      return;
    }
    const int64_t lease = response.value().lease();
    std::shared_ptr<KeepAlive> keepalive(
        new KeepAlive(state->conn, state->timeout(), lease_ttl, lease));
    {
      std::lock_guard<std::mutex> guard(state->lock_mutex);
      state->keep_alive_for_locks[lease] = keepalive;
    }
    LockRequest request;
    request.set_name(key);
    request.set_lease(lease);
    start_call<LockRequest, v3lockpb::LockResponse>(
        state, stubs, std::move(request), ETCD_RPC(lock, Lock),
        parse<etcdv3::AsyncLockResponse, v3lockpb::LockResponse>,
        etcdv3::LOCK_ACTION,
        [locked, lease](Response response) { locked(lease, response); });
  };

  LeaseGrantRequest request;
  request.set_ttl(lease_ttl);
  start_call<LeaseGrantRequest, etcdserverpb::LeaseGrantResponse>(
      state, stubs, std::move(request), ETCD_RPC(lease, LeaseGrant),
      parse<etcdv3::AsyncLeaseGrantResponse, etcdserverpb::LeaseGrantResponse>,
      etcdv3::LEASEGRANT, granted);
  return future;
}

std::future<Response> etcd::AsyncClient::lock_with_lease(
    std::string const& key, int64_t lease_id) {
  LockRequest request;
  request.set_name(key);
  request.set_lease(lease_id);
  return call<LockRequest, v3lockpb::LockResponse>(
      state_, std::move(request), ETCD_RPC(lock, Lock),
      parse<etcdv3::AsyncLockResponse, v3lockpb::LockResponse>,
      etcdv3::LOCK_ACTION);
}

std::future<Response> etcd::AsyncClient::unlock(std::string const& lock_key) {
  // For a lock taken by lock(): stop keeping its lease alive (here, on the
  // caller's thread, without holding the mutex), and revoke the lease after
  // the unlock (which also releases the lock if the unlock failed).
  int64_t lease = 0;
  std::shared_ptr<KeepAlive> keepalive;
  {
    std::lock_guard<std::mutex> guard(state_->lock_mutex);
    auto p_lease = state_->leases_for_locks.find(lock_key);
    if (p_lease != state_->leases_for_locks.end()) {
      lease = p_lease->second;
      state_->leases_for_locks.erase(p_lease);
      auto p_keepalive = state_->keep_alive_for_locks.find(lease);
      if (p_keepalive != state_->keep_alive_for_locks.end()) {
        keepalive = std::move(p_keepalive->second);
        state_->keep_alive_for_locks.erase(p_keepalive);
      }
    }
  }
  if (keepalive) {
    keepalive->Cancel();
  }

  auto promise = std::make_shared<std::promise<Response>>();
  auto future = promise->get_future();
  auto state = state_;
  auto stubs = state->conn->stubs();
  UnlockRequest request;
  request.set_key(lock_key);
  start_call<UnlockRequest, v3lockpb::UnlockResponse>(
      state, stubs, std::move(request), ETCD_RPC(lock, Unlock),
      parse<etcdv3::AsyncUnlockResponse, v3lockpb::UnlockResponse>,
      etcdv3::UNLOCK_ACTION, [state, stubs, lease, promise](Response unlocked) {
        if (lease == 0) {
          promise->set_value(std::move(unlocked));
          return;
        }
        LeaseRevokeRequest revoke;
        revoke.set_id(lease);
        start_call<LeaseRevokeRequest, etcdserverpb::LeaseRevokeResponse>(
            state, stubs, std::move(revoke), ETCD_RPC(lease, LeaseRevoke),
            parse<etcdv3::AsyncLeaseRevokeResponse,
                  etcdserverpb::LeaseRevokeResponse>,
            etcdv3::LEASEREVOKE, [promise, unlocked](Response) {
              promise->set_value(unlocked);
            });
      });
  return future;
}

std::future<Response> etcd::AsyncClient::txn(etcdv3::Transaction const& txn) {
  return transaction(
      state_, txn,
      [](etcdserverpb::TxnResponse& reply) {
        return parse_txn(reply, etcdv3::ERROR_COMPARE_FAILED,
                         "etcd-cpp-apiv3: compare failed");
      },
      etcdv3::TXN_ACTION);
}

std::future<Response> etcd::AsyncClient::campaign(std::string const& name,
                                                  int64_t lease_id,
                                                  std::string const& value) {
  CampaignRequest request;
  request.set_name(name);
  request.set_lease(lease_id);
  request.set_value(value);
  return call<CampaignRequest, v3electionpb::CampaignResponse>(
      state_, std::move(request), ETCD_RPC(election, Campaign),
      parse<etcdv3::AsyncCampaignResponse, v3electionpb::CampaignResponse>,
      etcdv3::CAMPAIGN_ACTION);
}

std::future<Response> etcd::AsyncClient::proclaim(std::string const& name,
                                                  int64_t lease_id,
                                                  std::string const& key,
                                                  int64_t revision,
                                                  std::string const& value) {
  ProclaimRequest request;
  request.set_allocated_leader(leader_key(name, lease_id, key, revision));
  request.set_value(value);
  return call<ProclaimRequest, v3electionpb::ProclaimResponse>(
      state_, std::move(request), ETCD_RPC(election, Proclaim),
      parse<etcdv3::AsyncProclaimResponse, v3electionpb::ProclaimResponse>,
      etcdv3::PROCLAIM_ACTION);
}

std::future<Response> etcd::AsyncClient::leader(std::string const& name) {
  LeaderRequest request;
  request.set_name(name);
  return call<LeaderRequest, v3electionpb::LeaderResponse>(
      state_, std::move(request), ETCD_RPC(election, Leader),
      parse<etcdv3::AsyncLeaderResponse, v3electionpb::LeaderResponse>,
      etcdv3::LEADER_ACTION);
}

std::future<Response> etcd::AsyncClient::resign(std::string const& name,
                                                int64_t lease_id,
                                                std::string const& key,
                                                int64_t revision) {
  ResignRequest request;
  request.set_allocated_leader(leader_key(name, lease_id, key, revision));
  return call<ResignRequest, v3electionpb::ResignResponse>(
      state_, std::move(request), ETCD_RPC(election, Resign),
      parse<etcdv3::AsyncResignResponse, v3electionpb::ResignResponse>,
      etcdv3::RESIGN_ACTION);
}
