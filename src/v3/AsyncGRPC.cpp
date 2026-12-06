#include "v3/AsyncGRPC.hpp"

#include <cstdlib>

#include <grpcpp/support/status.h>

#include "etcd/Response.hpp"
#include "etcd/v3/Transaction.hpp"
#include "etcd/v3/action_constants.hpp"

using etcdserverpb::DeleteRangeRequest;
using etcdserverpb::LeaseCheckpointRequest;
using etcdserverpb::LeaseGrantRequest;
using etcdserverpb::LeaseKeepAliveRequest;
using etcdserverpb::LeaseLeasesRequest;
using etcdserverpb::LeaseRevokeRequest;
using etcdserverpb::LeaseTimeToLiveRequest;
using etcdserverpb::PutRequest;
using etcdserverpb::RangeRequest;
using etcdserverpb::RequestOp;
using etcdserverpb::ResponseOp;
using etcdserverpb::TxnRequest;
using etcdserverpb::WatchCreateRequest;
using v3electionpb::CampaignRequest;
using v3electionpb::CampaignResponse;
using v3electionpb::LeaderKey;
using v3electionpb::LeaderRequest;
using v3electionpb::LeaderResponse;
using v3electionpb::ProclaimRequest;
using v3electionpb::ProclaimResponse;
using v3electionpb::ResignRequest;
using v3electionpb::ResignResponse;
using v3lockpb::LockRequest;
using v3lockpb::UnlockRequest;

void etcdv3::AsyncCampaignResponse::ParseResponse(CampaignResponse& reply) {
  index = reply.header().revision();

  auto const& leader = reply.leader();
  name = leader.name();
  value.kvs.set_key(leader.key());
  value.kvs.set_create_revision(leader.rev());
  value.kvs.set_lease(leader.lease());
}

void etcdv3::AsyncDeleteResponse::ParseResponse(DeleteRangeResponse& resp) {
  index = resp.header().revision();

  if (resp.prev_kvs_size() == 0) {
    error_code = etcdv3::ERROR_KEY_NOT_FOUND;
    error_message = "etcd-cpp-apiv3: key not found";
  } else {
    // get all previous values
    for (int cnt = 0; cnt < resp.prev_kvs_size(); cnt++) {
      etcdv3::KeyValue kv;
      kv.kvs.CopyFrom(resp.prev_kvs(cnt));
      values.push_back(kv);
      prev_values.push_back(kv);
    }

    // flatten values/prev_values 0 to value/prev_value
    if (!values.empty()) {
      value = values[0];
    }
    if (!prev_values.empty()) {
      prev_value = prev_values[0];
    }
  }
}

void etcdv3::AsyncHeadResponse::ParseResponse(RangeResponse& resp) {
  cluster_id = resp.header().cluster_id();
  member_id = resp.header().member_id();
  index = resp.header().revision();
  raft_term = resp.header().raft_term();
}

void etcdv3::AsyncLeaderResponse::ParseResponse(LeaderResponse& reply) {
  index = reply.header().revision();

  value.kvs = reply.kv();
}

void etcdv3::AsyncLeaseGrantResponse::ParseResponse(LeaseGrantResponse& resp) {
  index = resp.header().revision();
  value.kvs.set_lease(resp.id());
  value.set_ttl(resp.ttl());
  error_message = resp.error();
}

void etcdv3::AsyncLeaseKeepAliveResponse::ParseResponse(
    LeaseKeepAliveResponse& resp) {
  index = resp.header().revision();
  value.kvs.set_lease(resp.id());
  value.set_ttl(resp.ttl());
}

namespace {
etcdv3::Member to_member(etcdserverpb::Member const& member) {
  etcdv3::Member m;
  m.set_id(member.id());
  m.set_name(member.name());
  m.set_clientURLs(std::vector<std::string>(member.clienturls().begin(),
                                            member.clienturls().end()));
  m.set_peerURLs(std::vector<std::string>(member.peerurls().begin(),
                                          member.peerurls().end()));
  m.set_learner(member.islearner());
  return m;
}
}  // namespace

void etcdv3::AsyncMemberAddResponse::ParseResponse(MemberAddResponse& resp) {
  index = resp.header().revision();
  // the member that was added
  members.push_back(to_member(resp.member()));
}

void etcdv3::AsyncMemberListResponse::ParseResponse(MemberListResponse& resp) {
  index = resp.header().revision();
  for (auto const& member : resp.members()) {
    members.push_back(to_member(member));
  }
}

void etcdv3::AsyncMemberRemoveResponse::ParseResponse(
    MemberRemoveResponse& resp) {
  index = resp.header().revision();
}

void etcdv3::AsyncLeaseLeasesResponse::ParseResponse(
    LeaseLeasesResponse& resp) {
  index = resp.header().revision();
  for (auto lease : resp.leases()) {
    leases.emplace_back(lease.id());
  }
}

void etcdv3::AsyncLeaseRevokeResponse::ParseResponse(
    LeaseRevokeResponse& resp) {
  index = resp.header().revision();
}

void etcdv3::AsyncLeaseTimeToLiveResponse::ParseResponse(
    LeaseTimeToLiveResponse& resp) {
  index = resp.header().revision();
  value.kvs.set_lease(resp.id());
  value.set_ttl(resp.ttl());
  // FIXME: unsupported: fields "grantedTTL" and "keys"
}

void etcdv3::AsyncLockResponse::ParseResponse(LockResponse& resp) {
  index = resp.header().revision();
  lock_key = resp.key();
}

void etcdv3::AsyncObserveResponse::ParseResponse(LeaderResponse& reply) {
  index = reply.header().revision();

  value.kvs = reply.kv();
}

void etcdv3::AsyncProclaimResponse::ParseResponse(ProclaimResponse& reply) {
  index = reply.header().revision();
}

void etcdv3::AsyncPutResponse::ParseResponse(PutResponse& resp) {
  index = resp.header().revision();

  // get all previous values
  etcdv3::KeyValue kv;
  kv.kvs.CopyFrom(resp.prev_kv());
  prev_values.push_back(kv);
  prev_value = kv;
}

void etcdv3::AsyncRangeResponse::ParseResponse(RangeResponse& resp,
                                               bool prefix) {
  index = resp.header().revision();
  if (resp.kvs_size() == 0 && !prefix) {
    error_code = etcdv3::ERROR_KEY_NOT_FOUND;
    error_message = "etcd-cpp-apiv3: key not found";
    return;
  } else {
    for (int index = 0; index < resp.kvs_size(); index++) {
      etcdv3::KeyValue kv;
      kv.kvs.CopyFrom(resp.kvs(index));
      values.push_back(kv);
    }

    if (!prefix) {
      value = values[0];
      values.clear();
    }
  }
}

void etcdv3::AsyncResignResponse::ParseResponse(ResignResponse& reply) {
  index = reply.header().revision();
}

void etcdv3::AsyncTxnResponse::ParseResponse(TxnResponse& reply) {
  index = reply.header().revision();
  for (int index = 0; index < reply.responses_size(); index++) {
    auto resp = reply.responses(index);
    if (ResponseOp::ResponseCase::kResponseRange == resp.response_case()) {
      AsyncRangeResponse response;
      response.ParseResponse(*(resp.mutable_response_range()), true);

      if (error_code == 0) {
        error_code = response.get_error_code();
      }
      if (!response.get_error_message().empty()) {
        if (!error_message.empty()) {
          error_message += "\n";
        }
        error_message += response.get_error_message();
      }
      for (auto const& value : response.get_values()) {
        values.emplace_back(value);
      }
      for (auto const& prev_value : response.get_prev_values()) {
        prev_values.emplace_back(prev_value);
      }
    } else if (ResponseOp::ResponseCase::kResponsePut == resp.response_case()) {
      AsyncPutResponse response;
      response.ParseResponse(*(resp.mutable_response_put()));
      if (error_code == 0) {
        error_code = response.get_error_code();
      }
      if (!response.get_error_message().empty()) {
        if (!error_message.empty()) {
          error_message += "\n";
        }
        error_message += response.get_error_message();
      }
      for (auto const& value : response.get_values()) {
        values.emplace_back(value);
      }
      for (auto const& prev_value : response.get_prev_values()) {
        prev_values.emplace_back(prev_value);
      }
    } else if (ResponseOp::ResponseCase::kResponseDeleteRange ==
               resp.response_case()) {
      AsyncDeleteResponse response;
      response.ParseResponse(*(resp.mutable_response_delete_range()));

      // Ignore "key not found" error for delete in txn, keep backwards
      // compatibility.
      if (response.get_error_code() != 0 &&
          response.get_error_code() != etcdv3::ERROR_KEY_NOT_FOUND) {
        error_code = response.get_error_code();
      }
      if (!response.get_error_message().empty()) {
        if (response.get_error_code() != 0 &&
            response.get_error_code() != etcdv3::ERROR_KEY_NOT_FOUND) {
          if (!error_message.empty()) {
            error_message += "\n";
          }
          error_message += response.get_error_message();
        }
      }
      for (auto const& value : response.get_values()) {
        values.emplace_back(value);
      }
      for (auto const& prev_value : response.get_prev_values()) {
        prev_values.emplace_back(prev_value);
      }
    } else if (ResponseOp::ResponseCase::kResponseTxn == resp.response_case()) {
      AsyncTxnResponse response;
      response.ParseResponse(*(resp.mutable_response_txn()));

      if (error_code == 0) {
        error_code = response.get_error_code();
      }
      if (!response.get_error_message().empty()) {
        if (!error_message.empty()) {
          error_message += "\n";
        }
        error_message += response.get_error_message();
      }

      // skip
#ifndef NDEBUG
      std::cerr << "[debug] not implemented error: unable to parse nested "
                   "transaction "
                   "response"
                << std::endl;
#endif
    }
  }
  if (!values.empty()) {
    value = values[0];
  }
  if (!prev_values.empty()) {
    prev_value = prev_values[0];
  }
}

void etcdv3::AsyncUnlockResponse::ParseResponse(UnlockResponse& resp) {
  index = resp.header().revision();
}

void etcdv3::AsyncWatchResponse::ParseResponse(WatchResponse& reply) {
  if (reply.canceled() && reply.compact_revision() != 0) {
    error_code = grpc::StatusCode::OUT_OF_RANGE;
    error_message = "required revision has been compacted";
    compact_revision = reply.compact_revision();
    return;
  }
  if (reply.canceled()) {
    error_code = grpc::StatusCode::CANCELLED;
    error_message = reply.cancel_reason().empty()
                        ? "etcd-cpp-apiv3: the watch was cancelled by etcd"
                        : reply.cancel_reason();
    return;
  }
  index = reply.header().revision();
  for (auto const& e : reply.events()) {
    events.emplace_back(e);
  }
  for (int cnt = 0; cnt < reply.events_size(); cnt++) {
    auto event = reply.events(cnt);
    if (mvccpb::Event::EventType::Event_EventType_PUT == event.type()) {
      if (event.kv().version() == 1) {
        action = etcdv3::CREATE_ACTION;
      } else {
        action = etcdv3::SET_ACTION;
      }
      value.kvs = event.kv();
    } else if (mvccpb::Event::EventType::Event_EventType_DELETE_ ==
               event.type()) {
      action = etcdv3::DELETE_ACTION;
      value.kvs = event.kv();
    }
    if (event.has_prev_kv()) {
      prev_value.kvs = event.prev_kv();
    }
    // just store the first occurence of the key in values.
    // this is done so tas client will not need to change their behaviour.
    // break immediately
    break;
  }
}

etcdv3::AsyncCampaignAction::AsyncCampaignAction(
    etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  CampaignRequest campaign_request;
  campaign_request.set_name(parameters.name);
  campaign_request.set_lease(parameters.lease_id);
  campaign_request.set_value(parameters.value);

  response_reader =
      parameters.election_stub->AsyncCampaign(&context, campaign_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncCampaignResponse etcdv3::AsyncCampaignAction::ParseResponse() {
  AsyncCampaignResponse campaign_resp;
  campaign_resp.set_action(etcdv3::CAMPAIGN_ACTION);

  if (!status.ok()) {
    campaign_resp.set_error_code(status.error_code());
    campaign_resp.set_error_message(status.error_message());
  } else {
    campaign_resp.ParseResponse(reply);
  }
  return campaign_resp;
}

etcdv3::AsyncCompareAndDeleteAction::AsyncCompareAndDeleteAction(
    etcdv3::ActionParameters&& params, etcdv3::AtomicityType type)
    : etcdv3::Action(std::move(params)) {
  etcdv3::Transaction txn;
  if (type == etcdv3::AtomicityType::PREV_VALUE) {
    txn.setup_compare_and_delete(parameters.key, parameters.old_value,
                                 parameters.key);
  } else if (type == etcdv3::AtomicityType::PREV_INDEX) {
    txn.setup_compare_and_delete(parameters.key, parameters.old_revision,
                                 parameters.key);
  }

  response_reader =
      parameters.kv_stub->AsyncTxn(&context, *txn.txn_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncTxnResponse etcdv3::AsyncCompareAndDeleteAction::ParseResponse() {
  AsyncTxnResponse txn_resp;
  txn_resp.set_action(etcdv3::COMPAREDELETE_ACTION);

  if (!status.ok()) {
    txn_resp.set_error_code(status.error_code());
    txn_resp.set_error_message(status.error_message());
  } else {
    txn_resp.ParseResponse(reply);

    if (!reply.succeeded()) {
      txn_resp.set_error_code(ERROR_COMPARE_FAILED);
      txn_resp.set_error_message("etcd-cpp-apiv3: compare failed");
    }
  }
  return txn_resp;
}

etcdv3::AsyncCompareAndSwapAction::AsyncCompareAndSwapAction(
    etcdv3::ActionParameters&& params, etcdv3::AtomicityType type)
    : etcdv3::Action(std::move(params)) {
  etcdv3::Transaction txn;
  if (type == etcdv3::AtomicityType::PREV_VALUE) {
    txn.setup_compare_and_swap(parameters.key, parameters.old_value,
                               parameters.value, parameters.lease_id);
  } else if (type == etcdv3::AtomicityType::PREV_INDEX) {
    txn.setup_compare_and_swap(parameters.key, parameters.old_revision,
                               parameters.value, parameters.lease_id);
  }
  // backwards compatibility
  txn.add_success_range(parameters.key);

  response_reader =
      parameters.kv_stub->AsyncTxn(&context, *txn.txn_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncTxnResponse etcdv3::AsyncCompareAndSwapAction::ParseResponse() {
  AsyncTxnResponse txn_resp;
  txn_resp.set_action(etcdv3::COMPARESWAP_ACTION);

  if (!status.ok()) {
    txn_resp.set_error_code(status.error_code());
    txn_resp.set_error_message(status.error_message());
  } else {
    txn_resp.ParseResponse(reply);

    // if there is an error code returned by parseResponse, we must
    // not overwrite it.
    if (!reply.succeeded() && !txn_resp.get_error_code()) {
      txn_resp.set_error_code(ERROR_COMPARE_FAILED);
      txn_resp.set_error_message("etcd-cpp-apiv3: compare failed");
    }
  }
  return txn_resp;
}

etcdv3::AsyncDeleteAction::AsyncDeleteAction(ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  DeleteRangeRequest del_request;
  detail::make_request_with_ranges(del_request, parameters.key,
                                   parameters.range_end, parameters.withPrefix);
  del_request.set_prev_kv(true /* fetch prev values */);

  response_reader =
      parameters.kv_stub->AsyncDeleteRange(&context, del_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncDeleteResponse etcdv3::AsyncDeleteAction::ParseResponse() {
  AsyncDeleteResponse del_resp;
  del_resp.set_action(etcdv3::DELETE_ACTION);

  if (!status.ok()) {
    del_resp.set_error_code(status.error_code());
    del_resp.set_error_message(status.error_message());
  } else {
    del_resp.ParseResponse(reply);
  }
  return del_resp;
}

etcdv3::AsyncHeadAction::AsyncHeadAction(etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  RangeRequest get_request;
  get_request.set_key(etcdv3::NUL);
  get_request.set_limit(1);
  response_reader = parameters.kv_stub->AsyncRange(&context, get_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncHeadResponse etcdv3::AsyncHeadAction::ParseResponse() {
  AsyncHeadResponse head_resp;
  head_resp.set_action(etcdv3::GET_ACTION);

  if (!status.ok()) {
    head_resp.set_error_code(status.error_code());
    head_resp.set_error_message(status.error_message());
  } else {
    head_resp.ParseResponse(reply);
  }
  return head_resp;
}

etcdv3::AsyncLeaderAction::AsyncLeaderAction(etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  LeaderRequest leader_request;
  leader_request.set_name(parameters.name);

  response_reader =
      parameters.election_stub->AsyncLeader(&context, leader_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncLeaderResponse etcdv3::AsyncLeaderAction::ParseResponse() {
  AsyncLeaderResponse leader_resp;
  leader_resp.set_action(etcdv3::LEADER_ACTION);

  if (!status.ok()) {
    leader_resp.set_error_code(status.error_code());
    leader_resp.set_error_message(status.error_message());
  } else {
    leader_resp.ParseResponse(reply);
  }
  return leader_resp;
}

etcdv3::AsyncLeaseGrantAction::AsyncLeaseGrantAction(
    etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  LeaseGrantRequest leasegrant_request;
  leasegrant_request.set_ttl(parameters.ttl);
  // If ID is set to 0, etcd will choose an ID.
  leasegrant_request.set_id(parameters.lease_id);

  response_reader = parameters.lease_stub->AsyncLeaseGrant(
      &context, leasegrant_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncLeaseGrantResponse etcdv3::AsyncLeaseGrantAction::ParseResponse() {
  AsyncLeaseGrantResponse lease_resp;
  lease_resp.set_action(etcdv3::LEASEGRANT);

  if (!status.ok()) {
    lease_resp.set_error_code(status.error_code());
    lease_resp.set_error_message(status.error_message());
  } else {
    lease_resp.ParseResponse(reply);
  }
  return lease_resp;
}

etcdv3::AsyncLeaseKeepAliveAction::AsyncLeaseKeepAliveAction(
    etcdv3::ActionParameters&& params)
    // a long-lived stream: grpc_timeout bounds each step, not the whole call
    : etcdv3::Action(std::move(params), false) {
  isCancelled = false;
  // let etcd end the stream when the member loses its leader, rather than
  // accept keep-alives it can't apply
  context.AddMetadata("hasleader", "true");
  stream = parameters.lease_stub->AsyncLeaseKeepAlive(
      &context, &cq_, (void*) etcdv3::KEEPALIVE_CREATE);

  if (!waitForTag((void*) etcdv3::KEEPALIVE_CREATE,
                  "creating the lease keep-alive stream")) {
    // cannot continue for further refresh
    isCancelled.store(true);
    ShutdownAndDrain();
  }
}

etcdv3::AsyncLeaseKeepAliveAction::~AsyncLeaseKeepAliveAction() {
  ShutdownAndDrain();
}

etcdv3::AsyncLeaseKeepAliveResponse
etcdv3::AsyncLeaseKeepAliveAction::ParseResponse() {
  AsyncLeaseKeepAliveResponse lease_resp;
  lease_resp.set_action(etcdv3::LEASEKEEPALIVE);

  if (!status.ok()) {
    lease_resp.set_error_code(status.error_code());
    lease_resp.set_error_message(status.error_message());
  } else {
    lease_resp.ParseResponse(reply);
  }
  return lease_resp;
}

etcd::Response etcdv3::AsyncLeaseKeepAliveAction::Refresh() {
  std::lock_guard<std::recursive_mutex> scope_lock(this->protect_is_cancelled);

  auto start_timepoint = std::chrono::high_resolution_clock::now();
  if (isCancelled.load()) {
    if (status.ok()) {
      status = grpc::Status(grpc::StatusCode::CANCELLED,
                            "the lease keep-alive stream is closed");
    }
    return etcd::Response(ParseResponse(),
                          etcd::detail::duration_till_now(start_timepoint));
  }

  LeaseKeepAliveRequest leasekeepalive_request;
  leasekeepalive_request.set_id(parameters.lease_id);

  stream->Write(leasekeepalive_request, (void*) etcdv3::KEEPALIVE_WRITE);
  if (waitForTag((void*) etcdv3::KEEPALIVE_WRITE,
                 "writing a lease keep-alive request")) {
    stream->Read(&reply, (void*) etcdv3::KEEPALIVE_READ);
    if (waitForTag((void*) etcdv3::KEEPALIVE_READ,
                   "reading a lease keep-alive response")) {
      return etcd::Response(ParseResponse(),
                            etcd::detail::duration_till_now(start_timepoint));
    }
  }
  // the stream is unusable now (and a read or write may still be pending):
  // close it, keeping the error in `status`
  this->CancelKeepAlive();
  return etcd::Response(ParseResponse(),
                        etcd::detail::duration_till_now(start_timepoint));
}

void etcdv3::AsyncLeaseKeepAliveAction::CancelKeepAlive() {
  std::lock_guard<std::recursive_mutex> scope_lock(this->protect_is_cancelled);
  if (!isCancelled.exchange(true)) {
    // Cancelling the stream ends it on the etcd side too; the lease itself is
    // not affected. Draining frees the call, even with operations pending.
    ShutdownAndDrain();
  }
}

bool etcdv3::AsyncLeaseKeepAliveAction::Cancelled() const {
  return isCancelled.load();
}

etcdv3::ActionParameters&
etcdv3::AsyncLeaseKeepAliveAction::mutable_parameters() {
  return this->parameters;
}

etcdv3::AsyncAddMemberAction::AsyncAddMemberAction(
    etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  MemberAddRequest add_member_request;

  for (const auto& url : parameters.peer_urls) {
    add_member_request.add_peerurls(url);
  }
  add_member_request.set_islearner(parameters.is_learner);
  response_reader = parameters.cluster_stub->AsyncMemberAdd(
      &context, add_member_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncMemberAddResponse etcdv3::AsyncAddMemberAction::ParseResponse() {
  AsyncMemberAddResponse add_member_resp;
  add_member_resp.set_action(etcdv3::ADDMEMBER);

  if (!status.ok()) {
    add_member_resp.set_error_code(status.error_code());
    add_member_resp.set_error_message(status.error_message());
  } else {
    add_member_resp.ParseResponse(reply);
  }
  return add_member_resp;
}

etcdv3::AsyncListMemberAction::AsyncListMemberAction(
    etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  MemberListRequest member_list_request;

  response_reader = parameters.cluster_stub->AsyncMemberList(
      &context, member_list_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncMemberListResponse etcdv3::AsyncListMemberAction::ParseResponse() {
  AsyncMemberListResponse list_member_resp;
  list_member_resp.set_action(etcdv3::LISTMEMBER);

  if (!status.ok()) {
    list_member_resp.set_error_code(status.error_code());
    list_member_resp.set_error_message(status.error_message());
  } else {
    list_member_resp.ParseResponse(reply);
  }
  return list_member_resp;
}

etcdv3::AsyncRemoveMemberAction::AsyncRemoveMemberAction(
    etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  MemberRemoveRequest remove_member_request;

  remove_member_request.set_id(parameters.member_id);
  response_reader = parameters.cluster_stub->AsyncMemberRemove(
      &context, remove_member_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncMemberRemoveResponse
etcdv3::AsyncRemoveMemberAction::ParseResponse() {
  AsyncMemberRemoveResponse remove_member_resp;
  remove_member_resp.set_action(etcdv3::REMOVEMEMBER);

  if (!status.ok()) {
    remove_member_resp.set_error_code(status.error_code());
    remove_member_resp.set_error_message(status.error_message());
  } else {
    remove_member_resp.ParseResponse(reply);
  }
  return remove_member_resp;
}

etcdv3::AsyncLeaseLeasesAction::AsyncLeaseLeasesAction(
    etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  LeaseLeasesRequest leaseleases_request;

  response_reader = parameters.lease_stub->AsyncLeaseLeases(
      &context, leaseleases_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncLeaseLeasesResponse
etcdv3::AsyncLeaseLeasesAction::ParseResponse() {
  AsyncLeaseLeasesResponse lease_resp;
  lease_resp.set_action(etcdv3::LEASELEASES);

  if (!status.ok()) {
    lease_resp.set_error_code(status.error_code());
    lease_resp.set_error_message(status.error_message());
  } else {
    lease_resp.ParseResponse(reply);
  }
  return lease_resp;
}

etcdv3::AsyncLeaseRevokeAction::AsyncLeaseRevokeAction(
    etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  LeaseRevokeRequest leaserevoke_request;
  leaserevoke_request.set_id(parameters.lease_id);

  response_reader = parameters.lease_stub->AsyncLeaseRevoke(
      &context, leaserevoke_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncLeaseRevokeResponse
etcdv3::AsyncLeaseRevokeAction::ParseResponse() {
  AsyncLeaseRevokeResponse lease_resp;
  lease_resp.set_action(etcdv3::LEASEREVOKE);

  if (!status.ok()) {
    lease_resp.set_error_code(status.error_code());
    lease_resp.set_error_message(status.error_message());
  } else {
    lease_resp.ParseResponse(reply);
  }
  return lease_resp;
}

etcdv3::AsyncLeaseTimeToLiveAction::AsyncLeaseTimeToLiveAction(
    etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  LeaseTimeToLiveRequest leasetimetolive_request;
  leasetimetolive_request.set_id(parameters.lease_id);
  // FIXME: unsupported parameters: "keys"
  // leasetimetolive_request.set_keys(parameters.keys);

  response_reader = parameters.lease_stub->AsyncLeaseTimeToLive(
      &context, leasetimetolive_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncLeaseTimeToLiveResponse
etcdv3::AsyncLeaseTimeToLiveAction::ParseResponse() {
  AsyncLeaseTimeToLiveResponse lease_resp;
  lease_resp.set_action(etcdv3::LEASETIMETOLIVE);

  if (!status.ok()) {
    lease_resp.set_error_code(status.error_code());
    lease_resp.set_error_message(status.error_message());
  } else {
    lease_resp.ParseResponse(reply);
  }
  return lease_resp;
}

etcdv3::AsyncLockAction::AsyncLockAction(ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  LockRequest lock_request;
  lock_request.set_name(parameters.key);
  lock_request.set_lease(parameters.lease_id);

  response_reader =
      parameters.lock_stub->AsyncLock(&context, lock_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncLockResponse etcdv3::AsyncLockAction::ParseResponse() {
  AsyncLockResponse lock_resp;
  lock_resp.set_action(etcdv3::LOCK_ACTION);

  if (!status.ok()) {
    lock_resp.set_error_code(status.error_code());
    lock_resp.set_error_message(status.error_message());
  } else {
    lock_resp.ParseResponse(reply);
  }

  return lock_resp;
}

etcdv3::AsyncObserveAction::AsyncObserveAction(
    etcdv3::ActionParameters&& params)
    // a long-lived stream: grpc_timeout only bounds creating it
    : etcdv3::Action(std::move(params), false) {
  isCancelled.store(false);
  LeaderRequest leader_request;
  leader_request.set_name(parameters.name);

  response_reader = parameters.election_stub->AsyncObserve(
      &context, leader_request, &cq_, (void*) etcdv3::ELECTION_OBSERVE_CREATE);

  // n.b.: leave the issue of `Read` to the `waitForResponse`
  if (!waitForTag((void*) etcdv3::ELECTION_OBSERVE_CREATE,
                  "creating the election observe stream")) {
    status = grpc::Status(grpc::StatusCode::CANCELLED,
                          "failed to create a observe connection: " +
                              status.error_message());
    // cannot continue for further observing
    isCancelled.store(true);
    ShutdownAndDrain();
  }
}

etcdv3::AsyncObserveAction::~AsyncObserveAction() { ShutdownAndDrain(); }

void etcdv3::AsyncObserveAction::waitForResponse() {
  void* got_tag;
  bool ok = false;

  if (isCancelled.load()) {
    status = grpc::Status::CANCELLED;
  }
  if (!status.ok()) {
    return;
  }

  response_reader->Read(&reply, (void*) this);
  if (cq_.Next(&got_tag, &ok) && ok && got_tag == (void*) this) {
    auto response = ParseResponse();
    if (response.get_error_code() != 0) {
      this->CancelObserve();
    }
  } else {
    this->CancelObserve();
    status = grpc::Status::CANCELLED;
  }
}

void etcdv3::AsyncObserveAction::CancelObserve() {
  std::lock_guard<std::mutex> scope_lock(this->protect_is_cancelled);
  if (!isCancelled.exchange(true)) {
    // cancel first, so that the pending operations complete, then drain them
    ShutdownAndDrain();
  }
}

bool etcdv3::AsyncObserveAction::Cancelled() const {
  return isCancelled.load();
}

etcdv3::AsyncObserveResponse etcdv3::AsyncObserveAction::ParseResponse() {
  AsyncObserveResponse leader_resp;
  leader_resp.set_action(etcdv3::OBSERVE_ACTION);

  if (!status.ok()) {
    leader_resp.set_error_code(status.error_code());
    leader_resp.set_error_message(status.error_message());
  } else {
    leader_resp.ParseResponse(reply);
  }
  return leader_resp;
}

etcdv3::AsyncProclaimAction::AsyncProclaimAction(
    etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  auto leader = new LeaderKey();
  leader->set_name(parameters.name);
  leader->set_key(parameters.key);
  leader->set_rev(parameters.revision);
  leader->set_lease(parameters.lease_id);

  ProclaimRequest proclaim_request;
  proclaim_request.set_allocated_leader(leader);
  proclaim_request.set_value(parameters.value);

  response_reader =
      parameters.election_stub->AsyncProclaim(&context, proclaim_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncProclaimResponse etcdv3::AsyncProclaimAction::ParseResponse() {
  AsyncProclaimResponse proclaim_resp;
  proclaim_resp.set_action(etcdv3::PROCLAIM_ACTION);

  if (!status.ok()) {
    proclaim_resp.set_error_code(status.error_code());
    proclaim_resp.set_error_message(status.error_message());
  } else {
    proclaim_resp.ParseResponse(reply);
  }
  return proclaim_resp;
}

etcdv3::AsyncPutAction::AsyncPutAction(ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  PutRequest put_request;
  put_request.set_key(parameters.key);
  put_request.set_value(parameters.value);
  put_request.set_lease(parameters.lease_id);
  put_request.set_prev_kv(true);

  response_reader = parameters.kv_stub->AsyncPut(&context, put_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncPutResponse etcdv3::AsyncPutAction::ParseResponse() {
  AsyncPutResponse put_resp;
  put_resp.set_action(etcdv3::PUT_ACTION);

  if (!status.ok()) {
    put_resp.set_error_code(status.error_code());
    put_resp.set_error_message(status.error_message());
  } else {
    put_resp.ParseResponse(reply);
  }

  return put_resp;
}

etcdv3::AsyncRangeAction::AsyncRangeAction(etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  RangeRequest get_request;
  detail::make_request_with_ranges(get_request, parameters.key,
                                   parameters.range_end, parameters.withPrefix);
  if (parameters.revision > 0) {
    get_request.set_revision(parameters.revision);
  }

  get_request.set_limit(parameters.limit);
  get_request.set_sort_order(
      RangeRequest::SortOrder::RangeRequest_SortOrder_NONE);

  // set keys_only and count_only
  get_request.set_keys_only(parameters.keys_only);
  get_request.set_count_only(parameters.count_only);

  response_reader = parameters.kv_stub->AsyncRange(&context, get_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncRangeResponse etcdv3::AsyncRangeAction::ParseResponse() {
  AsyncRangeResponse range_resp;
  range_resp.set_action(etcdv3::GET_ACTION);

  if (!status.ok()) {
    range_resp.set_error_code(status.error_code());
    range_resp.set_error_message(status.error_message());
  } else {
    range_resp.ParseResponse(
        reply, parameters.withPrefix || !parameters.range_end.empty());
  }
  return range_resp;
}

etcdv3::AsyncResignAction::AsyncResignAction(etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  auto leader = new LeaderKey();
  leader->set_name(parameters.name);
  leader->set_key(parameters.key);
  leader->set_rev(parameters.revision);
  leader->set_lease(parameters.lease_id);

  ResignRequest resign_request;
  resign_request.set_allocated_leader(leader);

  response_reader =
      parameters.election_stub->AsyncResign(&context, resign_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncResignResponse etcdv3::AsyncResignAction::ParseResponse() {
  AsyncResignResponse resign_resp;
  resign_resp.set_action(etcdv3::RESIGN_ACTION);

  if (!status.ok()) {
    resign_resp.set_error_code(status.error_code());
    resign_resp.set_error_message(status.error_message());
  } else {
    resign_resp.ParseResponse(reply);
  }
  return resign_resp;
}

etcdv3::AsyncSetAction::AsyncSetAction(etcdv3::ActionParameters&& params,
                                       bool create)
    : etcdv3::Action(std::move(params)) {
  etcdv3::Transaction txn;
  isCreate = create;
  txn.add_compare_mod(parameters.key, 0 /* not exists */);
  txn.add_success_put(parameters.key, parameters.value, parameters.lease_id);
  // backwards compatibility
  txn.add_success_range(parameters.key);
  if (create) {
    txn.add_failure_range(parameters.key);
  } else {
    txn.add_failure_put(parameters.key, parameters.value, parameters.lease_id);
  }
  response_reader =
      parameters.kv_stub->AsyncTxn(&context, *txn.txn_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncTxnResponse etcdv3::AsyncSetAction::ParseResponse() {
  AsyncTxnResponse txn_resp;
  txn_resp.set_action(isCreate ? etcdv3::CREATE_ACTION : etcdv3::SET_ACTION);

  if (!status.ok()) {
    txn_resp.set_error_code(status.error_code());
    txn_resp.set_error_message(status.error_message());
  } else {
    txn_resp.ParseResponse(reply);

    if (!reply.succeeded() && isCreate) {
      txn_resp.set_error_code(etcdv3::ERROR_KEY_ALREADY_EXISTS);
      txn_resp.set_error_message("etcd-cpp-apiv3: key already exists");
    }
  }
  return txn_resp;
}

etcdv3::AsyncTxnAction::AsyncTxnAction(etcdv3::ActionParameters&& params,
                                       etcdv3::Transaction const& tx)
    : etcdv3::Action(std::move(params)) {
  response_reader =
      parameters.kv_stub->AsyncTxn(&context, *tx.txn_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncTxnResponse etcdv3::AsyncTxnAction::ParseResponse() {
  AsyncTxnResponse txn_resp;
  txn_resp.set_action(etcdv3::TXN_ACTION);

  if (!status.ok()) {
    txn_resp.set_error_code(status.error_code());
    txn_resp.set_error_message(status.error_message());
  } else {
    txn_resp.ParseResponse(reply);

    // if there is an error code returned by parseResponse, we must
    // not overwrite it.
    if (!reply.succeeded() && !txn_resp.get_error_code()) {
      txn_resp.set_error_code(ERROR_COMPARE_FAILED);
      txn_resp.set_error_message("etcd-cpp-apiv3: compare failed");
    }
  }

  return txn_resp;
}

etcdv3::AsyncUnlockAction::AsyncUnlockAction(ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  UnlockRequest unlock_request;
  unlock_request.set_key(parameters.key);

  response_reader =
      parameters.lock_stub->AsyncUnlock(&context, unlock_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncUnlockResponse etcdv3::AsyncUnlockAction::ParseResponse() {
  AsyncUnlockResponse unlock_resp;
  unlock_resp.set_action(etcdv3::UNLOCK_ACTION);

  if (!status.ok()) {
    unlock_resp.set_error_code(status.error_code());
    unlock_resp.set_error_message(status.error_message());
  } else {
    unlock_resp.ParseResponse(reply);
  }

  return unlock_resp;
}

etcdv3::AsyncUpdateAction::AsyncUpdateAction(etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  etcdv3::Transaction txn;
  txn.add_compare_version(parameters.key, CompareResult::GREATER, 0);  // exists
  txn.add_success_put(parameters.key, parameters.value, parameters.lease_id,
                      true /* for backwards compatibility */);
  // backwards compatibility
  txn.add_success_range(parameters.key);
  txn.add_failure_range(parameters.key);
  response_reader =
      parameters.kv_stub->AsyncTxn(&context, *txn.txn_request, &cq_);
  response_reader->Finish(&reply, &status, (void*) this);
}

etcdv3::AsyncTxnResponse etcdv3::AsyncUpdateAction::ParseResponse() {
  AsyncTxnResponse txn_resp;

  if (!status.ok()) {
    txn_resp.set_error_code(status.error_code());
    txn_resp.set_error_message(status.error_message());
  } else {
    if (reply.succeeded()) {
      txn_resp.ParseResponse(reply);
      txn_resp.set_action(etcdv3::UPDATE_ACTION);
    } else {
      txn_resp.set_error_code(etcdv3::ERROR_KEY_NOT_FOUND);
      txn_resp.set_error_message("etcd-cpp-apiv3: key not found");
    }
  }
  return txn_resp;
}

etcdv3::AsyncWatchAction::AsyncWatchAction(etcdv3::ActionParameters&& params)
    : etcdv3::Action(std::move(params)) {
  isCancelled.store(false);
  next_revision = parameters.revision > 0 ? parameters.revision : 0;
  // let etcd cancel the watch when the member loses its leader, instead of
  // silently delivering no events while it is cut off from the cluster
  context.AddMetadata("hasleader", "true");
  stream = parameters.watch_stub->AsyncWatch(&context, &cq_,
                                             (void*) etcdv3::WATCH_CREATE);
  this->watch_id =
      std::chrono::high_resolution_clock::now().time_since_epoch().count();

  WatchRequest watch_req;
  WatchCreateRequest watch_create_req;
  detail::make_request_with_ranges(watch_create_req, parameters.key,
                                   parameters.range_end, parameters.withPrefix);
  watch_create_req.set_prev_kv(true);
  watch_create_req.set_start_revision(parameters.revision);
  watch_create_req.set_watch_id(this->watch_id);

  watch_req.mutable_create_request()->CopyFrom(watch_create_req);

  // wait "create" success (the stream becomes ready), then send the
  // WatchCreateRequest and start to read the first reply
  bool closed = false;
  bool started = waitForTag((void*) etcdv3::WATCH_CREATE,
                            "creating the watch stream", &closed);
  if (started) {
    stream->Write(watch_req, (void*) etcdv3::WATCH_WRITE);
    started = waitForTag((void*) etcdv3::WATCH_WRITE,
                         "sending the watch request", &closed);
  }
  if (started) {
    stream->Read(&reply, (void*) this);
    return;
  }

  if (closed) {
    // the stream ended: ask gRPC why (e.g. UNAVAILABLE or UNAUTHENTICATED)
    grpc::Status why = status;
    finishStream();
    void* tag = nullptr;
    bool ok = false;
    auto deadline = std::chrono::system_clock::now() + std::chrono::seconds(1);
    while (cq_.AsyncNext(&tag, &ok, deadline) ==
               CompletionQueue::NextStatus::GOT_EVENT &&
           tag != (void*) etcdv3::WATCH_FINISH) {
    }
    if (tag != (void*) etcdv3::WATCH_FINISH || status.ok()) {
      status = why;
    }
  }
  ShutdownAndDrain();
}

etcdv3::AsyncWatchAction::~AsyncWatchAction() { ShutdownAndDrain(); }

void etcdv3::AsyncWatchAction::finishStream() {
  stream->Finish(&status, (void*) etcdv3::WATCH_FINISH);
}

void etcdv3::AsyncWatchAction::track(WatchResponse const& reply) {
  if (reply.created()) {
    established = true;
    if (next_revision <= 0) {
      // watching "from now": everything up to this revision is behind us
      next_revision = reply.header().revision() + 1;
    }
  }
  if (reply.events_size() > 0) {
    next_revision =
        reply.events(reply.events_size() - 1).kv().mod_revision() + 1;
  }
  if (reply.canceled()) {
    compacted = reply.compact_revision() != 0;
    cancel_reason = reply.cancel_reason();
    if (cancel_reason.empty()) {
      cancel_reason = compacted ? "required revision has been compacted"
                                : "the watch was cancelled by etcd";
    }
  }
}

/**
 * Notes: how a watch ends.
 *
 * The stream ends when the read of the next reply fails: because we
 * cancelled the call (CancelWatch(), or after a reply we were waiting for),
 * because etcd cancelled the watch, or because the connection broke. We then
 * call Finish() for the final status, and wait for its WATCH_FINISH tag.
 * Cancelling the call (rather than sending a WatchCancelRequest) also ends the
 * watch on the etcd side, as each watch has a stream of its own.
 */

void etcdv3::AsyncWatchAction::waitForResponse() {
  // failed to create the watcher (already shut down), ParseResponse() reports
  if (!status.ok()) {
    return;
  }

  void* got_tag;
  bool ok = false;
  while (cq_.Next(&got_tag, &ok)) {
    if (got_tag == (void*) etcdv3::WATCH_FINISH) {
      // `status` now says why the stream ended (e.g. the grpc timeout)
      break;
    }
    if (got_tag != (void*) this) {
      continue;
    }
    if (!ok) {
      finishStream();
      continue;
    }
    track(reply);
    // we stop watch under three conditions:
    //
    // 1. etcd cancelled the watch (ParseResponse() reports why)
    // 2. watch for a future revision, return immediately with empty events
    //    set
    // 3. receive any effective events.
    if (reply.canceled() ||
        (reply.created() && reply.header().revision() < parameters.revision) ||
        reply.events_size() > 0) {
      break;
    }
    // start the next round to read reply, read into "&reply"
    stream->Read(&reply, (void*) this);
  }
  // done with the stream: cancel it and free the call
  isCancelled.store(true);
  ShutdownAndDrain();
}

void etcdv3::AsyncWatchAction::waitForResponse(
    std::function<void(etcd::Response)> callback) {
  // failed to create the watcher (already shut down): the owner decides
  // whether to try again or to report the error
  if (!status.ok()) {
    return;
  }

  void* got_tag;
  bool ok = false;
  while (cq_.Next(&got_tag, &ok)) {
    if (got_tag == (void*) etcdv3::WATCH_FINISH) {
      // `status` now says why the stream ended
      break;
    }
    if (got_tag != (void*) this) {
      continue;
    }
    if (!ok) {
      // cancelled by us, or the connection broke
      finishStream();
      continue;
    }
    track(reply);
    if (reply.canceled()) {
      if (reply.compact_revision() != 0) {
        auto resp = ParseResponse();
        callback(etcd::Response(
            resp, etcd::detail::duration_till_now(start_timepoint)));
      }
      // end the stream; CancelReason() and Compacted() tell what happened
      context.TryCancel();
      finishStream();
      continue;
    }

    // for the callback case, we don't invoke callback immediately if watching
    // for a future revision, we wait until there are some effective events.
    if (reply.events_size()) {
      auto resp = ParseResponse();
      callback(etcd::Response(
          resp, etcd::detail::duration_till_now(start_timepoint)));
      start_timepoint = std::chrono::high_resolution_clock::now();
    }
    stream->Read(&reply, (void*) this);
  }
  // Whichever way the loop ended, operations may still be pending on the
  // stream: drain them so the call and its channel are released.
  ShutdownAndDrain();
}

void etcdv3::AsyncWatchAction::CancelWatch() {
  // TryCancel() is thread-safe, and harmless on a call that already ended:
  // the read in waitForResponse() then fails and the loop finishes the stream.
  if (!isCancelled.exchange(true)) {
    context.TryCancel();
  }
}

bool etcdv3::AsyncWatchAction::Cancelled() const { return isCancelled.load(); }

etcdv3::AsyncWatchResponse etcdv3::AsyncWatchAction::ParseResponse() {
  AsyncWatchResponse watch_resp;
  watch_resp.set_action(etcdv3::WATCH_ACTION);
  watch_resp.set_watch_id(reply.watch_id());

  if (!status.ok()) {
    watch_resp.set_error_code(status.error_code());
    watch_resp.set_error_message(status.error_message());
  } else {
    watch_resp.ParseResponse(reply);
  }
  return watch_resp;
}
