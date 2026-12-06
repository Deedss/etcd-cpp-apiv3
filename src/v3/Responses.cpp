#include "v3/Responses.hpp"

#include <iostream>

#include <grpcpp/support/status.h>

#include "etcd/v3/action_constants.hpp"

using etcdserverpb::ResponseOp;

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

