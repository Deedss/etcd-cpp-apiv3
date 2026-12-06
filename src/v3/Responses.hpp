#ifndef __V3_RESPONSES_HPP__
#define __V3_RESPONSES_HPP__

#include "proto/rpc.pb.h"
#include "proto/v3election.pb.h"
#include "proto/v3lock.pb.h"

#include "v3/V3Response.hpp"

// Parsers that turn etcd's replies into a V3Response.

using etcdserverpb::DeleteRangeResponse;
using etcdserverpb::LeaseGrantResponse;
using etcdserverpb::LeaseKeepAliveResponse;
using etcdserverpb::LeaseLeasesResponse;
using etcdserverpb::LeaseRevokeResponse;
using etcdserverpb::LeaseTimeToLiveResponse;
using etcdserverpb::MemberAddResponse;
using etcdserverpb::MemberListResponse;
using etcdserverpb::MemberRemoveResponse;
using etcdserverpb::PutResponse;
using etcdserverpb::RangeResponse;
using etcdserverpb::TxnResponse;
using etcdserverpb::WatchResponse;
using v3electionpb::CampaignResponse;
using v3electionpb::LeaderResponse;
using v3electionpb::ProclaimResponse;
using v3electionpb::ResignResponse;
using v3lockpb::LockResponse;
using v3lockpb::UnlockResponse;

namespace etcdv3 {
class AsyncCampaignResponse : public etcdv3::V3Response {
 public:
  AsyncCampaignResponse(){};
  void ParseResponse(CampaignResponse& resp);
};

class AsyncDeleteResponse : public etcdv3::V3Response {
 public:
  AsyncDeleteResponse(){};
  void ParseResponse(DeleteRangeResponse& resp);
};

class AsyncHeadResponse : public etcdv3::V3Response {
 public:
  AsyncHeadResponse(){};
  void ParseResponse(RangeResponse& resp);
};

class AsyncLeaderResponse : public etcdv3::V3Response {
 public:
  AsyncLeaderResponse(){};
  void ParseResponse(LeaderResponse& resp);
};

class AsyncLeaseGrantResponse : public etcdv3::V3Response {
 public:
  AsyncLeaseGrantResponse(){};
  void ParseResponse(LeaseGrantResponse& resp);
};

class AsyncLeaseKeepAliveResponse : public etcdv3::V3Response {
 public:
  AsyncLeaseKeepAliveResponse(){};
  void ParseResponse(LeaseKeepAliveResponse& resp);
};

class AsyncMemberAddResponse : public etcdv3::V3Response {
 public:
  AsyncMemberAddResponse(){};
  void ParseResponse(MemberAddResponse& resp);
};

class AsyncMemberListResponse : public etcdv3::V3Response {
 public:
  AsyncMemberListResponse(){};
  void ParseResponse(MemberListResponse& resp);
};

class AsyncMemberRemoveResponse : public etcdv3::V3Response {
 public:
  AsyncMemberRemoveResponse(){};
  void ParseResponse(MemberRemoveResponse& resp);
};

class AsyncLeaseLeasesResponse : public etcdv3::V3Response {
 public:
  AsyncLeaseLeasesResponse(){};
  void ParseResponse(LeaseLeasesResponse& resp);
};

class AsyncLeaseRevokeResponse : public etcdv3::V3Response {
 public:
  AsyncLeaseRevokeResponse(){};
  void ParseResponse(LeaseRevokeResponse& resp);
};

class AsyncLeaseTimeToLiveResponse : public etcdv3::V3Response {
 public:
  AsyncLeaseTimeToLiveResponse(){};
  void ParseResponse(LeaseTimeToLiveResponse& resp);
};

class AsyncLockResponse : public etcdv3::V3Response {
 public:
  AsyncLockResponse(){};
  void ParseResponse(LockResponse& resp);
};

class AsyncObserveResponse : public etcdv3::V3Response {
 public:
  AsyncObserveResponse(){};
  void ParseResponse(LeaderResponse& resp);
};

class AsyncProclaimResponse : public etcdv3::V3Response {
 public:
  AsyncProclaimResponse(){};
  void ParseResponse(ProclaimResponse& resp);
};

class AsyncPutResponse : public etcdv3::V3Response {
 public:
  AsyncPutResponse(){};
  void ParseResponse(PutResponse& resp);
};

class AsyncRangeResponse : public etcdv3::V3Response {
 public:
  AsyncRangeResponse(){};
  void ParseResponse(RangeResponse& resp, bool prefix = false);
};

class AsyncResignResponse : public etcdv3::V3Response {
 public:
  AsyncResignResponse(){};
  void ParseResponse(ResignResponse& resp);
};

class AsyncTxnResponse : public etcdv3::V3Response {
 public:
  AsyncTxnResponse(){};
  void ParseResponse(TxnResponse& resp);
};

class AsyncUnlockResponse : public etcdv3::V3Response {
 public:
  AsyncUnlockResponse(){};
  void ParseResponse(UnlockResponse& resp);
};

class AsyncWatchResponse : public etcdv3::V3Response {
 public:
  AsyncWatchResponse(){};
  void ParseResponse(WatchResponse& resp);
};
}  // namespace etcdv3

#endif
