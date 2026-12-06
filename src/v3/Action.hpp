#ifndef __V3_ACTION_HPP__
#define __V3_ACTION_HPP__

#include <chrono>
#include <ostream>

#include <grpc++/grpc++.h>
#include "proto/rpc.grpc.pb.h"
#include "proto/v3election.grpc.pb.h"
#include "proto/v3lock.grpc.pb.h"

#include "etcd/v3/action_constants.hpp"

using grpc::ClientContext;
using grpc::CompletionQueue;
using grpc::Status;

using etcdserverpb::Cluster;
using etcdserverpb::KV;
using etcdserverpb::Lease;
using etcdserverpb::Watch;
using v3electionpb::Election;
using v3lockpb::Lock;

namespace etcd {
class Response;
}

namespace etcdv3 {
enum class AtomicityType { PREV_INDEX = 0, PREV_VALUE = 1 };

struct ActionParameters {
  bool withPrefix = false;
  int64_t revision = 0;
  int64_t old_revision = 0;
  int64_t lease_id = 0;  // no lease
  int ttl = 0;
  int64_t limit = 0;     // no limit
  std::string name;  // for campaign (in v3election)
  std::string key;
  std::string range_end;
  bool keys_only = false;
  bool count_only = false;
  std::string value;
  std::string old_value;
  std::string auth_token;

  // for cluster management apis
  std::vector<std::string> peer_urls;
  bool is_learner = false;
  uint64_t member_id = 0;

  std::chrono::microseconds grpc_timeout = std::chrono::microseconds::zero();
  KV::Stub* kv_stub = nullptr;
  Watch::Stub* watch_stub = nullptr;
  Cluster::Stub* cluster_stub = nullptr;
  Lease::Stub* lease_stub = nullptr;
  Lock::Stub* lock_stub = nullptr;
  Election::Stub* election_stub = nullptr;

  // keeps the stubs above (and their channel) alive while the action exists
  std::shared_ptr<const void> stubs_owner;

  bool has_grpc_timeout() const;
  std::chrono::system_clock::time_point grpc_deadline() const;

  void dump(std::ostream& os) const;
};

class Action {
 public:
  /**
   * @param apply_deadline whether the grpc_timeout in the parameters is the
   * deadline of the whole call. Long-lived streams (lease keep-alive, election
   * observe) pass false and only bound each wait with it.
   */
  Action(etcdv3::ActionParameters const& params, bool apply_deadline = true);
  Action(etcdv3::ActionParameters&& params, bool apply_deadline = true);
  virtual ~Action();

  void waitForResponse();
  const std::chrono::high_resolution_clock::time_point startTimepoint();

 protected:
  Status status;
  ClientContext context;
  CompletionQueue cq_;
  etcdv3::ActionParameters parameters;
  std::chrono::high_resolution_clock::time_point start_timepoint;

  // Cancels the call and pulls every outstanding event off the completion
  // queue. gRPC only frees a call (and its reference to the channel) once all
  // of its operations have been returned by Next(), so any path that gives up
  // on a call early must go through here, or the call and channel leak.
  // `status` is left as it was before the call.
  //
  // Classes with streaming calls must call it in their own destructor: a
  // drained operation may still write into members of the derived class.
  void ShutdownAndDrain();

  // Waits for the event `tag` of a streaming call; with a grpc_timeout in the
  // parameters, for at most that long. Returns false and sets `status` if the
  // wait timed out, or the event failed or wasn't `tag`. `closed` (if given)
  // is set when the event failed, i.e. the stream is done; Finish() then
  // gives the reason.
  bool waitForTag(void* tag, char const* what, bool* closed = nullptr);

 private:
  // Init things like auth token, deadline, etc.
  void InitAction(bool apply_deadline);

  friend class etcd::Response;
};

namespace detail {
std::string string_plus_one(std::string const& value);
std::string resolve_etcd_endpoints(std::string const& default_endpoints);

template <typename Req>
void make_request_with_ranges(Req& req, std::string const& key,
                              std::string const& range_end,
                              bool const recursive) {
  if (!recursive) {
    req.set_key(key);
  } else {
    if (key.empty()) {
      req.set_key(etcdv3::NUL);
      req.set_range_end(etcdv3::NUL);
    } else {
      req.set_key(key);
      req.set_range_end(detail::string_plus_one(key));
    }
  }
  if (!range_end.empty()) {
    req.set_range_end(range_end);
  }
}

}  // namespace detail
}  // namespace etcdv3
#endif
