#include "v3/Action.hpp"
#include <grpcpp/support/status.h>
#include "etcd/v3/action_constants.hpp"
#include <cstdlib>

etcdv3::Action::Action(etcdv3::ActionParameters const& params,
                       bool apply_deadline) {
  parameters = params;
  this->InitAction(apply_deadline);
}

etcdv3::Action::Action(etcdv3::ActionParameters&& params,
                       bool apply_deadline) {
  parameters = std::move(params);
  this->InitAction(apply_deadline);
}

etcdv3::Action::~Action() {
  // a no-op for calls that already finished, and frees those that didn't
  ShutdownAndDrain();
}

void etcdv3::Action::ShutdownAndDrain() {
  // A pending Finish() writes the call's final status when it is drained;
  // that status would only say "cancelled" (by us), so keep the real one.
  grpc::Status saved_status = status;
  context.TryCancel();
  cq_.Shutdown();
  void* tag;
  bool ok;
  while (cq_.Next(&tag, &ok)) {
    // discard: the call is cancelled, we only need gRPC to release it
  }
  status = saved_status;
}

void etcdv3::Action::InitAction(bool apply_deadline) {
  if (!parameters.auth_token.empty()) {
    // use `token` as the key, see:
    //
    //  etcd/etcdserver/api/v3rpc/rpctypes/metadatafields.go
    context.AddMetadata("token", parameters.auth_token);
  }
  if (apply_deadline && parameters.has_grpc_timeout()) {
    // a deadline on the call itself, so etcd stops working on it as well
    context.set_deadline(parameters.grpc_deadline());
  }
  start_timepoint = std::chrono::high_resolution_clock::now();
}

bool etcdv3::ActionParameters::has_grpc_timeout() const {
  return this->grpc_timeout != std::chrono::microseconds::zero();
}

std::chrono::system_clock::time_point etcdv3::ActionParameters::grpc_deadline()
    const {
  return std::chrono::system_clock::now() + this->grpc_timeout;
}

void etcdv3::ActionParameters::dump(std::ostream& os) const {
  os << "ActionParameters:" << std::endl;
  os << "  withPrefix:    " << withPrefix << std::endl;
  os << "  revision:      " << revision << std::endl;
  os << "  old_revision:  " << old_revision << std::endl;
  os << "  lease_id:      " << lease_id << std::endl;
  os << "  ttl:           " << ttl << std::endl;
  os << "  limit:         " << limit << std::endl;
  os << "  name:          " << name << std::endl;
  os << "  key:           " << key << std::endl;
  os << "  range_end:     " << range_end << std::endl;
  os << "  keys_only:     " << keys_only << std::endl;
  os << "  count_only:    " << count_only << std::endl;
  os << "  value:         " << value << std::endl;
  os << "  old_value:     " << old_value << std::endl;
  os << "  auth_token:    " << auth_token << std::endl;
  os << "  grpc_timeout:  " << grpc_timeout.count() << "(us)" << std::endl;
}

void etcdv3::Action::waitForResponse() {
  // Unary calls: the deadline (if any) is set on the context, so gRPC itself
  // completes the call with DEADLINE_EXCEEDED when it passes.
  void* got_tag = nullptr;
  bool ok = false;
  if (!cq_.Next(&got_tag, &ok)) {
    status = grpc::Status(grpc::StatusCode::UNAVAILABLE,
                          "gRPC completion queue already shut down");
    return;
  }
  if (!ok || got_tag != (void*) this) {
    status = grpc::Status(grpc::StatusCode::ABORTED,
                          "Failed to execute the action: not ok or invalid tag");
    ShutdownAndDrain();
  }
}

bool etcdv3::Action::waitForTag(void* tag, char const* what, bool* closed) {
  void* got_tag = nullptr;
  bool ok = false;
  if (closed) {
    *closed = false;
  }
  if (parameters.has_grpc_timeout()) {
    switch (cq_.AsyncNext(&got_tag, &ok, parameters.grpc_deadline())) {
    case CompletionQueue::NextStatus::TIMEOUT:
      status = grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED,
                            std::string("gRPC timeout while ") + what);
      return false;
    case CompletionQueue::NextStatus::SHUTDOWN:
      status = grpc::Status(grpc::StatusCode::UNAVAILABLE,
                            std::string("gRPC already shutdown while ") + what);
      return false;
    case CompletionQueue::NextStatus::GOT_EVENT:
      break;
    }
  } else if (!cq_.Next(&got_tag, &ok)) {
    status = grpc::Status(grpc::StatusCode::UNAVAILABLE,
                          std::string("gRPC already shutdown while ") + what);
    return false;
  }
  if (!ok || got_tag != tag) {
    if (closed) {
      *closed = !ok;
    }
    status = grpc::Status(grpc::StatusCode::UNAVAILABLE,
                          std::string("the stream was closed while ") + what);
    return false;
  }
  return true;
}

const std::chrono::high_resolution_clock::time_point
etcdv3::Action::startTimepoint() {
  return this->start_timepoint;
}

std::string etcdv3::detail::string_plus_one(std::string const& value) {
  // Referred from the Go implementation in etcd.
  for (int32_t i = value.size() - 1; i >= 0; --i) {
    if (static_cast<unsigned char>(value[i]) < 0xff) {
      std::string s = value.substr(0, i + 1);
      s[i] = s[i] + 1;
      return s;
    }
  }
  return {etcdv3::NUL};
}

std::string etcdv3::detail::resolve_etcd_endpoints(
    std::string const& default_endpoints) {
  const char* ep = std::getenv("ETCD_ENDPOINTS");
  return ep ? ep : default_endpoints;
}
