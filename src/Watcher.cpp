#include "etcd/Watcher.hpp"

#include <chrono>
#include <iostream>

#include <grpcpp/grpcpp.h>

#include "Calls.hpp"
#include "Connection.hpp"
#include "ResponseAccess.hpp"
#include "etcd/AsyncClient.hpp"
#include "etcd/SyncClient.hpp"
#include "etcd/v3/action_constants.hpp"
#include "proto/rpc.grpc.pb.h"
#include "v3/Requests.hpp"
#include "v3/Responses.hpp"

namespace {

// how one watch stream ended
struct Attempt {
  bool established = false;  // etcd created the watch
  bool compacted = false;    // etcd cancelled it: the revision was compacted
  std::string cancel_reason;  // why etcd cancelled it, if it did
  grpc::Status status;        // the final status of the stream
  std::exception_ptr thrown;  // the callback threw this
};

// errors that reconnecting won't fix
bool is_permanent(int code) {
  switch (code) {
  case grpc::StatusCode::INVALID_ARGUMENT:
  case grpc::StatusCode::PERMISSION_DENIED:
  case grpc::StatusCode::UNIMPLEMENTED:
  case grpc::StatusCode::FAILED_PRECONDITION:
  case grpc::StatusCode::OUT_OF_RANGE:
    return true;
  default:
    return false;
  }
}

// Whether the watch ended for good; if so `code` and `message` say why.
bool ended_for_good(Attempt const& attempt, int& code, std::string& message) {
  std::string const& reason = attempt.cancel_reason;
  if (!reason.empty()) {
    // etcd cancelled the watch; without a leader we may get one elsewhere
    if (reason.find("no leader") != std::string::npos) {
      return false;
    }
    code = reason.find("permission denied") != std::string::npos
               ? grpc::StatusCode::PERMISSION_DENIED
               : grpc::StatusCode::CANCELLED;
    message = reason;
    return true;
  }
  if (is_permanent(attempt.status.error_code())) {
    code = attempt.status.error_code();
    message = attempt.status.error_message();
    return true;
  }
  return false;
}

}  // namespace

struct etcd::Watcher::State {
  std::shared_ptr<detail::Connection> conn;
  // what to watch, for re-creating the watch after the stream broke
  std::string key, range_end;
  bool recursive = false;
  std::function<void(Response)> callback;

  // Cancel() interrupts the stream and the wait before reconnecting
  detail::StopSignal signal;

  std::promise<bool> promise;
  std::shared_future<bool> finished = promise.get_future().share();

  // Calls the callback; returns false (with the exception) if it threw.
  bool deliver(Response const& response, std::exception_ptr& thrown) {
#ifndef _ETCD_NO_EXCEPTIONS
    try {
      callback(response);
    } catch (...) {
      thrown = std::current_exception();
      return false;
    }
#else
    callback(response);
#endif
    return true;
  }

  // Watches on one stream, from `revision` (0: from now) until the stream
  // ends; `revision` is then where to resume. `ready` is called once etcd has
  // created the watch.
  Attempt watch_once(detail::Stubs const& stubs, std::string const& token,
                     int64_t& revision, std::function<void()> const& ready);

  // the thread: watches, reconnecting as needed, until cancelled or failed
  void run(int64_t revision, std::shared_ptr<std::promise<void>> ready);
};

Attempt etcd::Watcher::State::watch_once(detail::Stubs const& stubs,
                                         std::string const& token,
                                         int64_t& revision,
                                         std::function<void()> const& ready) {
  Attempt attempt;
  grpc::ClientContext context;
  // let etcd cancel the watch when the member loses its leader, instead of
  // silently delivering no events while it is cut off from the cluster
  detail::add_metadata(context, token, true);
  signal.attach(&context);
  auto stream = stubs.watch->Watch(&context);

  etcdserverpb::WatchRequest request;
  auto create = request.mutable_create_request();
  etcdv3::detail::make_request_with_ranges(*create, key, range_end, recursive);
  create->set_prev_kv(true);
  create->set_start_revision(revision);

  auto started_at = std::chrono::high_resolution_clock::now();
  auto parse = [&started_at](etcdserverpb::WatchResponse& reply) {
    etcdv3::AsyncWatchResponse parsed;
    parsed.set_action(etcdv3::WATCH_ACTION);
    parsed.set_watch_id(reply.watch_id());
    parsed.ParseResponse(reply);
    auto response = detail::ResponseAccess::from(
        parsed, detail::duration_till_now(started_at));
    started_at = std::chrono::high_resolution_clock::now();
    return response;
  };

  if (stream->Write(request)) {
    etcdserverpb::WatchResponse reply;
    while (stream->Read(&reply)) {
      if (reply.created()) {
        attempt.established = true;
        if (revision <= 0) {
          // watching "from now": everything up to this revision is behind us
          revision = reply.header().revision() + 1;
        }
        ready();
      }
      if (reply.events_size() > 0) {
        // resume after the last event we have seen
        revision =
            reply.events(reply.events_size() - 1).kv().mod_revision() + 1;
      }
      if (reply.canceled()) {
        attempt.compacted = reply.compact_revision() != 0;
        attempt.cancel_reason = reply.cancel_reason();
        if (attempt.cancel_reason.empty()) {
          attempt.cancel_reason = attempt.compacted
                                      ? "required revision has been compacted"
                                      : "the watch was cancelled by etcd";
        }
        if (attempt.compacted) {
          // the caller must re-sync: tell it from which revision on
          deliver(parse(reply), attempt.thrown);
        }
        context.TryCancel();
        break;
      }
      if (reply.events_size() > 0 &&
          !deliver(parse(reply), attempt.thrown)) {
        context.TryCancel();
        break;
      }
    }
  }
  attempt.status = stream->Finish();
  signal.detach();
  return attempt;
}

void etcd::Watcher::State::run(int64_t revision,
                               std::shared_ptr<std::promise<void>> ready) {
  bool is_ready = false;
  auto set_ready = [&is_ready, &ready]() {
    if (!is_ready) {
      is_ready = true;
      ready->set_value();
    }
  };

  detail::Backoff backoff(std::chrono::milliseconds(100),
                          std::chrono::seconds(5));
  Response failure;  // the error that stopped the watcher, if any
  std::exception_ptr thrown;

  while (!signal.stopped()) {
    auto stubs = conn->stubs();
    std::string token;
    grpc::Status status = signal.token(*conn, *stubs,
                                       std::chrono::microseconds::zero(), token);
    if (signal.stopped()) {
      break;
    }
    if (status.ok()) {
      Attempt attempt = watch_once(*stubs, token, revision, set_ready);
      if (attempt.thrown) {
        thrown = attempt.thrown;
        break;
      }
      if (signal.stopped()) {
        break;
      }
      if (attempt.established) {
        backoff.reset();
      }
      if (attempt.compacted) {
        break;  // the callback has received the error
      }
      int code = 0;
      std::string message;
      if (ended_for_good(attempt, code, message)) {
        failure = detail::ResponseAccess::error(code, message);
        break;
      }
      status = attempt.status;
      if (status.error_code() == grpc::StatusCode::UNAUTHENTICATED) {
        conn->invalidate_token(token);
      }
    } else if (is_permanent(status.error_code())) {
      // e.g. wrong username or password
      failure = detail::auth_error(status);
      break;
    }
    if (status.error_code() == grpc::StatusCode::UNAVAILABLE) {
      conn->report_unavailable();
    }
    // the constructor doesn't need to wait for the next attempt
    set_ready();

#ifndef NDEBUG
    std::cerr << "[warn] watch on '" << key
              << "' was interrupted, reconnecting from revision " << revision
              << std::endl;
#endif
    if (signal.wait_for(backoff.next())) {
      break;
    }
  }

  set_ready();
  if (!thrown && failure.error_code() != 0) {
    deliver(failure, thrown);
  }
  if (thrown) {
    promise.set_exception(thrown);
  } else {
    promise.set_value(signal.stopped());
  }
}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       std::function<void(Response)> callback, bool recursive)
    : Watcher(client, key, -1, callback, recursive) {}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       std::string const& range_end,
                       std::function<void(Response)> callback)
    : Watcher(client, key, range_end, -1, callback) {}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       int64_t fromIndex,
                       std::function<void(Response)> callback, bool recursive) {
  doWatch(client, key, "", fromIndex, recursive, callback);
}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       std::string const& range_end, int64_t fromIndex,
                       std::function<void(Response)> callback) {
  doWatch(client, key, range_end, fromIndex, false, callback);
}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       std::function<void(Response)> callback, bool recursive)
    : Watcher(address, key, -1, callback, recursive) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       std::string const& range_end,
                       std::function<void(Response)> callback)
    : Watcher(address, key, range_end, -1, callback) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       int64_t fromIndex,
                       std::function<void(Response)> callback, bool recursive)
    : Watcher(SyncClient(address), key, fromIndex, callback, recursive) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       std::string const& range_end, int64_t fromIndex,
                       std::function<void(Response)> callback)
    : Watcher(SyncClient(address), key, range_end, fromIndex, callback) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       std::function<void(Response)> callback, bool recursive,
                       int const auth_token_ttl)
    : Watcher(address, username, password, key, -1, callback, recursive,
              auth_token_ttl) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       std::string const& range_end,
                       std::function<void(Response)> callback,
                       int const auth_token_ttl)
    : Watcher(address, username, password, key, range_end, -1, callback,
              auth_token_ttl) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       int64_t fromIndex,
                       std::function<void(Response)> callback, bool recursive,
                       int const auth_token_ttl)
    : Watcher(SyncClient(address, username, password, auth_token_ttl), key,
              fromIndex, callback, recursive) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       std::string const& range_end, int64_t fromIndex,
                       std::function<void(Response)> callback,
                       int const auth_token_ttl)
    : Watcher(SyncClient(address, username, password, auth_token_ttl), key,
              range_end, fromIndex, callback) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& ca,
                       std::string const& cert, std::string const& privkey,
                       std::string const& key, int64_t fromIndex,
                       std::function<void(Response)> callback, bool recursive,
                       std::string const& target_name_override)
    : Watcher(SyncClient(address, ca, cert, privkey, target_name_override), key,
              fromIndex, callback, recursive) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& ca,
                       std::string const& cert, std::string const& privkey,
                       std::string const& key, std::string const& range_end,
                       int64_t fromIndex,
                       std::function<void(Response)> callback,
                       std::string const& target_name_override)
    : Watcher(SyncClient(address, ca, cert, privkey, target_name_override), key,
              range_end, fromIndex, callback) {}

etcd::Watcher::~Watcher() { this->Cancel(); }

void etcd::Watcher::doWatch(SyncClient const& client, std::string const& key,
                            std::string const& range_end, int64_t fromIndex,
                            bool recursive,
                            std::function<void(Response)> callback) {
  AsyncClient async = client.async();
  state_ = std::make_shared<State>();
  worker_.reset(new detail::Worker());
  state_->conn = async.connection();
  state_->key = key;
  state_->range_end = range_end;
  state_->recursive = recursive;
  state_->callback = callback;

  auto ready = std::make_shared<std::promise<void>>();
  auto created = ready->get_future();
  auto state = state_;
  const int64_t revision = fromIndex > 0 ? fromIndex : 0;
  // the thread co-owns the state: it may outlive the Watcher, e.g. when the
  // callback destroys it
  worker_->start([state, revision, ready]() { state->run(revision, ready); });

  // Wait until etcd has created the watch, so that changes made after the
  // constructor returns are seen. If etcd can't be reached, the thread keeps
  // trying in the background.
  const auto timeout = async.get_grpc_timeout();
  created.wait_for(timeout > std::chrono::microseconds::zero()
                       ? timeout
                       : std::chrono::microseconds(std::chrono::seconds(5)));
}

bool etcd::Watcher::Wait() {
  if (!worker_->on_thread()) {
    state_->finished.wait();
  }
  return state_->signal.stopped();
}

std::shared_future<bool> etcd::Watcher::Finished() const {
  return state_->finished;
}

bool etcd::Watcher::Cancel() {
  state_->signal.stop();
  // (detaches instead if called from the callback, on the thread itself)
  worker_->finish();
  return true;
}

bool etcd::Watcher::Cancelled() const { return state_->signal.stopped(); }
