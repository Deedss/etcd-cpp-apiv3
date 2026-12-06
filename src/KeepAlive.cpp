#include "etcd/KeepAlive.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <mutex>
#include <stdexcept>

#include <grpcpp/grpcpp.h>

#include "Calls.hpp"
#include "Connection.hpp"
#include "proto/rpc.grpc.pb.h"

struct etcd::KeepAlive::State {
  std::shared_ptr<detail::Connection> conn;
  std::atomic<int64_t> timeout_us{0};
  int ttl = 0;
  int64_t lease = 0;
  std::function<void(std::exception_ptr)> handler;

  // Cancel() interrupts the refresh in progress and the wait for the next
  detail::StopSignal signal;
  // one refresh at a time: the thread's or Check()'s
  std::mutex refresh_mutex;

  // how the keep-alive ended: the first to finish() decides
  std::mutex finish_mutex;
  bool finished = false;
  std::promise<void> promise;
  std::shared_future<void> future = promise.get_future().share();

  // Records the end of the keep-alive (`error` empty: cancelled). Returns
  // true if this was the first call, so the caller should report it.
  bool finish(std::exception_ptr error) {
    std::lock_guard<std::mutex> lock(finish_mutex);
    if (finished) {
      return false;
    }
    finished = true;
    if (error) {
      promise.set_exception(error);
    } else {
      promise.set_value();
    }
    return true;
  }

  void report(std::exception_ptr error) {
    if (!handler) {
      return;
    }
#ifndef _ETCD_NO_EXCEPTIONS
    try {
      handler(error);
    } catch (...) {
      // there is no one to pass it to on the keep-alive's thread
#ifndef NDEBUG
      std::cerr << "[warn] the KeepAlive handler threw an exception"
                << std::endl;
#endif
    }
#else
    handler(error);
#endif
  }

  std::chrono::microseconds refresh_timeout() const {
    const std::chrono::microseconds timeout(timeout_us.load());
    if (timeout > std::chrono::microseconds::zero()) {
      return timeout;
    }
    const std::chrono::microseconds third_of_ttl = std::chrono::milliseconds(
        static_cast<int64_t>(std::max(ttl, 1)) * 1000 / 3);
    return std::min<std::chrono::microseconds>(
        std::max<std::chrono::microseconds>(third_of_ttl,
                                            std::chrono::seconds(1)),
        std::chrono::seconds(5));
  }

  // One refresh, on a keep-alive stream of its own (bounded by the refresh
  // timeout). Returns an error message on failure; `expired` tells whether
  // the lease is gone.
  std::string refresh(int64_t& new_ttl, bool& expired);

  // the refresh loop of the thread, until stopped or failed
  void run(std::string const& grant_error);
};

namespace {
std::exception_ptr make_error(std::string const& message, bool expired) {
  if (expired) {
    return std::make_exception_ptr(std::out_of_range(message));
  }
  return std::make_exception_ptr(std::runtime_error(message));
}
}  // namespace

std::string etcd::KeepAlive::State::refresh(int64_t& new_ttl, bool& expired) {
  expired = false;
  const auto timeout = refresh_timeout();
  auto stubs = conn->stubs();

  std::string token;
  grpc::Status status = signal.token(*conn, *stubs, timeout, token);
  if (!status.ok()) {
    if (status.error_code() == grpc::StatusCode::UNAVAILABLE) {
      conn->report_unavailable();
    }
    return "Failed to refresh lease: authentication failed: error code: " +
           std::to_string(status.error_code()) +
           ", message: " + status.error_message();
  }

  grpc::ClientContext context;
  detail::add_metadata(context, token, true);
  context.set_deadline(std::chrono::system_clock::now() + timeout);
  signal.attach(&context);
  etcdserverpb::LeaseKeepAliveRequest request;
  request.set_id(lease);
  etcdserverpb::LeaseKeepAliveResponse reply;
  auto stream = stubs->lease->LeaseKeepAlive(&context);
  const bool replied = stream->Write(request) && stream->Read(&reply);
  if (replied) {
    // done with the stream: don't wait for etcd to close it
    context.TryCancel();
  }
  status = stream->Finish();
  signal.detach();

  if (!replied) {
    if (status.ok()) {
      status = grpc::Status(grpc::StatusCode::UNAVAILABLE,
                            "the lease keep-alive stream ended without a reply");
    }
    if (status.error_code() == grpc::StatusCode::UNAUTHENTICATED) {
      conn->invalidate_token(token);
    } else if (status.error_code() == grpc::StatusCode::UNAVAILABLE) {
      conn->report_unavailable();
    }
    return "Failed to refresh lease: error code: " +
           std::to_string(status.error_code()) +
           ", message: " + status.error_message();
  }
  if (reply.ttl() <= 0) {
    expired = true;
    return "Failed to refresh lease due to expiration: the new TTL is 0.";
  }
  new_ttl = reply.ttl();
  return std::string{};
}

void etcd::KeepAlive::State::run(std::string const& grant_error) {
  using std::chrono::milliseconds;
  using std::chrono::steady_clock;

  if (!grant_error.empty()) {
    auto error = make_error(grant_error, false);
    if (finish(error)) {
      report(error);
    }
    return;
  }

  // refresh every TTL/3, as etcd's own clients do: a slow or failed refresh
  // then still leaves time to retry before the lease expires
  auto interval_for = [](int64_t lease_ttl) {
    return std::max(milliseconds(std::max<int64_t>(lease_ttl, 1) * 1000 / 3),
                    milliseconds(500));
  };
  detail::Backoff backoff(milliseconds(100), interval_for(ttl));

  // until a refresh tells otherwise, assume the lease lives a TTL from now
  auto lease_expiry = steady_clock::now() + std::chrono::seconds(ttl);
  // the first refresh goes out right away
  milliseconds wait(0);
  while (true) {
    if (signal.wait_for(wait)) {
      return;
    }
    int64_t new_ttl = 0;
    bool expired = false;
    std::string err;
    {
      std::lock_guard<std::mutex> lock(refresh_mutex);
      if (signal.stopped()) {
        return;
      }
      err = refresh(new_ttl, expired);
    }
    if (signal.stopped()) {
      return;  // the refresh was interrupted by Cancel()
    }

    const auto now = steady_clock::now();
    if (err.empty()) {
      lease_expiry = now + std::chrono::seconds(new_ttl);
      backoff.reset();
      wait = interval_for(new_ttl);
      continue;
    }
    if (expired || now >= lease_expiry) {
      auto error = make_error(err, expired);
      if (finish(error)) {
        report(error);
      }
      return;
    }
    // the lease is still alive: reconnect and try again before it expires
#ifndef NDEBUG
    std::cerr << "[warn] " << err << ", retrying" << std::endl;
#endif
    wait = std::min(backoff.next(), std::chrono::duration_cast<milliseconds>(
                                        lease_expiry - now));
  }
}

etcd::KeepAlive::KeepAlive(SyncClient const& client, int ttl, int64_t lease_id)
    : KeepAlive(client, nullptr, ttl, lease_id) {}

etcd::KeepAlive::KeepAlive(
    SyncClient const& client,
    std::function<void(std::exception_ptr)> const& handler, int ttl,
    int64_t lease_id)
    : state_(std::make_shared<State>()),
      worker_(new detail::Worker()),
      lease_id(lease_id) {
  AsyncClient async = client.async();
  state_->conn = async.connection();
  state_->timeout_us.store(async.get_grpc_timeout().count());
  state_->ttl = ttl;
  state_->handler = handler;

  std::string grant_error;
  if (ttl > 0 && lease_id == 0) {
    Response resp = async.leasegrant(ttl).get();
    if (resp.is_ok()) {
      this->lease_id = resp.value().lease();
    } else {
      grant_error = "Failed to grant a lease: error code: " +
                    std::to_string(resp.error_code()) +
                    ", message: " + resp.error_message();
    }
  }
  state_->lease = this->lease_id;
  start(grant_error);
}

etcd::KeepAlive::KeepAlive(std::shared_ptr<detail::Connection> connection,
                           std::chrono::microseconds timeout, int ttl,
                           int64_t lease_id)
    : state_(std::make_shared<State>()),
      worker_(new detail::Worker()),
      lease_id(lease_id) {
  state_->conn = std::move(connection);
  state_->timeout_us.store(timeout.count());
  state_->ttl = ttl;
  state_->lease = lease_id;
  start(std::string{});
}

void etcd::KeepAlive::start(std::string const& grant_error) {
  // the thread co-owns the state: it may outlive the KeepAlive, e.g. when
  // the handler destroys it
  auto state = state_;
  worker_->start([state, grant_error]() { state->run(grant_error); });
}

etcd::KeepAlive::KeepAlive(std::string const& address, int ttl,
                           int64_t lease_id)
    : KeepAlive(SyncClient(address), ttl, lease_id) {}

etcd::KeepAlive::KeepAlive(std::string const& address,
                           std::string const& username,
                           std::string const& password, int ttl,
                           int64_t lease_id, int const auth_token_ttl)
    : KeepAlive(SyncClient(address, username, password, auth_token_ttl), ttl,
                lease_id) {}

etcd::KeepAlive::KeepAlive(
    std::string const& address, std::string const& ca, std::string const& cert,
    std::string const& privkey,
    std::function<void(std::exception_ptr)> const& handler, int ttl,
    int64_t lease_id, std::string const& target_name_override)
    : KeepAlive(SyncClient(address, ca, cert, privkey, target_name_override),
                handler, ttl, lease_id) {}

etcd::KeepAlive::KeepAlive(
    std::string const& address,
    std::function<void(std::exception_ptr)> const& handler, int ttl,
    int64_t lease_id)
    : KeepAlive(SyncClient(address), handler, ttl, lease_id) {}

etcd::KeepAlive::KeepAlive(
    std::string const& address, std::string const& username,
    std::string const& password,
    std::function<void(std::exception_ptr)> const& handler, int ttl,
    int64_t lease_id, const int auth_token_ttl)
    : KeepAlive(SyncClient(address, username, password, auth_token_ttl),
                handler, ttl, lease_id) {}

etcd::KeepAlive::~KeepAlive() { this->Cancel(); }

void etcd::KeepAlive::Cancel() {
  // wakes the thread, and interrupts its refresh if one is in progress
  state_->signal.stop();
  state_->finish(nullptr);
  // (detaches instead if called from the handler, on the thread itself)
  worker_->finish();
}

void etcd::KeepAlive::Abandon() {
  state_->signal.stop();
  state_->finish(nullptr);
  worker_->finish(true);
}

void etcd::KeepAlive::Check() {
  std::shared_ptr<State> state = state_;
  if (state->future.wait_for(std::chrono::seconds(0)) ==
      std::future_status::ready) {
#ifndef _ETCD_NO_EXCEPTIONS
    state->future.get();  // rethrows the error, if any
#endif
    return;
  }

  // issue a refresh to make sure the lease is still alive
  std::string err;
  bool expired = false;
  {
    std::lock_guard<std::mutex> lock(state->refresh_mutex);
    if (state->signal.stopped()) {
      return;
    }
    int64_t new_ttl = 0;
    err = state->refresh(new_ttl, expired);
  }
  if (err.empty() || state->signal.stopped()) {
    return;
  }

  auto error = make_error(err, expired);
  const bool first = state->finish(error);
  state->signal.stop();
  worker_->finish();
  if (first) {
    state->report(error);
  }
#ifndef _ETCD_NO_EXCEPTIONS
  // the error that stopped the keep-alive (ours, or the thread's if it was
  // first)
  state->future.get();
#endif
}

std::shared_future<void> etcd::KeepAlive::Finished() const {
  return state_->future;
}

void etcd::KeepAlive::set_timeout(std::chrono::microseconds timeout) {
  state_->timeout_us.store(timeout.count());
}

std::chrono::microseconds etcd::KeepAlive::get_grpc_timeout() const {
  return std::chrono::microseconds(state_->timeout_us.load());
}
