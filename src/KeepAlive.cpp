#include <algorithm>
#include <chrono>
#include <iostream>
#include <ratio>
#include <stdexcept>

#include "etcd/KeepAlive.hpp"
#include "Connection.hpp"
#include "v3/AsyncGRPC.hpp"

#include <grpc++/grpc++.h>
#include "proto/rpc.grpc.pb.h"

struct etcd::KeepAlive::EtcdServerStubs {
  std::shared_ptr<etcd::detail::Connection> conn;
  std::unique_ptr<etcdv3::AsyncLeaseKeepAliveAction> call;
  std::string token;        // the auth token `call` was created with
  std::string grant_error;  // set if granting the lease failed
};

void etcd::KeepAlive::EtcdServerStubsDeleter::operator()(
    etcd::KeepAlive::EtcdServerStubs* stubs) {
  if (stubs) {
    delete stubs;
  }
}

etcd::KeepAlive::KeepAlive(SyncClient const& client, int ttl, int64_t lease_id)
    : ttl(ttl),
      lease_id(lease_id),
      continue_next(true),
      grpc_timeout(client.get_grpc_timeout()) {
  start(client);
}

etcd::KeepAlive::KeepAlive(
    SyncClient const& client,
    std::function<void(std::exception_ptr)> const& handler, int ttl,
    int64_t lease_id)
    : handler_(handler),
      ttl(ttl),
      lease_id(lease_id),
      continue_next(true),
      grpc_timeout(client.get_grpc_timeout()) {
  start(client);
}

void etcd::KeepAlive::start(SyncClient const& client) {
  stubs.reset(new EtcdServerStubs{});
  stubs->conn = client.conn_;
  if (ttl > 0 && lease_id == 0) {
    Response resp = const_cast<SyncClient&>(client).leasegrant(ttl);
    if (resp.is_ok()) {
      this->lease_id = resp.value().lease();
    } else {
      stubs->grant_error = "Failed to grant a lease: error code: " +
                           std::to_string(resp.error_code()) +
                           ", message: " + resp.error_message();
    }
  }

  continue_next.store(true);
  refresh_task_ = std::thread([this]() {
#ifndef _ETCD_NO_EXCEPTIONS
    try {
      // start refresh
      this->refresh();
    } catch (...) {
      // propagate the exception
      eptr_ = std::current_exception();
    }
#else
    const std::string err = this->refresh();
    if (!err.empty()) {
      eptr_ = std::make_exception_ptr(std::runtime_error(err));
    }
#endif
    if (eptr_ && handler_) {
      handler_(eptr_);
    }
  });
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
  {
    // set under the mutex, so that the refresh thread can't miss the wake-up
    std::lock_guard<std::mutex> lock(mutex_for_refresh_);
    if (!continue_next.exchange(false)) {
      return;
    }
  }

  // stop the thread
  cv_for_refresh_.notify_all();
  if (refresh_task_.joinable()) {
    refresh_task_.join();
  }

  // close the keep-alive stream
  std::lock_guard<std::mutex> lock(mutex_for_refresh_);
  if (stubs && stubs->call) {
    stubs->call->CancelKeepAlive();
  }
}

void etcd::KeepAlive::Check() {
  if (eptr_) {
    std::rethrow_exception(eptr_);
  }
  // issue an refresh to make sure it still alive
#ifndef _ETCD_NO_EXCEPTIONS
  try {
    this->refresh_once();
  } catch (...) {
    // run canceller first
    this->Cancel();

    // propagate the exception, as we throw in `Check()`, the `handler` won't be
    // touched
    eptr_ = std::current_exception();
  }
#else
  const std::string err = this->refresh_once();
  if (!err.empty()) {
    // run canceller first
    this->Cancel();

    // propagate the exception, as we throw in `Check()`, the `handler` won't be
    // touched
    eptr_ = std::make_exception_ptr(std::runtime_error(err));
  }
#endif
  if (eptr_ && handler_) {
    handler_(eptr_);
  }

#ifndef _ETCD_NO_EXCEPTIONS
  if (eptr_) {
    // rethrow in `Check()` to keep the consistent semantics
    std::rethrow_exception(eptr_);
  }
#endif
  return;
}

std::chrono::microseconds etcd::KeepAlive::refresh_timeout() const {
  if (grpc_timeout > std::chrono::microseconds::zero()) {
    return grpc_timeout;
  }
  const std::chrono::microseconds third_of_ttl =
      std::chrono::milliseconds(static_cast<int64_t>(std::max(ttl, 1)) * 1000 /
                                3);
  return std::min<std::chrono::microseconds>(
      std::max<std::chrono::microseconds>(third_of_ttl,
                                          std::chrono::seconds(1)),
      std::chrono::seconds(5));
}

std::string etcd::KeepAlive::refresh() {
  using std::chrono::milliseconds;
  using std::chrono::steady_clock;

  if (!stubs->grant_error.empty()) {
#ifndef _ETCD_NO_EXCEPTIONS
    throw std::runtime_error(stubs->grant_error);
#endif
    return stubs->grant_error;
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
    int64_t new_ttl = 0;
    bool expired = false;
    std::string err;
    {
      std::unique_lock<std::mutex> lock(mutex_for_refresh_);
      if (cv_for_refresh_.wait_for(
              lock, wait, [this]() { return !continue_next.load(); })) {
        return std::string{};
      }
      err = this->refresh_attempt(new_ttl, expired);
    }

    const auto now = steady_clock::now();
    if (err.empty()) {
      lease_expiry = now + std::chrono::seconds(new_ttl);
      backoff.reset();
      wait = interval_for(new_ttl);
      continue;
    }
    if (expired || now >= lease_expiry) {
#ifndef _ETCD_NO_EXCEPTIONS
      if (expired) {
        throw std::out_of_range(err);
      }
      throw std::runtime_error(err);
#endif
      return err;
    }
    // the lease is still alive: reconnect and try again before it expires
#ifndef NDEBUG
    std::cerr << "[warn] " << err << ", retrying" << std::endl;
#endif
    wait = std::min(backoff.next(), std::chrono::duration_cast<milliseconds>(
                                        lease_expiry - now));
  }
}

std::string etcd::KeepAlive::refresh_once() {
  std::lock_guard<std::mutex> scope_lock(mutex_for_refresh_);
  if (!continue_next.load()) {
    return std::string{};
  }
  std::string err = stubs->grant_error;
  bool expired = false;
  if (err.empty()) {
    int64_t new_ttl = 0;
    err = this->refresh_attempt(new_ttl, expired);
  }
  if (err.empty()) {
    return err;
  }
#ifndef _ETCD_NO_EXCEPTIONS
  if (expired) {
    throw std::out_of_range(err);
  }
  throw std::runtime_error(err);
#endif
  return err;
}

std::string etcd::KeepAlive::refresh_attempt(int64_t& new_ttl, bool& expired) {
  expired = false;
  EtcdServerStubs& s = *stubs;

  // (re)connect: the first time, and after the stream failed
  if (!s.call || s.call->Cancelled()) {
    s.call.reset();
    std::string token;
    grpc::Status status = s.conn->auth_token(token, refresh_timeout());
    if (!status.ok()) {
      return "Failed to refresh lease: authentication failed: error code: " +
             std::to_string(status.error_code()) +
             ", message: " + status.error_message();
    }
    auto current = s.conn->stubs();
    etcdv3::ActionParameters params;
    params.auth_token = token;
    params.grpc_timeout = refresh_timeout();
    params.lease_id = this->lease_id;
    params.lease_stub = current->lease.get();
    params.stubs_owner = current;
    s.call.reset(new etcdv3::AsyncLeaseKeepAliveAction(std::move(params)));
    s.token = token;
  }

  s.call->mutable_parameters().grpc_timeout = refresh_timeout();
  auto resp = s.call->Refresh();
  if (!resp.is_ok()) {
    if (resp.error_code() == grpc::StatusCode::UNAUTHENTICATED) {
      s.conn->invalidate_token(s.token);
    } else if (resp.is_network_unavailable()) {
      s.conn->report_unavailable();
    }
    // the stream is closed now; the next attempt opens a new one
    s.call.reset();
    return "Failed to refresh lease: error code: " +
           std::to_string(resp.error_code()) +
           ", message: " + resp.error_message();
  }
  if (resp.value().ttl() <= 0) {
    expired = true;
    return "Failed to refresh lease due to expiration: the new TTL is 0.";
  }
  new_ttl = resp.value().ttl();
  return std::string{};
}
