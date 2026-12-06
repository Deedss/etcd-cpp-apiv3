#include "etcd/Watcher.hpp"

#include <condition_variable>
#include <iostream>
#include <mutex>

#include "Connection.hpp"
#include "etcd/SyncClient.hpp"
#include "v3/AsyncGRPC.hpp"

struct etcd::Watcher::EtcdServerStubs {
  std::shared_ptr<etcd::detail::Connection> conn;
  // what to watch, for re-creating the watch after the stream broke
  std::string key, range_end;

  std::mutex mutex;
  std::condition_variable cv;
  bool stop = false;                               // Cancel() was called
  std::shared_ptr<etcdv3::AsyncWatchAction> call;  // the current stream
  std::string token;                               // auth token of `call`

  // Creates a watch stream that starts at `revision` (0: from now). Returns
  // the error if there is no valid auth token, `call` is then empty.
  grpc::Status connect(int64_t revision, bool recursive,
                       std::shared_ptr<etcdv3::AsyncWatchAction>& call,
                       std::string& call_token) {
    call.reset();
    grpc::Status status = conn->auth_token(call_token);
    if (!status.ok()) {
      return status;
    }
    auto current = conn->stubs();
    etcdv3::ActionParameters params;
    params.auth_token = call_token;
    // n.b.: watch: no timeout, it runs until cancelled
    params.key = key;
    params.range_end = range_end;
    params.revision = revision;
    params.withPrefix = recursive;
    params.watch_stub = current->watch.get();
    params.stubs_owner = current;
    call = std::make_shared<etcdv3::AsyncWatchAction>(std::move(params));
    return grpc::Status::OK;
  }
};

void etcd::Watcher::EtcdServerStubsDeleter::operator()(
    etcd::Watcher::EtcdServerStubs* stubs) {
  delete stubs;
}

namespace {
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

// Whether the watch on `call` ended for good; if so `code` and `message`
// describe why.
bool ended_for_good(etcdv3::AsyncWatchAction const& call, int& code,
                    std::string& message) {
  std::string const& reason = call.CancelReason();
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
  if (is_permanent(call.FinalStatus().error_code())) {
    code = call.FinalStatus().error_code();
    message = call.FinalStatus().error_message();
    return true;
  }
  return false;
}
}  // namespace

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback, bool recursive)
    : Watcher(client, key, -1, callback, wait_callback, recursive) {}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       std::string const& range_end,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback)
    : Watcher(client, key, range_end, -1, callback, wait_callback) {}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       int64_t fromIndex,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback, bool recursive)
    : wait_callback(wait_callback), fromIndex(fromIndex), recursive(recursive) {
  stubs.reset(new EtcdServerStubs{});
  stubs->conn = client.conn_;
  doWatch(key, "", callback);
}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       std::string const& range_end, int64_t fromIndex,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback)
    : wait_callback(wait_callback), fromIndex(fromIndex), recursive(false) {
  stubs.reset(new EtcdServerStubs{});
  stubs->conn = client.conn_;
  doWatch(key, range_end, callback);
}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback, bool recursive)
    : Watcher(address, key, -1, callback, wait_callback, recursive) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       std::string const& range_end,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback)
    : Watcher(address, key, range_end, -1, callback, wait_callback) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       int64_t fromIndex,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback, bool recursive)
    : Watcher(SyncClient(address), key, fromIndex, callback, wait_callback,
              recursive) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       std::string const& range_end, int64_t fromIndex,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback)
    : Watcher(SyncClient(address), key, range_end, fromIndex, callback,
              wait_callback) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback, bool recursive,
                       int const auth_token_ttl)
    : Watcher(address, username, password, key, -1, callback, wait_callback,
              recursive, auth_token_ttl) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       std::string const& range_end,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback,
                       int const auth_token_ttl)
    : Watcher(address, username, password, key, range_end, -1, callback,
              wait_callback, auth_token_ttl) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       int64_t fromIndex,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback, bool recursive,
                       int const auth_token_ttl)
    : Watcher(SyncClient(address, username, password, auth_token_ttl), key,
              fromIndex, callback, wait_callback, recursive) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       std::string const& range_end, int64_t fromIndex,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback,
                       int const auth_token_ttl)
    : Watcher(SyncClient(address, username, password, auth_token_ttl), key,
              range_end, fromIndex, callback, wait_callback) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& ca,
                       std::string const& cert, std::string const& privkey,
                       std::string const& key, int64_t fromIndex,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback, bool recursive,
                       std::string const& target_name_override)
    : Watcher(SyncClient(address, ca, cert, privkey, target_name_override), key,
              fromIndex, callback, wait_callback, recursive) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& ca,
                       std::string const& cert, std::string const& privkey,
                       std::string const& key, std::string const& range_end,
                       int64_t fromIndex,
                       std::function<void(Response)> callback,
                       std::function<void(bool)> wait_callback,
                       std::string const& target_name_override)
    : Watcher(SyncClient(address, ca, cert, privkey, target_name_override), key,
              range_end, fromIndex, callback, wait_callback) {}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       std::function<void(Response)> callback, bool recursive)
    : Watcher(client, key, callback, nullptr, recursive) {}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       std::string const& range_end,
                       std::function<void(Response)> callback)
    : Watcher(client, key, range_end, callback, nullptr) {}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       int64_t fromIndex,
                       std::function<void(Response)> callback, bool recursive)
    : Watcher(client, key, fromIndex, callback, nullptr, recursive) {}

etcd::Watcher::Watcher(SyncClient const& client, std::string const& key,
                       std::string const& range_end, int64_t fromIndex,
                       std::function<void(Response)> callback)
    : Watcher(client, key, range_end, fromIndex, callback, nullptr) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       std::function<void(Response)> callback, bool recursive)
    : Watcher(address, key, callback, nullptr, recursive) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       std::string const& range_end,
                       std::function<void(Response)> callback)
    : Watcher(address, key, range_end, callback, nullptr) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       int64_t fromIndex,
                       std::function<void(Response)> callback, bool recursive)
    : Watcher(address, key, fromIndex, callback, nullptr, recursive) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& key,
                       std::string const& range_end, int64_t fromIndex,
                       std::function<void(Response)> callback)
    : Watcher(address, key, range_end, fromIndex, callback, nullptr) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       std::function<void(Response)> callback, bool recursive,
                       int const auth_token_ttl)
    : Watcher(address, username, password, key, callback, nullptr, recursive,
              auth_token_ttl) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       std::string const& range_end,
                       std::function<void(Response)> callback,
                       int const auth_token_ttl)
    : Watcher(address, username, password, key, range_end, callback, nullptr,
              auth_token_ttl) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       int64_t fromIndex,
                       std::function<void(Response)> callback, bool recursive,
                       int const auth_token_ttl)
    : Watcher(address, username, password, key, fromIndex, callback, nullptr,
              recursive, auth_token_ttl) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& username,
                       std::string const& password, std::string const& key,
                       std::string const& range_end, int64_t fromIndex,
                       std::function<void(Response)> callback,
                       int const auth_token_ttl)
    : Watcher(address, username, password, key, range_end, fromIndex, callback,
              nullptr, auth_token_ttl) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& ca,
                       std::string const& cert, std::string const& privkey,
                       std::string const& key, int64_t fromIndex,
                       std::function<void(Response)> callback, bool recursive,
                       std::string const& target_name_override)
    : Watcher(address, ca, cert, privkey, key, fromIndex, callback, nullptr,
              recursive, target_name_override) {}

etcd::Watcher::Watcher(std::string const& address, std::string const& ca,
                       std::string const& cert, std::string const& privkey,
                       std::string const& key, std::string const& range_end,
                       int64_t fromIndex,
                       std::function<void(Response)> callback,
                       std::string const& target_name_override)
    : Watcher(address, ca, cert, privkey, key, range_end, fromIndex, callback,
              nullptr, target_name_override) {}

etcd::Watcher::~Watcher() { this->Cancel(); }

bool etcd::Watcher::Wait() {
  if (!cancelled.exchange(true)) {
    if (task_.joinable()) {
      task_.join();
    }
  }
  std::lock_guard<std::mutex> lock(stubs->mutex);
  return stubs->stop;
}

bool etcd::Watcher::Wait(std::function<void(bool)> callback) {
  if (wait_callback == nullptr) {
    wait_callback = callback;
    return true;
  } else {
#ifndef NDEBUG
    std::cerr
        << "[warn] failed to set a asynchronous wait callback since it has "
           "already been set"
        << std::endl;
#endif
    return false;
  }
}

bool etcd::Watcher::Cancel() {
  {
    std::lock_guard<std::mutex> lock(stubs->mutex);
    stubs->stop = true;
    if (stubs->call) {
      stubs->call->CancelWatch();
    }
  }
  // wake the thread if it's waiting to reconnect
  stubs->cv.notify_all();
  return this->Wait();
}

bool etcd::Watcher::Cancelled() const {
  std::lock_guard<std::mutex> lock(stubs->mutex);
  return cancelled.load() || stubs->stop;
}

void etcd::Watcher::doWatch(std::string const& key,
                            std::string const& range_end,
                            std::function<void(Response)> callback) {
  cancelled.store(false);
  stubs->key = key;
  stubs->range_end = range_end;
  const int64_t start_revision = fromIndex >= 0 ? fromIndex : 0;

  // Create the first stream here, so that the watch is in place when the
  // constructor returns (if etcd is reachable; otherwise the thread retries).
  grpc::Status first_status =
      stubs->connect(start_revision, recursive, stubs->call, stubs->token);

  task_ = std::thread([this, callback, start_revision, first_status]() {
    EtcdServerStubs& s = *stubs;
    detail::Backoff backoff(std::chrono::milliseconds(100),
                            std::chrono::seconds(5));
    int64_t revision = start_revision;
    grpc::Status connect_status = first_status;
    bool failed = false;  // stopped by an error that retrying won't fix
    Response failure;

    while (true) {
      std::shared_ptr<etcdv3::AsyncWatchAction> call;
      std::string token;
      {
        std::lock_guard<std::mutex> lock(s.mutex);
        call = s.call;
        token = s.token;
      }
      if (call) {
        call->waitForResponse(callback);
        if (call->Established()) {
          backoff.reset();
        }
        if (call->NextRevision() > 0) {
          // resume after the last event we have seen
          revision = call->NextRevision();
        }
      }
      {
        std::lock_guard<std::mutex> lock(s.mutex);
        if (s.stop) {
          break;
        }
      }

      if (call) {
        if (call->Compacted()) {
          // the callback has received the error: the caller must re-sync
          failed = true;
          break;
        }
        int code = 0;
        std::string message;
        if (ended_for_good(*call, code, message)) {
          failed = true;
          failure = Response(code, message);
          break;
        }
        const int status_code = call->FinalStatus().error_code();
        if (status_code == grpc::StatusCode::UNAUTHENTICATED) {
          s.conn->invalidate_token(token);
        } else if (status_code == grpc::StatusCode::UNAVAILABLE) {
          s.conn->report_unavailable();
        }
      } else if (is_permanent(connect_status.error_code())) {
        // e.g. wrong username or password
        failed = true;
        failure = Response(connect_status.error_code(),
                           "etcd authentication failed: " +
                               connect_status.error_message());
        break;
      }

#ifndef NDEBUG
      std::cerr << "[warn] watch on '" << s.key
                << "' was interrupted, reconnecting from revision "
                << revision << std::endl;
#endif
      {
        std::unique_lock<std::mutex> lock(s.mutex);
        if (s.cv.wait_for(lock, backoff.next(), [&s]() { return s.stop; })) {
          break;
        }
      }
      std::shared_ptr<etcdv3::AsyncWatchAction> next;
      std::string next_token;
      connect_status = s.connect(revision, recursive, next, next_token);
      {
        std::lock_guard<std::mutex> lock(s.mutex);
        if (s.stop) {
          break;  // `next` is cancelled as it goes out of scope
        }
        s.call = next;
        s.token = next_token;
      }
    }

    if (failed && failure.error_code() != 0) {
      callback(failure);
    }
    if (wait_callback != nullptr) {
      // issue the callback in another thread (detached) to avoid deadlock
      bool cancelled;
      {
        std::lock_guard<std::mutex> lock(s.mutex);
        cancelled = s.stop;
      }
      std::function<void(bool)> wait_callback = this->wait_callback;
      std::thread canceller(
          [wait_callback, cancelled]() { wait_callback(cancelled); });
      canceller.detach();
    }
  });
}
