#ifndef __ETCD_CALLS_HPP__
#define __ETCD_CALLS_HPP__

// The two ways the library talks to etcd:
//
//  - UnaryCall: one request/reply on gRPC's callback API. No thread waits for
//    it; the result is handed to a callback (often fulfilling a promise).
//  - Streams (watch, lease keep-alive, election observe) use gRPC's blocking
//    streaming API on a thread of their own. A StopSignal lets another thread
//    interrupt them, with ClientContext::TryCancel().

#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

#include <grpcpp/grpcpp.h>

#include "Connection.hpp"
#include "ResponseAccess.hpp"
#include "etcd/Response.hpp"
#include "v3/V3Response.hpp"

namespace etcd {
namespace detail {

// gRPC's completion callback of a call
using Completion = std::function<void(grpc::Status)>;

// Adds what every call sends: the auth token, and that it only wants an
// answer from an etcd member that has a leader (for streams: so that etcd
// ends them, instead of going quiet, when the member is cut off).
inline void add_metadata(grpc::ClientContext& context, std::string const& token,
                         bool require_leader) {
  if (!token.empty()) {
    // see etcd/api/v3rpc/rpctypes/metadatafields.go
    context.AddMetadata("token", token);
  }
  if (require_leader) {
    context.AddMetadata("hasleader", "true");
  }
}

inline Response auth_error(grpc::Status const& status) {
  return ResponseAccess::error(
      status.error_code(), "etcd authentication failed: " + status.error_message());
}

/**
 * One unary call: authenticates if needed, sends the request with the given
 * timeout as its deadline, renews a rejected auth token once (the request
 * wasn't applied then), and tells the connection about UNAVAILABLE.
 *
 * Keeps itself alive until `done` has been called. Everything after start()
 * runs on gRPC threads, so `parse` and `done` must not block.
 */
template <typename Req, typename Resp>
class UnaryCall : public std::enable_shared_from_this<UnaryCall<Req, Resp>> {
 public:
  // starts the call on the stubs, e.g. `stubs.kv->async()->Range(...)`
  using Start = std::function<void(Stubs const&, grpc::ClientContext*,
                                   Req const*, Resp*, Completion)>;
  // turns a successful reply into a response
  using Parse = std::function<etcdv3::V3Response(Resp&)>;
  using Done = std::function<void(Response)>;

  static void run(std::shared_ptr<Connection> conn,
                  std::shared_ptr<Stubs const> stubs,
                  std::chrono::microseconds timeout, Req request, Start start,
                  Parse parse, std::string action, Done done) {
    std::shared_ptr<UnaryCall> call(new UnaryCall(
        std::move(conn), std::move(stubs), timeout, std::move(request),
        std::move(start), std::move(parse), std::move(action),
        std::move(done)));
    call->issue();
  }

 private:
  UnaryCall(std::shared_ptr<Connection> conn,
            std::shared_ptr<Stubs const> stubs,
            std::chrono::microseconds timeout, Req request, Start start,
            Parse parse, std::string action, Done done)
      : conn_(std::move(conn)),
        stubs_(std::move(stubs)),
        has_deadline_(timeout > std::chrono::microseconds::zero()),
        deadline_(std::chrono::system_clock::now() + timeout),
        request_(std::move(request)),
        start_(std::move(start)),
        parse_(std::move(parse)),
        action_(std::move(action)),
        done_(std::move(done)),
        started_at_(std::chrono::high_resolution_clock::now()) {}

  void issue() {
    auto self = this->shared_from_this();
    // without a timeout of its own, authenticating gets the default one
    conn_->with_token(
        *stubs_,
        has_deadline_ ? deadline_
                      : Connection::auth_deadline(std::chrono::microseconds::zero()),
        [self](grpc::Status const& status, std::string const& token) {
          if (!status.ok()) {
            if (status.error_code() == grpc::StatusCode::UNAVAILABLE) {
              self->conn_->report_unavailable();
            }
            self->done_(auth_error(status));
          } else {
            self->send(token);
          }
        });
  }

  void send(std::string const& token) {
    token_ = token;
    // A retry is sent from the completion callback of the first attempt, so
    // keep that one's context alive until we are done.
    previous_context_ = std::move(context_);
    context_.reset(new grpc::ClientContext());
    add_metadata(*context_, token, false);
    if (has_deadline_) {
      context_->set_deadline(deadline_);
    }
    reply_.Clear();
    auto self = this->shared_from_this();
    start_(*stubs_, context_.get(), &request_, &reply_,
           [self](grpc::Status status) mutable {
             auto call = std::move(self);
             call->complete(std::move(status));
             // This may be the last reference to the call, and with it to
             // the channel: see release_later().
             release_later(std::move(call));
           });
  }

  void complete(grpc::Status status) {
    if (status.error_code() == grpc::StatusCode::UNAUTHENTICATED &&
        !retried_ && conn_->auth_enabled()) {
      // e.g. etcd restarted and forgot its simple tokens
      retried_ = true;
      conn_->invalidate_token(token_);
      issue();
      return;
    }
    if (status.error_code() == grpc::StatusCode::UNAVAILABLE) {
      conn_->report_unavailable();
    }
    etcdv3::V3Response response;
    if (status.ok()) {
      response = parse_(reply_);
    } else {
      response.set_error_code(status.error_code());
      response.set_error_message(status.error_message());
    }
    response.set_action(action_);
    done_(ResponseAccess::from(response, duration_till_now(started_at_)));
  }

  const std::shared_ptr<Connection> conn_;
  // the same channel for a retry: getting new stubs may block on DNS
  const std::shared_ptr<Stubs const> stubs_;
  const bool has_deadline_;
  const std::chrono::system_clock::time_point deadline_;
  const Req request_;
  Resp reply_;
  const Start start_;
  const Parse parse_;
  const std::string action_;
  const Done done_;
  const std::chrono::high_resolution_clock::time_point started_at_;

  std::unique_ptr<grpc::ClientContext> context_, previous_context_;
  std::string token_;
  bool retried_ = false;
};

/**
 * Lets other threads stop a thread that works on a stream: stop() cancels the
 * call in progress and wakes up waits.
 */
class StopSignal {
 public:
  StopSignal() : shared_(std::make_shared<Shared>()) {}

  StopSignal(StopSignal const&) = delete;
  StopSignal& operator=(StopSignal const&) = delete;

  // thread-safe; also cancels a call that is attached later
  void stop() {
    std::lock_guard<std::mutex> lock(shared_->mutex);
    shared_->stopped = true;
    if (shared_->active) {
      shared_->active->TryCancel();
    }
    shared_->cv.notify_all();
  }

  bool stopped() const {
    std::lock_guard<std::mutex> lock(shared_->mutex);
    return shared_->stopped;
  }

  // Waits for `duration`; returns true (early) if stopped.
  template <typename Rep, typename Period>
  bool wait_for(std::chrono::duration<Rep, Period> const& duration) {
    std::unique_lock<std::mutex> lock(shared_->mutex);
    Shared& s = *shared_;
    return s.cv.wait_for(lock, duration, [&s]() { return s.stopped; });
  }

  // Makes stop() cancel the call of `context` until detach(). Must be
  // called before the call starts; cancels it right away if already stopped.
  void attach(grpc::ClientContext* context) {
    std::lock_guard<std::mutex> lock(shared_->mutex);
    shared_->active = context;
    if (shared_->stopped) {
      context->TryCancel();
    }
  }

  // must be called before the attached context is destroyed
  void detach() {
    std::lock_guard<std::mutex> lock(shared_->mutex);
    shared_->active = nullptr;
  }

  // Gets the auth token like Connection::auth_token(), but returns CANCELLED
  // as soon as stopped.
  grpc::Status token(Connection& conn, Stubs const& stubs,
                     std::chrono::microseconds timeout, std::string& token) {
    struct Result {
      bool done = false;
      grpc::Status status;
      std::string token;
    };
    auto result = std::make_shared<Result>();
    auto shared = shared_;
    conn.with_token(stubs, Connection::auth_deadline(timeout),
                    [shared, result](grpc::Status const& status,
                                     std::string const& token) {
                      std::lock_guard<std::mutex> lock(shared->mutex);
                      result->done = true;
                      result->status = status;
                      result->token = token;
                      shared->cv.notify_all();
                    });
    std::unique_lock<std::mutex> lock(shared_->mutex);
    Shared& s = *shared_;
    s.cv.wait(lock, [&s, &result]() { return s.stopped || result->done; });
    if (!result->done) {
      return grpc::Status(grpc::StatusCode::CANCELLED, "stopped");
    }
    token = result->token;
    return result->status;
  }

 private:
  // shared with callbacks that may run after the owner is gone
  struct Shared {
    std::mutex mutex;
    std::condition_variable cv;
    bool stopped = false;
    grpc::ClientContext* active = nullptr;
  };
  std::shared_ptr<Shared> shared_;
};

/**
 * The thread of a Watcher or KeepAlive. It may be stopped from any thread,
 * including from a callback on the thread itself (which would deadlock on a
 * plain join). The thread's function must only use state it co-owns, as the
 * Worker (and its owner) may be destroyed while it still runs.
 */
class Worker {
 public:
  Worker() : exited_promise_(std::make_shared<std::promise<void>>()) {
    exited_ = exited_promise_->get_future().share();
  }
  ~Worker() { finish(); }

  Worker(Worker const&) = delete;
  Worker& operator=(Worker const&) = delete;

  template <typename F>
  void start(F function) {
    auto exited = exited_promise_;
    std::lock_guard<std::mutex> lock(mutex_);
    thread_ = std::thread([function, exited]() mutable {
      function();
      exited->set_value();
    });
    // under the mutex: the thread may already call finish() itself
    id_ = thread_.get_id();
    started_ = true;
  }

  bool on_thread() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return started_ && id_ == std::this_thread::get_id();
  }

  /**
   * Waits for the thread to end. On the thread itself (or with `detach`) it
   * lets it run to its end instead. The function must have been told to
   * stop.
   */
  void finish(bool detach = false) {
    std::thread thread;
    bool own = false, started = false;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      started = started_;
      own = started_ && id_ == std::this_thread::get_id();
      thread = std::move(thread_);
    }
    if (thread.joinable()) {
      if (own || detach) {
        thread.detach();
      } else {
        thread.join();
      }
    } else if (started && !own && !detach) {
      // another caller joins (or detached) it: wait until it's done
      exited_.wait();
    }
  }

 private:
  mutable std::mutex mutex_;
  std::thread thread_;
  std::thread::id id_;
  bool started_ = false;
  std::shared_ptr<std::promise<void>> exited_promise_;
  std::shared_future<void> exited_;
};

}  // namespace detail
}  // namespace etcd

#endif
