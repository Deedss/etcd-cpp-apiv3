#if defined(_WIN32)
#define NOMINMAX
#endif

#include "Connection.hpp"

#include <algorithm>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <functional>
#include <future>
#include <iostream>
#include <sstream>
#include <thread>
#include <utility>
#include <vector>

#if defined(_WIN32)
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#endif

#include <grpc/grpc.h>  // for grpc_lame_client_channel_create()

namespace grpc {
// Not in gRPC's public headers, but exported: wraps a C channel (here, a lame
// channel) in a grpc::Channel.
std::shared_ptr<Channel> CreateChannelInternal(
    const std::string& host, grpc_channel* c_channel,
    std::vector<
        std::unique_ptr<grpc::experimental::ClientInterceptorFactoryInterface>>
        interceptor_creators);
}  // namespace grpc

namespace etcd {
namespace detail {

namespace {

// Calls that only read are retried by gRPC when the server is unavailable,
// e.g. during an etcd leader change or while a member restarts. Calls that
// write are not, as they may already have been applied.
const char* const DEFAULT_SERVICE_CONFIG = R"json({
  "methodConfig": [{
    "name": [
      {"service": "etcdserverpb.KV", "method": "Range"},
      {"service": "etcdserverpb.Lease", "method": "LeaseTimeToLive"},
      {"service": "etcdserverpb.Lease", "method": "LeaseLeases"},
      {"service": "etcdserverpb.Cluster", "method": "MemberList"},
      {"service": "v3electionpb.Election", "method": "Leader"}
    ],
    "retryPolicy": {
      "maxAttempts": 3,
      "initialBackoff": "0.1s",
      "maxBackoff": "1s",
      "backoffMultiplier": 2,
      "retryableStatusCodes": ["UNAVAILABLE"]
    }
  }]
})json";

// gRPC keepalive: notice a dead connection (e.g. a half-open TCP connection
// after a network partition) on watch and lease streams within ~15 seconds.
// etcd refuses pings more frequent than its --grpc-keepalive-min-time (5s).
const int DEFAULT_KEEPALIVE_TIME_MS = 10 * 1000;
const int DEFAULT_KEEPALIVE_TIMEOUT_MS = 5 * 1000;

const std::chrono::seconds DEFAULT_AUTH_TIMEOUT(5);

// The user's channel arguments, plus our defaults for those they didn't set.
grpc::ChannelArguments with_defaults(grpc::ChannelArguments const& user) {
  grpc_channel_args c_args;
  user.SetChannelArgs(&c_args);
  auto has = [&c_args](const char* key) {
    for (size_t i = 0; i < c_args.num_args; ++i) {
      if (std::strcmp(c_args.args[i].key, key) == 0) {
        return true;
      }
    }
    return false;
  };

  grpc::ChannelArguments args = user;
  if (!has(GRPC_ARG_KEEPALIVE_TIME_MS)) {
    args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, DEFAULT_KEEPALIVE_TIME_MS);
  }
  if (!has(GRPC_ARG_KEEPALIVE_TIMEOUT_MS)) {
    args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, DEFAULT_KEEPALIVE_TIMEOUT_MS);
  }
  // by default gRPC stops pinging after two pings without data, which would
  // leave a quiet watch stream unchecked
  if (!has(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA)) {
    args.SetInt(GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA, 0);
  }
  if (!has(GRPC_ARG_SERVICE_CONFIG)) {
    args.SetServiceConfigJSON(DEFAULT_SERVICE_CONFIG);
  }
  return args;
}

void string_split(std::vector<std::string>& dests, std::string const& src,
                  std::string const& seps) {
  dests.clear();
  std::string::const_iterator start = src.begin();
  std::string::const_iterator end = src.end();
  std::string::const_iterator next =
      std::find_first_of(start, end, seps.begin(), seps.end());
  while (next != end) {
    dests.push_back(std::string(start, next));
    start = next + 1;
    next = std::find_first_of(start, end, seps.begin(), seps.end());
  }
  if (start != end) {
    dests.push_back(std::string(start, end));
  }
}

std::string string_join(std::vector<std::string> const& srcs,
                        std::string const& sep) {
  std::stringstream ss;
  if (!srcs.empty()) {
    ss << srcs[0];
    for (size_t i = 1; i < srcs.size(); ++i) {
      ss << sep << srcs[i];
    }
  }
  return ss.str();
}

bool dns_resolve(std::string const& target, std::vector<std::string>& endpoints,
                 bool ipv4 = true) {
  std::vector<std::string> target_parts;
  bool ipv6_url{false};
  {
    size_t rindex = target.rfind(':');
    if (rindex == target.npos) {
#ifndef NDEBUG
      std::cerr << "[warn] invalid URL: " << target << ", expects 'host:port'"
                << std::endl;
#endif
      return false;
    }

    std::string host(target.substr(0, rindex));

    // host format is [ipv6]
    if (!ipv4 && !host.empty() && host[0] == '[' &&
        host[host.size() - 1] == ']') {
      host = target.substr(1, rindex - 2);
      ipv6_url = true;
    }

    target_parts.push_back(host);
    target_parts.push_back(target.substr(rindex + 1));
  }

#if defined(_WIN32)
  {
    // Use the MAKEWORD(lowbyte, highbyte) macro declared in Windef.h.
    WORD wVersionRequested = MAKEWORD(2, 2);
    WSADATA wsaData;

    int err = WSAStartup(wVersionRequested, &wsaData);
    if (err != 0) {
      // Tell the user that we could not find a usable Winsock DLL.
#ifndef NDEBUG
      std::cerr << "[warn] WSAStartup failed with error: " << err << std::endl;
#endif
      return false;
    }
  }
#endif

  if (ipv6_url) {
    // check valid ipv6
    struct sockaddr_in6 sa6;
    if (inet_pton(AF_INET6, target_parts[0].c_str(), &(sa6.sin6_addr)) == 1) {
      endpoints.emplace_back(target);
      return true;
    }
    return false;
  }

  struct addrinfo hints = {}, *addrs;
  hints.ai_family = ipv4 ? AF_INET : AF_INET6;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_protocol = IPPROTO_TCP;

  int r = getaddrinfo(target_parts[0].c_str(), target_parts[1].c_str(), &hints,
                      &addrs);
  if (r != 0) {
#ifndef NDEBUG
    std::cerr << "[warn] getaddrinfo() as " << (ipv4 ? "ipv4" : "ipv6")
              << " failed for endpoint " << target << " with error: " << r
              << ", " << gai_strerror(r) << std::endl;
#endif
    return false;
  }

  // large enough for any numeric IPv4 or IPv6 address
  char host[NI_MAXHOST];
  for (struct addrinfo* addr = addrs; addr != nullptr; addr = addr->ai_next) {
    if (addr->ai_family != AF_INET && addr->ai_family != AF_INET6) {
      continue;
    }
    std::memset(host, '\0', sizeof(host));
    int r = getnameinfo(addr->ai_addr, addr->ai_addrlen, host, sizeof(host),
                        NULL, 0, NI_NUMERICHOST);
    if (r != 0) {
#ifndef NDEBUG
      std::cerr << "[warn] getnameinfo() failed for endpoint " << target
                << " with error: " << r << ", " << gai_strerror(r)
                << std::endl;
#endif
      continue;
    }
    std::string host_string = host;
    if (addr->ai_family == AF_INET6) {
      host_string = "[" + host_string + "]";
    }
    endpoints.emplace_back(host_string + ":" + target_parts[1]);
  }
  freeaddrinfo(addrs);
  return true;
}

std::shared_ptr<Stubs const> make_stubs(
    std::string const& endpoints, std::string const& target,
    std::shared_ptr<grpc::ChannelCredentials> const& credentials,
    grpc::ChannelArguments const& arguments) {
  auto stubs = std::make_shared<Stubs>();
  stubs->target = target;
  if (target.empty()) {
    // A channel that fails every call. Using it (instead of passing the bad
    // target to gRPC) avoids noisy logs from gRPC.
    const std::string message =
        "failed to resolve any of the etcd endpoints '" + endpoints + "'";
    stubs->channel = grpc::CreateChannelInternal(
        "",
        grpc_lame_client_channel_create(endpoints.c_str(),
                                        GRPC_STATUS_UNAVAILABLE,
                                        message.c_str()),
        std::vector<std::unique_ptr<
            grpc::experimental::ClientInterceptorFactoryInterface>>());
  } else {
    stubs->channel = grpc::CreateCustomChannel(target, credentials, arguments);
  }
  stubs->auth = etcdserverpb::Auth::NewStub(stubs->channel);
  stubs->kv = etcdserverpb::KV::NewStub(stubs->channel);
  stubs->watch = etcdserverpb::Watch::NewStub(stubs->channel);
  stubs->cluster = etcdserverpb::Cluster::NewStub(stubs->channel);
  stubs->lease = etcdserverpb::Lease::NewStub(stubs->channel);
  stubs->lock = v3lockpb::Lock::NewStub(stubs->channel);
  stubs->election = v3electionpb::Election::NewStub(stubs->channel);
  return stubs;
}

}  // namespace

std::string resolve_endpoints(std::string const& endpoints) {
  std::vector<std::string> addresses;
  string_split(addresses, endpoints, ",;");
  std::vector<std::string> v4_addresses, v6_addresses;
  const std::string scheme_separator("://");
  for (auto const& addr : addresses) {
    std::string::size_type idx = addr.find(scheme_separator);
    std::string target = idx == std::string::npos
                             ? addr
                             : addr.substr(idx + scheme_separator.length());
    dns_resolve(target, v4_addresses, true);
    dns_resolve(target, v6_addresses, false);
  }
  // prefer resolved ipv4 addresses
  if (!v4_addresses.empty()) {
    return "ipv4:///" + string_join(v4_addresses, ",");
  }
  if (!v6_addresses.empty()) {
    return "ipv6:///" + string_join(v6_addresses, ",");
  }
  return std::string{};
}

Connection::Connection(
    std::string const& endpoints,
    std::shared_ptr<grpc::ChannelCredentials> const& credentials,
    grpc::ChannelArguments const& arguments, std::string const& username,
    std::string const& password, int auth_token_ttl)
    : endpoints_(endpoints),
      credentials_(credentials),
      arguments_(with_defaults(arguments)),
      username_(username),
      password_(password),
      token_ttl_(auth_token_ttl) {
  last_resolve_ = std::chrono::steady_clock::now();
  const std::string target = resolve_endpoints(endpoints_);
#ifndef NDEBUG
  std::cerr << "[debug] resolved addresses: " << target << std::endl;
#endif
  stubs_ = make_stubs(endpoints_, target, credentials_, arguments_);
  // n.b.: authenticates on the first request
}

std::shared_ptr<Stubs const> Connection::stubs() {
  std::shared_ptr<Stubs const> current;
  {
    std::lock_guard<std::mutex> lock(stubs_mutex_);
    current = stubs_;
  }
  bool resolved = false;
  if (current->target.empty()) {
    // nothing resolved yet (e.g. DNS wasn't ready at startup): try again
    resolve_again(std::chrono::seconds(1));
    resolved = true;
  } else if (resolve_requested_.exchange(false)) {
    resolve_again(std::chrono::seconds(5));
    resolved = true;
  }
  if (resolved) {
    std::lock_guard<std::mutex> lock(stubs_mutex_);
    current = stubs_;
  }
  return current;
}

void Connection::report_unavailable() { resolve_requested_.store(true); }

void Connection::resolve_again(std::chrono::steady_clock::duration min_interval) {
  // if another thread is already resolving, leave it to that one
  std::unique_lock<std::mutex> resolving(resolve_mutex_, std::try_to_lock);
  if (!resolving.owns_lock()) {
    return;
  }
  const auto now = std::chrono::steady_clock::now();
  if (now - last_resolve_ < min_interval) {
    return;
  }
  last_resolve_ = now;

  const std::string target = resolve_endpoints(endpoints_);
  {
    std::lock_guard<std::mutex> lock(stubs_mutex_);
    // keep the current channel if resolution failed now, or gave the same
    if (target.empty() || target == stubs_->target) {
      return;
    }
  }
#ifndef NDEBUG
  std::cerr << "[debug] etcd endpoints now resolve to: " << target
            << std::endl;
#endif
  auto fresh = make_stubs(endpoints_, target, credentials_, arguments_);
  std::lock_guard<std::mutex> lock(stubs_mutex_);
  stubs_ = fresh;
}

struct Connection::AuthCall {
  grpc::ClientContext context;
  etcdserverpb::AuthenticateRequest request;
  etcdserverpb::AuthenticateResponse response;
};

std::chrono::system_clock::time_point Connection::auth_deadline(
    std::chrono::microseconds timeout) {
  return std::chrono::system_clock::now() +
         (timeout > std::chrono::microseconds::zero()
              ? timeout
              : std::chrono::duration_cast<std::chrono::microseconds>(
                    DEFAULT_AUTH_TIMEOUT));
}

void Connection::with_token(Stubs const& stubs,
                            std::chrono::system_clock::time_point deadline,
                            TokenCallback callback) {
  if (!auth_enabled()) {
    callback(grpc::Status::OK, std::string{});
    return;
  }

  std::unique_lock<std::mutex> lock(auth_mutex_);
  // renew a few seconds before etcd expires the token
  const auto renew_after =
      std::max(std::chrono::seconds(1), token_ttl_ - std::chrono::seconds(3));
  if (has_token_ &&
      std::chrono::steady_clock::now() - token_updated_at_ < renew_after) {
    const std::string token = token_;
    lock.unlock();
    callback(grpc::Status::OK, token);
    return;
  }

  waiters_.push_back(std::move(callback));
  if (authenticating_) {
    return;  // called back when the call in flight completes
  }
  authenticating_ = true;
  lock.unlock();

  auto call = std::make_shared<AuthCall>();
  call->context.set_deadline(deadline);
  call->request.set_name(username_);
  call->request.set_password(password_);
  auto self = shared_from_this();
  stubs.auth->async()->Authenticate(
      &call->context, &call->request, &call->response,
      [self, call](grpc::Status status) mutable {
        auto conn = std::move(self);
        conn->authenticated(*call, std::move(status));
        // see release_later(): not on this (gRPC) thread
        release_later(std::move(conn));
      });
}

void Connection::authenticated(AuthCall& call, grpc::Status status) {
  std::vector<TokenCallback> waiters;
  std::string token;
  {
    std::lock_guard<std::mutex> lock(auth_mutex_);
    if (status.ok()) {
      token_ = call.response.token();
      has_token_ = true;
    } else if (status.error_code() == grpc::StatusCode::FAILED_PRECONDITION &&
               status.error_message().find("authentication is not enabled") !=
                   std::string::npos) {
      // credentials were given but etcd has auth disabled: send no token,
      // and check again when the token would have expired
      token_.clear();
      has_token_ = true;
      status = grpc::Status::OK;
    } else {
      token_.clear();
      has_token_ = false;
    }
    token_updated_at_ = std::chrono::steady_clock::now();
    token = token_;
    authenticating_ = false;
    waiters.swap(waiters_);
  }
  for (auto& waiter : waiters) {
    waiter(status, token);
  }
  // the waiters may hold the last reference to a call, and so a channel
  release_later(std::make_shared<std::vector<TokenCallback>>(std::move(waiters)));
}

grpc::Status Connection::auth_token(std::string& token,
                                    std::chrono::microseconds timeout) {
  token.clear();
  if (!auth_enabled()) {
    return grpc::Status::OK;
  }
  auto result =
      std::make_shared<std::promise<std::pair<grpc::Status, std::string>>>();
  auto future = result->get_future();
  with_token(*stubs(), auth_deadline(timeout),
             [result](grpc::Status const& status, std::string const& token) {
               result->set_value(std::make_pair(status, token));
             });
  auto outcome = future.get();
  token = outcome.second;
  return outcome.first;
}

void Connection::invalidate_token(std::string const& token) {
  std::lock_guard<std::mutex> lock(auth_mutex_);
  if (has_token_ && token_ == token) {
    has_token_ = false;
  }
}

namespace {
// The thread behind release_later(): started on first use, drains its queue
// and stops at exit.
class Releaser {
 public:
  static Releaser& instance() {
    static Releaser releaser;
    return releaser;
  }

  void add(std::shared_ptr<void const> reference) {
    std::lock_guard<std::mutex> lock(mutex_);
    queue_.push_back(std::move(reference));
    if (!thread_.joinable()) {
      thread_ = std::thread([this]() { run(); });
    }
    cv_.notify_one();
  }

  ~Releaser() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      stopping_ = true;
    }
    cv_.notify_one();
    if (thread_.joinable()) {
      thread_.join();
    }
  }

 private:
  Releaser() = default;

  void run() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
      cv_.wait(lock, [this]() { return stopping_ || !queue_.empty(); });
      if (queue_.empty()) {
        return;  // stopping, and nothing left to release
      }
      std::deque<std::shared_ptr<void const>> batch;
      batch.swap(queue_);
      lock.unlock();
      batch.clear();  // may destroy channels: not under the mutex
      lock.lock();
    }
  }

  std::mutex mutex_;
  std::condition_variable cv_;
  std::deque<std::shared_ptr<void const>> queue_;
  bool stopping_ = false;
  std::thread thread_;
};
}  // namespace

void release_later(std::shared_ptr<void const> reference) {
  if (reference) {
    Releaser::instance().add(std::move(reference));
  }
}

Backoff::Backoff(std::chrono::milliseconds initial,
                 std::chrono::milliseconds max)
    : initial_(initial),
      max_(max),
      current_(initial),
      random_(static_cast<unsigned>(
          std::chrono::steady_clock::now().time_since_epoch().count() ^
          std::hash<std::thread::id>()(std::this_thread::get_id()))) {}

std::chrono::milliseconds Backoff::next() {
  const auto delay = current_;
  current_ = std::min(current_ * 2, max_);
  // +-20% jitter, so that clients don't all reconnect at the same moment
  std::uniform_real_distribution<double> jitter(0.8, 1.2);
  return std::chrono::milliseconds(
      static_cast<std::chrono::milliseconds::rep>(delay.count() *
                                                  jitter(random_)));
}

}  // namespace detail
}  // namespace etcd
