etcd-cpp-apiv3 (sync-only)
==========================

A C++ client for [etcd](https://etcd.io/)'s v3 API (`ETCDCTL_API=3`), built on gRPC.

This is a trimmed-down build of [etcd-cpp-apiv3](https://github.com/etcd-cpp-apiv3/etcd-cpp-apiv3)
0.15.4 built around **the synchronous client, `etcd::SyncClient`**. Every call blocks until etcd
answers and returns an `etcd::Response`. For code that doesn't want to block, `SyncClient::async()`
gives the same operations returning a `std::future<etcd::Response>` (see
[Non-blocking calls](#non-blocking-calls)). There is no thread pool and no task/continuation API. The
only dependencies are gRPC and protobuf.

What's included:

| Header                     | Provides                                                       |
|----------------------------|----------------------------------------------------------------|
| `etcd/SyncClient.hpp`      | `etcd::SyncClient`: key/value, leases, locks, watch, transactions, election, cluster members |
| `etcd/AsyncClient.hpp`     | `etcd::AsyncClient`: the same requests, returning `std::future<Response>` |
| `etcd/Watcher.hpp`         | `etcd::Watcher`: long-running watch with a callback            |
| `etcd/KeepAlive.hpp`       | `etcd::KeepAlive`: keeps a lease alive in the background       |
| `etcd/Response.hpp`        | `etcd::Response`: result of every call                         |
| `etcd/Value.hpp`           | `etcd::Value` / `etcd::Event`: keys, values and watch events   |
| `etcd/v3/Transaction.hpp`  | `etcdv3::Transaction`: building etcd transactions              |

`Watcher` and `KeepAlive` run their own thread internally, but you drive them from synchronous code.
Requests (also those of `AsyncClient`) don't use a thread of their own: they run on gRPC's callback
API.

## Requirements

- CMake 3.16 or newer
- A C++14 compiler (C++17 by default; the public headers themselves only need C++11)
- gRPC 1.48 or newer, installed with its CMake package files (`gRPCConfig.cmake`)
- protobuf, the version your gRPC was built with

On Ubuntu 24.04:

    apt-get install libgrpc++-dev libprotobuf-dev protobuf-compiler-grpc

When building gRPC from source, its CMake install provides the package files. To build against the
system OpenSSL instead of gRPC's bundled BoringSSL, configure gRPC with `-DgRPC_SSL_PROVIDER=package`.

## Source layout

```
etcd-cpp-apiv3/
├── CMakeLists.txt
├── cmake/
│   ├── EtcdGenerateProtos.cmake      generates C++ code from proto/ at build time
│   └── etcd-cpp-api-config.cmake.in  package config for find_package()
├── include/etcd/                     public headers (installed)
├── src/                              sources and private headers
├── proto/                            etcd's .proto definitions
└── test/                             tests, need a running etcd server
```

The generated protobuf and gRPC code is internal to the library. Your code never includes it and never
needs gRPC or protobuf headers.

## Build and install

    cmake -S . -B build -DCMAKE_INSTALL_PREFIX=/path/to/install
    cmake --build build -j$(nproc)
    cmake --install build

If gRPC or protobuf are not in a default location, point CMake at them with
`-DCMAKE_PREFIX_PATH=/path/to/grpc`.

Options:

| Option              | Default | Meaning                                                     |
|---------------------|---------|-------------------------------------------------------------|
| `BUILD_SHARED_LIBS` | `ON`    | Build `libetcd-cpp-api.so`; set `OFF` for a static `.a`     |
| `ETCD_BUILD_TESTS`  | `OFF`   | Build the tests in `test/`                                  |
| `ETCD_WERROR`       | `OFF`   | Treat compiler warnings as errors                           |

Position-independent code is always on, so the static library can also be linked into shared
libraries and plugins.

The installed tree is relocatable: you can pack the install prefix into a tarball and unpack it
anywhere.

### Tests

    cmake -S . -B build -DETCD_BUILD_TESTS=ON
    cmake --build build -j$(nproc)
    cd build && ctest -L basic --output-on-failure

The tests talk to a real etcd server at `http://127.0.0.1:2379`. To use another server, set the
`ETCD_ENDPOINTS` environment variable, e.g. `ETCD_ENDPOINTS=http://10.0.0.5:2379 ctest -L basic`.
The `basic` run takes about 6 minutes, most of it in `LockTest` and `WatcherTest`.

Each test has a CTest label for the etcd setup it needs. Run one group at a time with `ctest -L <label>`:

| Label     | Tests | etcd setup |
|-----------|-------|------------|
| `basic`   | AsyncTest, CampaignTest, ElectionTest, EtcdSyncTest, EtcdTest, ForkTest, KeepAliveTest, LockTest, MemLeakTest, MemLeakWatcherTest, TransactionTest, WatcherTest | a plain `etcd` |
| `ipv6`    | EtcdResolverTest | `etcd --listen-client-urls http://127.0.0.1:2379,http://[::1]:2379 --advertise-client-urls http://127.0.0.1:2379` |
| `cluster` | EtcdMemberTest | a plain single-member `etcd`. The test starts a second member itself, using `etcd` from `PATH` (or `$ETCD_BIN`), then removes it again. |
| `auth`    | AuthTest | `etcdctl user add root --new-user-password=root && etcdctl auth enable` (with `ETCDCTL_API=3`) |
| `tls`     | SecurityChannelTest | run `test/security-config/setup-ca.sh`, then start etcd with the certificates it creates (see below) |

TLS setup, run from the `test/` directory:

```bash
./security-config/setup-ca.sh
etcd --cert-file security-config/certs/etcd0.example.com.crt \
     --key-file security-config/private/etcd0.example.com.key \
     --client-cert-auth --trusted-ca-file security-config/certs/ca.crt \
     --listen-client-urls https://127.0.0.1:2379 \
     --advertise-client-urls https://127.0.0.1:2379
# afterwards: ./security-config/reset-ca.sh removes the generated files
```

`RewatchTest` is built but not registered with CTest. It keeps writing to etcd for a long time while
you stop and restart the server by hand, to check that watching survives the restarts.

If `http_proxy`/`https_proxy` are set in your environment, unset them before running the tests. See
[HTTP proxies](#http-proxies) for why.

## Using it in your CMake project

After installing, use `find_package()`:

```cmake
find_package(etcd-cpp-api REQUIRED)
target_link_libraries(your_target PRIVATE etcd-cpp-api::etcd-cpp-api)
```

Pass `-DCMAKE_PREFIX_PATH=/path/to/install` if it isn't installed in a default location.

Or build it as part of your project:

```cmake
add_subdirectory(thirdparty/etcd-cpp-apiv3)
target_link_libraries(your_target PRIVATE etcd-cpp-api::etcd-cpp-api)
```

Either way, the target brings everything your code needs: the include path, the required compile
definition and, for a static build, the gRPC and protobuf libraries to link. You don't need
`include_directories()` or `add_definitions()`.

## Basic usage

```c++
#include <etcd/SyncClient.hpp>
#include <iostream>

int main() {
  etcd::SyncClient etcd("http://127.0.0.1:2379");

  etcd.put("/test/key1", "42");

  etcd::Response response = etcd.get("/test/key1");
  if (response.is_ok()) {
    std::cout << response.value().as_string() << std::endl;   // 42
  } else {
    std::cerr << "error " << response.error_code() << ": "
              << response.error_message() << std::endl;
  }
}
```

Always check `is_ok()`. Both a failed operation (e.g. the key doesn't exist) and a connection problem
(e.g. the server is unreachable) show up as an error code and message on the response. See
[Error codes](#error-codes).

## Connecting

### Multiple endpoints and IPv6

```c++
// separated by comma or semicolon
etcd::SyncClient etcd("http://a.com:2379,http://b.com:2379,http://c.com:2379");

// IPv6
etcd::SyncClient etcd6("http://::1:2379");
```

gRPC load-balances across the endpoints, using round-robin by default. The last constructor
argument selects another policy: `round_robin`, `pick_first`, `grpclb` or `xds`.

### Username and password

etcd [v3 authentication](https://etcd.io/docs/v3.4/learning/design-auth-v3/):

```c++
etcd::SyncClient etcd("http://127.0.0.1:2379", "root", "root");

// with a custom auth token TTL in seconds (default 300, see etcd's --auth-token-ttl)
etcd::SyncClient etcd2("http://127.0.0.1:2379", "root", "root", 300);

// or as a heap object
std::unique_ptr<etcd::SyncClient> etcd3 =
    etcd::SyncClient::WithUser("http://127.0.0.1:2379", "root", "root");
```

To enable authentication on the server (with `ETCDCTL_API=3`):

```bash
printf 'root\nroot\n' | etcdctl user add root   # add a user, read the password from stdin
etcdctl auth enable                             # turn authentication on
etcdctl --user="root:root" auth disable         # turn it off again
```

### TLS

etcd [transport security](https://etcd.io/docs/v3.4/op-guide/security/), with optional client
certificate authentication:

```c++
// TLS with client certificate authentication
std::unique_ptr<etcd::SyncClient> etcd(etcd::SyncClient::WithSSL(
    "https://127.0.0.1:2379", "ca.crt", "client.crt", "client.key"));

// TLS only, without client certificates
std::unique_ptr<etcd::SyncClient> etcd2(etcd::SyncClient::WithSSL(
    "https://127.0.0.1:2379", "ca.crt"));
```

`cert` and `privkey` can be empty strings if the server doesn't use `--client-cert-auth`.

For development, `test/security-config/setup-ca.sh` creates a CA and server certificates for a local
etcd.

#### TLS with multiple endpoints

With several `https://` endpoints and self-signed certificates you may see:

```
error: 14: connections to all backends failing
```

Fix it by putting a host name into the certificate's SANs, e.g.

```
"sans": ["etcd", "127.0.0.1", "127.0.0.2", "127.0.0.3"],
```

Then pass that name as `target_name_override`:

```c++
std::unique_ptr<etcd::SyncClient> etcd(etcd::SyncClient::WithSSL(
    "https://127.0.0.1:2379,https://127.0.0.2:2479",
    "ca.crt", "client.crt", "client.key", "etcd"));
```

See also [grpc#20186](https://github.com/grpc/grpc/issues/20186) and
[grpc#22119](https://github.com/grpc/grpc/issues/22119).

### gRPC channel arguments

The client always sets `GRPC_ARG_MAX_SEND_MESSAGE_LENGTH` and `GRPC_ARG_MAX_RECEIVE_MESSAGE_LENGTH`
to `INT_MAX`. It also sets `GRPC_ARG_LB_POLICY_NAME` when you choose a load balancing policy, and
`GRPC_SSL_TARGET_NAME_OVERRIDE_ARG` when you use `target_name_override`.

Unless you set them yourself, it also uses these defaults (see [Connection problems](#connection-problems)):

| Argument                                | Default                                       |
|-----------------------------------------|-----------------------------------------------|
| `GRPC_ARG_KEEPALIVE_TIME_MS`            | 10000                                         |
| `GRPC_ARG_KEEPALIVE_TIMEOUT_MS`         | 5000                                          |
| `GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA` | 0 (keep pinging quiet watch streams)          |
| `GRPC_ARG_SERVICE_CONFIG`               | retries reads (see below) on `UNAVAILABLE`    |

Each kind of constructor (plain, username/password, TLS) has an overload that takes a
`grpc::ChannelArguments` for full control. This is the one place where your code includes a gRPC
header:

```c++
#include <grpc++/grpc++.h>

grpc::ChannelArguments args;
args.SetInt(GRPC_ARG_KEEPALIVE_TIME_MS, 30000);
args.SetInt(GRPC_ARG_KEEPALIVE_TIMEOUT_MS, 10000);

etcd::SyncClient etcd("http://127.0.0.1:2379", args);
```

In that case also link `gRPC::grpc++` to your target.

etcd rejects keepalive pings more frequent than its `--grpc-keepalive-min-time` (5 s by default), so
don't set `GRPC_ARG_KEEPALIVE_TIME_MS` lower than that.

### HTTP proxies

gRPC routes connections through the proxy in the `http_proxy`/`https_proxy` environment variables,
etcd connections included. With a single endpoint, `no_proxy` can exclude it. With several endpoints
(`"http://a:2379,http://b:2379"`), `no_proxy` doesn't match. The connection then goes to the proxy
and fails, with error 14 (`connections to all backends failing`) or, if a gRPC timeout is set,
`ERROR_GRPC_DEADLINE_EXCEEDED`. Either unset the proxy variables for the process, or turn proxy
support off for the client:

```c++
grpc::ChannelArguments args;
args.SetInt(GRPC_ARG_ENABLE_HTTP_PROXY, 0);
etcd::SyncClient etcd("http://a:2379,http://b:2379", args);
```

### Timeouts

By default there is no timeout, so calls that wait for something to happen can block indefinitely.
Set a timeout with any `std::chrono` duration:

```c++
etcd.set_grpc_timeout(std::chrono::seconds(5));
```

A call that times out returns a response with `ERROR_GRPC_DEADLINE_EXCEEDED`. This matters most for
calls that can block for a long time, such as `lock()` and `campaign()`. The timeout is sent to etcd
as the call's deadline, so etcd stops working on a call the client has given up on.

The timeout also applies to a blocking `watch()`: it then returns `ERROR_GRPC_DEADLINE_EXCEEDED` if
the key doesn't change in time. It doesn't apply to `etcd::Watcher`, which runs until you cancel
it. A `KeepAlive` created from the client uses the timeout for each refresh of the lease.

The timeout is shared by the client and its `async()` handles: setting it on one changes it for all.
Watchers and keep-alives copy it when they are created.

With username and password, authenticating counts as a call of its own: it has the same timeout,
or 5 seconds without one.

### Connection problems

The client is built to ride out etcd restarts, leader changes and network trouble:

- **gRPC keepalive** pings detect a dead connection (for example a half-open TCP connection after a
  network partition) within about 15 seconds, also on quiet watch and lease streams.
- **Reads are retried** by gRPC, up to 3 attempts, when etcd is unavailable: `get()`, `ls()`,
  `keys()`, `leasetimetolive()`, `leases()`, `list_member()` and `leader()`. Writes are not retried,
  as they may already have been applied.
- **Endpoints are resolved again** when a call fails with `UNAVAILABLE` (at most every 5 seconds),
  and the client switches to the new addresses if they changed. If no endpoint resolves at all, for
  example because DNS isn't ready yet at startup, every call retries the resolution (at most once a
  second) until one does.
- **Auth tokens are renewed** before they expire, and also when etcd rejects one (etcd forgets its
  simple tokens when it restarts): the request is then retried once with a new token. If
  authentication fails, calls return its error instead of being sent without a valid token.
- **Watchers and keep-alives reconnect** by themselves, see [Watcher](#watcher) and
  [Keep alive](#keep-alive).

## Non-blocking calls

`async()` returns an `etcd::AsyncClient`, with the same requests as `SyncClient` (key/value, leases,
locks, transactions, election, cluster members). Each one starts the request and returns a
`std::future<etcd::Response>` right away:

```c++
#include <etcd/AsyncClient.hpp>

etcd::SyncClient etcd("http://127.0.0.1:2379");
etcd::AsyncClient async = etcd.async();

std::future<etcd::Response> a = async.put("/test/a", "1");
std::future<etcd::Response> b = async.put("/test/b", "2");
// ... do something else while both are in flight ...
if (a.get().is_ok() && b.get().is_ok()) { /* ... */ }
```

- Requests run on gRPC's callback API: no thread waits while they are in flight, and there are no
  threads per request. Only `get()` or `wait()` on the future blocks.
- Errors, including connection problems and timeouts, are reported on the `Response`, just like with
  `SyncClient`. The futures never hold an exception.
- An `AsyncClient` is a cheap handle. Copies share the connection, the timeout and the locks with each
  other and with the `SyncClient`, and keep working after the `SyncClient` is destroyed. A lock taken
  with `async.lock()` can be released with `etcd.unlock()`, and the other way around.
- Watches, lease keep-alives and election observers are long-running streams. Use `Watcher`,
  `KeepAlive` and `observe()` for those.

Every `SyncClient` call is the matching `AsyncClient` call followed by `get()`.

## Key/value operations

### Reading

```c++
etcd::Response resp = etcd.get("/test/key1");
if (resp.is_ok()) {
  const etcd::Value& v = resp.value();
  std::cout << v.as_string()
            << " created at revision " << v.created_index()
            << ", modified at revision " << v.modified_index() << std::endl;
}

// read the value as it was at an older revision
etcd::Response old = etcd.get("/test/key1", /* revision */ 5);
```

### Writing

```c++
etcd.put("foo", "bar");                       // create or overwrite

etcd::Response resp = etcd.set("/test/key1", "42");   // create or overwrite,
std::cout << resp.prev_value().as_string();           // returns the previous value
```

Conditional writes:

| Call                                  | Succeeds when                       | Otherwise                  |
|---------------------------------------|-------------------------------------|----------------------------|
| `add(key, value)`                     | the key does not exist yet          | `ERROR_KEY_ALREADY_EXISTS` |
| `modify(key, value)`                  | the key exists                      | `ERROR_KEY_NOT_FOUND`      |
| `modify_if(key, value, old_value)`    | the current value equals `old_value`| `ERROR_COMPARE_FAILED`     |
| `modify_if(key, value, old_index)`    | the current revision equals `old_index` | `ERROR_COMPARE_FAILED` |

`set`, `add` and `modify` take an optional lease ID as the last argument. See [Leases](#leases).

### Deleting

| Call                        | Deletes                                                  |
|-----------------------------|----------------------------------------------------------|
| `rm(key)`                   | the key, unconditionally                                 |
| `rm_if(key, old_value)`     | the key, if its value equals `old_value`                 |
| `rm_if(key, old_index)`     | the key, if its revision equals `old_index`              |
| `rmdir(prefix, true)`       | every key starting with `prefix`                         |

`rmdir(key)` without `true` deletes only that exact key. The deleted keys and values come back in
`resp.keys()` and `resp.values()`.

### Prefixes ("directories")

etcd v3 has no directories, only keys. The `ls`, `keys` and `rmdir` calls work on all keys that start
with a given prefix:

```c++
etcd.set("/test/key1", "value1");
etcd.set("/test/key2", "value2");
etcd.set("/test/subdir/foo", "foo");

etcd::Response resp = etcd.ls("/test");          // keys and values, recursively
for (size_t i = 0; i < resp.keys().size(); ++i) {
  std::cout << resp.key(i) << " = " << resp.value(i).as_string() << std::endl;
}
// /test/key1 = value1
// /test/key2 = value2
// /test/subdir/foo = foo

etcd::Response names = etcd.keys("/test");       // only the key names, no values
```

`ls` and `keys` have overloads with a result limit, a revision or an explicit range end.

### Binary keys and values

Keys and values may contain `\0`. Construct the `std::string` with an explicit length, because a
string built from a C string literal stops at the first `\0`:

```c++
std::string key("key-foo\0bar", 11);
std::string value("value-foo\0bar", 13);
etcd.put(key, value);
```

## Locks

```c++
etcd::Response resp = etcd.lock("/test/lock");   // blocks until the lock is acquired
// ... critical section ...
etcd.unlock(resp.lock_key());
```

Pass to `unlock()` the `lock_key()` returned by `lock()`, not the name you locked.

`lock()` creates a lease and keeps it alive until you unlock. `lock(key, ttl)` sets the lease TTL.
To use a lease you manage yourself, call `lock_with_lease(key, lease_id)`.

## Watching for changes

### One-shot watch

`watch()` blocks until the key changes, then returns that change:

```c++
etcd::Response resp = etcd.watch("/test/key1");
for (const etcd::Event& ev : resp.events()) {
  std::cout << ev.kv().key() << " -> " << ev.kv().as_string() << std::endl;
}
```

`watch(prefix, true)` watches all keys under a prefix. To make sure you miss no change between two
calls, pass the revision to start from:

```c++
int64_t index = etcd.head().index();
while (running) {
  etcd::Response resp = etcd.watch("/nodes", index + 1, /* recursive */ true);
  if (!resp.is_ok()) { /* handle error, maybe retry */ continue; }
  index = resp.index();
  // ... handle resp.events() ...
}
```

### Watcher

`etcd::Watcher` keeps a watch stream open and calls your callback for every change, from its own
thread. The watch ends when you call `Cancel()` or when the watcher is destroyed.

If the stream breaks, for example because etcd restarted, the network dropped or the etcd member lost
its leader, the watcher reconnects with backoff (0.1 to 5 seconds) and resumes after the last revision
it saw: no events are lost or delivered twice. Watching from "now" also resumes where it left off,
not from the moment it reconnects.

```c++
void print_response(etcd::Response const& resp) {
  for (const etcd::Event& ev : resp.events()) {
    std::cout << ev.kv().key() << " = " << ev.kv().as_string() << std::endl;
  }
}

etcd::SyncClient etcd("http://127.0.0.1:2379");
etcd::Watcher watcher(etcd, "/test", print_response, /* recursive */ true);

etcd.set("/test/key", "42");   // print_response is called
etcd.set("/test/key", "43");   // print_response is called
watcher.Cancel();
etcd.set("/test/key", "44");   // not called anymore
```

### When a Watcher stops

A watcher only stops by itself when retrying can't help. The callback then receives a response with
the error:

- `ERROR_GRPC_OUT_OF_RANGE`: the revision to resume from has been compacted, so events were lost.
  Read the current state again (`ls()`), then start a new watcher from `resp.index() + 1`.
- `ERROR_GRPC_PERMISSION_DENIED`, or an authentication error: etcd refuses the watch.

`Wait()` blocks until the watcher stops, and `Finished()` returns a `std::shared_future<bool>` that
becomes ready when it does. Both give `true` if the watcher was cancelled on purpose, and `false` if
it stopped on an error. Use the future to check without blocking, or to wait with a timeout:

```c++
std::shared_future<bool> finished = watcher.Finished();
// ...
if (finished.wait_for(std::chrono::seconds(0)) == std::future_status::ready &&
    !finished.get()) {
  std::cerr << "watcher stopped on an error" << std::endl;
}
```

If your callback throws, the watcher stops and `Finished().get()` rethrows the exception.

The callback runs on the watcher's own thread, one call at a time. It may call `Cancel()` on the
watcher, or destroy it.

The constructor returns once etcd has created the watch (or after the client's timeout, at most 5
seconds without one). So changes made right after the watcher is created are delivered.

## Leases

A lease expires after a TTL in seconds. Keys attached to it are deleted when it expires.

```c++
etcd::Response lease = etcd.leasegrant(60);
int64_t lease_id = lease.value().lease();

etcd.set("/test/key2", "bar", lease_id);       // attach a key to the lease

etcd::Response ttl = etcd.leasetimetolive(lease_id);
std::cout << "remaining ttl: " << ttl.value().ttl() << std::endl;

etcd.leaserevoke(lease_id);                    // revoke early, deletes /test/key2

etcd::Response all = etcd.leases();            // list all leases
```

### Keep alive

`etcd::KeepAlive` refreshes a lease in the background until you cancel it or destroy it:

```c++
// grant a new 60 s lease and keep it alive
std::shared_ptr<etcd::KeepAlive> keepalive = etcd.leasekeepalive(60);
std::cout << "lease id: " << keepalive->Lease() << std::endl;

// or keep an existing lease alive
etcd::KeepAlive keepalive2(etcd, /* ttl */ 60, lease_id);
```

The lease is refreshed every TTL/3, like etcd's own clients do. If a refresh fails, for example
because etcd restarted or the connection broke, the keep-alive reconnects and keeps retrying (with
backoff) for as long as the lease is still alive. Each refresh times out after the client's
`set_grpc_timeout()`, or else after TTL/3 (at least 1, at most 5 seconds).

The keep-alive fails when the lease expires, or is revoked, before a refresh gets through. It also
fails right away if granting the lease fails, in which case `Lease()` is 0. You can pass a handler
that is called, from the keep-alive thread, with the exception:

```c++
std::function<void(std::exception_ptr)> handler = [](std::exception_ptr eptr) {
  try {
    if (eptr) std::rethrow_exception(eptr);
  } catch (const std::runtime_error& e) {
    std::cerr << "connection failure: " << e.what() << std::endl;
  } catch (const std::out_of_range& e) {
    std::cerr << "lease expired: " << e.what() << std::endl;
  }
};
etcd::KeepAlive keepalive3(etcd, handler, 60, lease_id);
```

You can also call `keepalive->Check()` at any time. It rethrows the stored exception if keeping the
lease alive has failed, even when a handler is set. Otherwise it refreshes the lease once right away,
and throws if that fails.

`Finished()` returns a `std::shared_future<void>` that becomes ready when the keep-alive stops. After
`Cancel()` it holds no value, and after a failure it holds the exception, so `get()` rethrows it. Use
it to wait for a failure without a handler, or with a timeout.

`Cancel()` returns promptly, even while a refresh is in progress. The handler may cancel or destroy
the keep-alive.

## Transactions

etcd [transactions](https://etcd.io/docs/v3.4/learning/api/#transaction) are built with
`etcdv3::Transaction` and run with `txn()`:

```c++
#include <etcd/v3/Transaction.hpp>

etcdv3::Transaction txn;
txn.setup_put("/test/x1", "1");
txn.setup_put("/test/x2", "2");
etcd::Response resp = etcd.txn(txn);
```

Conditions:

```c++
etcdv3::Transaction txn;
txn.add_compare_value("/test/x1", "1");                              // value equals "1"
txn.add_compare_mod("/test/x3", 0);                                  // key does not exist
txn.add_compare_mod("/test/x4", etcdv3::CompareResult::GREATER, 1234);  // modified after revision 1234
```

There are also high-level helpers, such as `setup_compare_and_create` and `setup_compare_and_swap`.
For example, an atomic fetch-and-add:

```c++
void fetch_and_add(etcd::SyncClient& client, std::string const& key) {
  int value = std::stoi(client.get(key).value().as_string());
  while (true) {
    etcdv3::Transaction txn;
    txn.setup_compare_and_swap(key, std::to_string(value), std::to_string(value + 1));
    etcd::Response resp = client.txn(txn);
    if (resp.is_ok()) {
      break;
    }
    value = std::stoi(resp.value().as_string());   // someone else won; retry with the new value
  }
}
```

The full list of operations is in `include/etcd/v3/Transaction.hpp`.

## Leader election

etcd's [election API](https://github.com/etcd-io/etcd/blob/main/server/etcdserver/api/v3election/v3electionpb/v3election.proto):

```c++
Response campaign(std::string const& name, int64_t lease_id, std::string const& value);
Response proclaim(std::string const& name, int64_t lease_id, std::string const& key,
                  int64_t revision, std::string const& value);
Response leader(std::string const& name);
std::unique_ptr<SyncClient::Observer> observe(std::string const& name);
Response resign(std::string const& name, int64_t lease_id, std::string const& key,
                int64_t revision);
```

`campaign()` blocks until this client becomes the leader. If a gRPC timeout is set, it returns a
timeout error instead once the timeout has passed.

An `Observer` reports leadership changes. Its stream is closed when it's destroyed:

```c++
std::unique_ptr<etcd::SyncClient::Observer> observer = etcd.observe("my-election");
etcd::Response resp = observer->WaitOnce();   // blocks until the next change
observer.reset();                             // stop observing
```

## Cluster members

```c++
etcd::Response members = etcd.list_member();     // members.members(): all members
etcd::Response added = etcd.add_member("http://10.0.0.4:2380", /* is_learner */ false);
uint64_t member_id = added.members().at(0).get_id();   // the member that was added
etcd.remove_member(member_id);
```

## Error codes

`etcd::Response` has:

```c++
int error_code() const;                    // 0 on success
std::string const& error_message() const;
bool is_ok() const;
```

Possible error codes:

```c++
// gRPC status codes
ERROR_GRPC_OK, ERROR_GRPC_CANCELLED, ERROR_GRPC_UNKNOWN, ERROR_GRPC_INVALID_ARGUMENT,
ERROR_GRPC_DEADLINE_EXCEEDED, ERROR_GRPC_NOT_FOUND, ERROR_GRPC_ALREADY_EXISTS,
ERROR_GRPC_PERMISSION_DENIED, ERROR_GRPC_UNAUTHENTICATED, ERROR_GRPC_RESOURCE_EXHAUSTED,
ERROR_GRPC_FAILED_PRECONDITION, ERROR_GRPC_ABORTED, ERROR_GRPC_OUT_OF_RANGE,
ERROR_GRPC_UNIMPLEMENTED, ERROR_GRPC_INTERNAL, ERROR_GRPC_UNAVAILABLE, ERROR_GRPC_DATA_LOSS

// etcd-level errors
ERROR_KEY_NOT_FOUND, ERROR_COMPARE_FAILED, ERROR_KEY_ALREADY_EXISTS, ERROR_ACTION_CANCELLED
```

All are declared in `etcd/v3/action_constants.hpp`, in namespace `etcdv3`. The etcd-level ones are
also available as `etcd::ERROR_KEY_NOT_FOUND` etc.

## License

BSD-3-Clause, see [LICENSE.txt](LICENSE.txt). Based on
[etcd-cpp-apiv3](https://github.com/etcd-cpp-apiv3/etcd-cpp-apiv3) by its authors.
