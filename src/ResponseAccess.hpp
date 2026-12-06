#ifndef __ETCD_RESPONSE_ACCESS_HPP__
#define __ETCD_RESPONSE_ACCESS_HPP__

#include <chrono>
#include <string>

#include "etcd/Response.hpp"
#include "v3/V3Response.hpp"

namespace etcd {
namespace detail {

// Builds and amends Responses inside the library, whose constructors and
// fields aren't public.
struct ResponseAccess {
  static Response from(etcdv3::V3Response const& response,
                       std::chrono::microseconds duration) {
    return Response(response, duration);
  }

  static Response error(int code, std::string const& message) {
    return Response(code, message);
  }

  // e.g. the lease that a lock() created for the lock
  static void set_lease(Response& response, int64_t lease) {
    response._value.leaseId = lease;
  }
};

}  // namespace detail
}  // namespace etcd

#endif
