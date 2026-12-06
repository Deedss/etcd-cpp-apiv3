#ifndef __V3_REQUESTS_HPP__
#define __V3_REQUESTS_HPP__

#include <string>

#include "etcd/v3/action_constants.hpp"

namespace etcdv3 {
namespace detail {
std::string string_plus_one(std::string const& value);
std::string resolve_etcd_endpoints(std::string const& default_endpoints);

// Sets the key range of a Range/DeleteRange/WatchCreate request: `key` alone,
// every key with the prefix `key` (recursive), or [key, range_end).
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
