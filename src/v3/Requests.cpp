#include "v3/Requests.hpp"

#include <cstdint>
#include <cstdlib>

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
