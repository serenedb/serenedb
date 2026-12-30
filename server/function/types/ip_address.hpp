////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

#include <optional>

#include "iresearch/types/uhugeint_t.hpp"

// Constants
static constexpr uint16_t IPV4_DEFAULT_MASK = 32;
static constexpr uint16_t IPV6_DEFAULT_MASK = 128;
static constexpr uint16_t IPV6_HALF_MASK = IPV6_DEFAULT_MASK / 2;
static constexpr size_t INET_MAX_LENGTH =
  sizeof("ffff:ffff:ffff:ffff:ffff:ffff:255.255.255.255/128") - 1;

// Enum for IP address type
enum INET_IPAddressType {
  INET_IP_ADDRESS_INVALID = 0,
  INET_IP_ADDRESS_V4 = 1,
  INET_IP_ADDRESS_V6 = 2,
};

// IPAddress struct
struct INET_IPAddress {
  INET_IPAddressType type;
  duckdb::uhugeint_t address;
  uint16_t mask;
};

std::optional<INET_IPAddress> ipaddress_from_string(std::string_view text);
std::optional<INET_IPAddress> cidr_from_string(std::string_view text);

// Returns length of string written to buffer, up to INET_MAX_LENGTH.
size_t ipaddress_to_string(const INET_IPAddress& ip, char* buffer);
size_t cidr_to_string(const INET_IPAddress& ip, char* buffer);

inline duckdb::uhugeint_t ipaddress_host_mask(uint8_t type, uint16_t mask) {
  const uint64_t all = ~uint64_t(0);
  duckdb::uhugeint_t host;
  if (type == INET_IP_ADDRESS_V4) {
    host.upper = 0;
    host.lower = mask >= IPV4_DEFAULT_MASK ? 0 : UINT32_MAX >> mask;
    return host;
  }
  host.upper = mask >= IPV6_HALF_MASK ? 0 : all >> mask;
  host.lower = mask >= IPV6_DEFAULT_MASK ? 0
               : mask <= IPV6_HALF_MASK  ? all
                                         : all >> (mask - IPV6_HALF_MASK);
  return host;
}

inline bool ipaddress_has_host_bits(const INET_IPAddress& ip) {
  return bool(ip.address & ipaddress_host_mask(ip.type, ip.mask));
}
