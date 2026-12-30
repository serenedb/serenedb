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

#include "server/function/types/ip_address.hpp"

#include <absl/strings/numbers.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <system_error>

#include "iresearch/utils/string/parse_number.hpp"

static constexpr size_t IPV6_GROUPS = 8;

static bool parse_mask(std::string_view text, uint16_t longest,
                       INET_IPAddress& result) {
  const auto mask = irs::ParseNumber<uint16_t>(text);
  result.mask = mask.value_or(0);
  return mask && *mask <= longest;
}

static uint16_t classful_mask(uint32_t first_octet, size_t octets) {
  uint16_t bits = first_octet >= 240   ? 32
                  : first_octet >= 224 ? 8
                  : first_octet >= 192 ? 24
                  : first_octet >= 128 ? 16
                                       : 8;
  if (bits < octets * 8) {
    bits = (uint16_t)(octets * 8);
  }
  if (bits == 8 && first_octet == 224) {
    bits = 4;
  }
  return bits;
}

static std::optional<INET_IPAddress> parse_ipv4(std::string_view text,
                                                bool classful) {
  const auto* pos = text.data();
  const auto* const end = pos + text.size();
  uint32_t address = 0;
  size_t octets = 0;
  while (true) {
    uint8_t octet;
    const auto parsed = fast_float::from_chars(pos, end, octet);
    if (parsed.ec != std::errc{}) {
      return std::nullopt;
    }
    address = address << 8 | octet;
    pos = parsed.ptr;
    if (++octets == 4 || pos == end || *pos != '.') {
      break;
    }
    ++pos;
  }
  INET_IPAddress result{
    .type = INET_IP_ADDRESS_V4,
    .mask = IPV4_DEFAULT_MASK,
    .address = uint64_t{address} << (8 * (4 - octets)),
  };
  if (pos != end) {
    if (*pos != '/' || !parse_mask({pos + 1, end}, IPV4_DEFAULT_MASK, result) ||
        (!classful && result.mask / 8U > octets)) {
      return std::nullopt;
    }
  } else if (octets < 4) {
    if (!classful) {
      return std::nullopt;
    }
    result.mask = classful_mask(address >> (8 * (octets - 1)), octets);
  }
  return result;
}

static std::optional<INET_IPAddress> parse_ipv6(std::string_view text) {
  INET_IPAddress result{
    .type = INET_IP_ADDRESS_V6,
    .mask = IPV6_DEFAULT_MASK,
    .address = 0,
  };
  if (const auto slash = text.find('/'); slash != std::string_view::npos) {
    if (!parse_mask(text.substr(slash + 1), IPV6_DEFAULT_MASK, result)) {
      return std::nullopt;
    }
    text = text.substr(0, slash);
  }
  const auto* pos = text.data();
  const auto* const end = pos + text.size();
  uint16_t groups[IPV6_GROUPS] = {};
  size_t count = 0;
  std::optional<size_t> gap;
  if (text.starts_with("::")) {
    gap = 0;
    pos += 2;
  }
  while (pos != end) {
    uint16_t group;
    const auto parsed = fast_float::from_chars(pos, end, group, 16);
    if (parsed.ec != std::errc{} || parsed.ptr - pos > 4 ||
        count == IPV6_GROUPS) {
      return std::nullopt;
    }
    if (parsed.ptr != end && *parsed.ptr == '.') {
      const auto ipv4 = parse_ipv4({pos, end}, false);
      if (!ipv4 || count + 2 > IPV6_GROUPS) {
        return std::nullopt;
      }
      groups[count++] = static_cast<uint16_t>(ipv4->address.lower >> 16);
      groups[count++] = static_cast<uint16_t>(ipv4->address.lower);
      break;
    }
    groups[count++] = group;
    pos = parsed.ptr;
    if (pos == end) {
      break;
    }
    if (*pos++ != ':' || pos == end) {
      return std::nullopt;
    }
    if (*pos == ':') {
      if (gap) {
        return std::nullopt;
      }
      gap = count;
      ++pos;
    }
  }
  if (gap ? count == IPV6_GROUPS : count != IPV6_GROUPS) {
    return std::nullopt;
  }
  if (gap) {
    std::rotate(groups + *gap, groups + count, groups + IPV6_GROUPS);
  }
  for (size_t i = 0; i < IPV6_GROUPS; ++i) {
    auto& half =
      i < IPV6_GROUPS / 2 ? result.address.upper : result.address.lower;
    half = half << 16 | groups[i];
  }
  return result;
}

std::optional<INET_IPAddress> ipaddress_from_string(std::string_view text) {
  return text.contains(':') ? parse_ipv6(text) : parse_ipv4(text, false);
}

std::optional<INET_IPAddress> cidr_from_string(std::string_view text) {
  return text.contains(':') ? parse_ipv6(text) : parse_ipv4(text, true);
}

static char* write_mask(uint16_t mask, char* out) {
  *out++ = '/';
  return absl::numbers_internal::FastIntToBuffer(mask, out);
}

static char* write_ipv4(uint32_t address, char* out) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    out = absl::numbers_internal::FastIntToBuffer(address >> shift & 0xFF, out);
    *out++ = '.';
  }
  return out - 1;
}

static char* write_ipv6(duckdb::uhugeint_t address, char* out) {
  uint16_t groups[IPV6_GROUPS];
  size_t zero_start = 0;
  size_t zero_end = 0;
  size_t run = 0;
  for (size_t i = 0; i < IPV6_GROUPS; ++i) {
    const auto half = i < IPV6_GROUPS / 2 ? address.upper : address.lower;
    groups[i] = static_cast<uint16_t>(half >> (48 - 16 * (i % 4)));
    run = groups[i] == 0 ? run + 1 : 0;
    if (run > std::max<size_t>(zero_end - zero_start, 1)) {
      zero_start = i + 1 - run;
      zero_end = i + 1;
    }
  }
  for (size_t i = 0; i < IPV6_GROUPS; ++i) {
    if (i == zero_start && zero_end != 0) {
      *out++ = ':';
      i = zero_end;
      if (i == IPV6_GROUPS) {
        *out++ = ':';
        break;
      }
    }
    if (i != 0) {
      *out++ = ':';
    }
    // Deprecated IPv4 form with all leading zeros, and IPv4-mapped addresses:
    // ::ffff:111.222.33.44
    if (i == 6 && zero_start == 0 &&
        (zero_end == 6 || (zero_end == 5 && groups[5] == 0xffff))) {
      return write_ipv4(static_cast<uint32_t>(address.lower), out);
    }
    for (int shift = groups[i] > 0xFFF  ? 12
                     : groups[i] > 0xFF ? 8
                     : groups[i] > 0xF  ? 4
                                        : 0;
         shift >= 0; shift -= 4) {
      *out++ = "0123456789abcdef"[groups[i] >> shift & 0xF];
    }
  }
  return out;
}

static size_t write_address(const INET_IPAddress& ip, bool always_mask,
                            char* buffer) {
  char* out = buffer;
  uint16_t full_mask;
  switch (ip.type) {
    case INET_IP_ADDRESS_V4:
      out = write_ipv4(static_cast<uint32_t>(ip.address.lower), out);
      full_mask = IPV4_DEFAULT_MASK;
      break;
    case INET_IP_ADDRESS_V6:
      out = write_ipv6(ip.address, out);
      full_mask = IPV6_DEFAULT_MASK;
      break;
    default:
      // Invalid IP address type
      return 0;
  }
  if (always_mask || ip.mask != full_mask) {
    out = write_mask(ip.mask, out);
  }
  return out - buffer;
}

size_t ipaddress_to_string(const INET_IPAddress& ip, char* buffer) {
  return write_address(ip, false, buffer);
}

size_t cidr_to_string(const INET_IPAddress& ip, char* buffer) {
  return write_address(ip, true, buffer);
}
