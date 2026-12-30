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

#include <absl/strings/str_cat.h>

#include <array>
#include <charconv>
#include <stdexcept>
#include <string>
#include <string_view>

#include "iresearch/utils/debug/assert.hpp"

static const int32_t HEX_BITSIZE = 4;
static const int32_t MAX_QUIBBLE_DIGITS = 4;
static const size_t QUIBBLES_PER_HALF = 4;
static const uint64_t IPV4_NETWORK_MASK = 0xffffffff;
static const duckdb::uhugeint_t IPV6_NETWORK_MASK = {0xffffffffffffffff,
                                                     0xffffffffffffffff};

static const size_t IPV6_QUIBBLE_BITS = 16;

#define INET_IPV6_NUM_QUIBBLE (8)

// Helper functions
static int is_hex_char(char c) {
  return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') ||
         (c >= 'A' && c <= 'F');
}

static int is_digit_char(char c) { return c >= '0' && c <= '9'; }

static int hex_char_to_value(char c) {
  if (c >= '0' && c <= '9') {
    return c - '0';
  }
  if (c >= 'a' && c <= 'f') {
    return c - 'a' + 10;
  }
  if (c >= 'A' && c <= 'F') {
    return c - 'A' + 10;
  }
  return 0;
}

static int try_cast_string_to_uint8(const char* str, size_t len,
                                    uint8_t* result) {
  if (len == 0) {
    return 0;
  }

  uint32_t value = 0;
  for (size_t i = 0; i < len; i++) {
    if (!is_digit_char(str[i])) {
      return 0;
    }
    value = value * 10 + (str[i] - '0');
  }

  if (value > 255) {
    return 0;
  }
  *result = (uint8_t)value;
  return 1;
}

static void parse_quibble(uint16_t* result, const char* buf, size_t len) {
  *result = 0;
  for (size_t c = 0; c < len; c++) {
    *result = (*result << HEX_BITSIZE) + hex_char_to_value(buf[c]);
  }
}

static size_t quibble_half_address_bit_shift(size_t quibble, int* is_upper) {
  size_t this_offset = quibble % QUIBBLES_PER_HALF;
  size_t quibble_shift = (QUIBBLES_PER_HALF - 1) - this_offset;
  *is_upper = quibble < QUIBBLES_PER_HALF;
  return quibble_shift * IPV6_QUIBBLE_BITS;
}

static INET_IPAddress parse_ipv4(const char* data, size_t size) {
  size_t c = 0;
  size_t number_count = 0;
  uint32_t address = 0;
  size_t start = 0;

  INET_IPAddress result;

  result.type = INET_IP_ADDRESS_V4;

parse_number:

  start = c;

  while (c < size && data[c] >= '0' && data[c] <= '9') {
    c++;
  }
  if (start == c) {
    throw std::runtime_error("Expected a number");
  }
  uint8_t number;
  if (!try_cast_string_to_uint8(data + start, c - start, &number)) {
    throw std::runtime_error("Expected a number between 0 and 255");
  }

  address <<= 8;
  address += number;
  number_count++;
  result.address.upper = 0;
  result.address.lower = address;
  if (number_count == 4) {
    goto parse_mask;
  } else {
    goto parse_dot;
  }
parse_dot:
  if (c == size || data[c] != '.') {
    throw std::runtime_error("Expected a dot");
  }
  c++;
  goto parse_number;
parse_mask:
  if (c == size) {
    // no mask, set to default
    result.mask = IPV4_DEFAULT_MASK;
    return result;
  }
  if (data[c] != '/') {
    throw std::runtime_error("Expected a slash");
  }
  c++;
  start = c;
  while (c < size && data[c] >= '0' && data[c] <= '9') {
    c++;
  }
  uint8_t mask;
  if (!try_cast_string_to_uint8(data + start, c - start, &mask)) {
    throw std::runtime_error("Expected a number between 0 and 32");
  }
  if (mask > 32) {
    throw std::runtime_error("Expected a number between 0 and 32");
  }
  result.mask = mask;
  return result;
}

static INET_IPAddress parse_ipv6(const char* data, size_t size) {
  size_t c = 0;
  int parsed_quibble_count = 0;
  uint16_t quibbles[INET_IPV6_NUM_QUIBBLE] = {};
  int first_quibble_count = -1;

  INET_IPAddress result;

  result.type = INET_IP_ADDRESS_V6;
  result.mask = IPV6_DEFAULT_MASK;

  while (c < size && parsed_quibble_count < INET_IPV6_NUM_QUIBBLE) {
    size_t start = c;
    while (c < size && is_hex_char(data[c])) {
      c++;
    }
    size_t len = c - start;

    if (len > MAX_QUIBBLE_DIGITS) {
      throw std::runtime_error("Expected 4 or fewer hex digits");
    }

    if (c < size && data[c] == '.') {
      // IPv4 dotted decimal form
      c = start;
      while (c < size && (is_digit_char(data[c]) || data[c] == '.')) {
        c++;
      }

      if (c < size && data[c] != '/') {
        throw std::runtime_error(
          "IPv4 format can only be used for the final 2 quibbles.");
      }
      if (parsed_quibble_count + 2 > INET_IPV6_NUM_QUIBBLE) {
        throw std::runtime_error(
          "IPv4 format can only be used for the final 2 quibbles.");
      }

      auto ipv4 = parse_ipv4(data + start, c - start);

      quibbles[parsed_quibble_count++] =
        ipv4.address.lower >> IPV6_QUIBBLE_BITS;
      quibbles[parsed_quibble_count++] = ipv4.address.lower & 0xffff;
      continue;
    }

    if (c < size && data[c] != ':' && data[c] != '/') {
      throw std::runtime_error("Unexpected character found");
    }

    if (len > 0) {
      parse_quibble(&quibbles[parsed_quibble_count++], data + start, len);
    }

    // Check for double colon
    if (c + 1 < size && data[c] == ':' && data[c + 1] == ':') {
      if (first_quibble_count != -1) {
        throw std::runtime_error("Encountered more than one double-colon");
      }
      if (c + 2 < size && data[c + 2] == ':') {
        throw std::runtime_error(
          "Encountered more than two consecutive colons");
      }

      first_quibble_count = parsed_quibble_count;
      c++;
    }

    // Parse mask
    if (c < size && data[c] == '/') {
      start = ++c;
      while (c < size && is_digit_char(data[c])) {
        c++;
      }

      uint8_t mask;
      if (!try_cast_string_to_uint8(data + start, c - start, &mask)) {
        throw std::runtime_error("Expected a number between 0 and 128");
      }
      if (mask > IPV6_DEFAULT_MASK) {
        throw std::runtime_error("Expected a number between 0 and 128");
      }

      result.mask = mask;
      break;
    }
    c++;
  }

  if (parsed_quibble_count < INET_IPV6_NUM_QUIBBLE &&
      first_quibble_count == -1) {
    throw std::runtime_error("Expected 8 sets of 4 hex digits.");
  }

  if (c < size) {
    throw std::runtime_error("Unexpected extra characters");
  }

  result.address.upper = 0;
  result.address.lower = 0;

  size_t output_idx = 0;
  for (int parsed_idx = 0; parsed_idx < parsed_quibble_count;
       parsed_idx++, output_idx++) {
    if (parsed_idx == first_quibble_count) {
      int missing_quibbles = INET_IPV6_NUM_QUIBBLE - parsed_quibble_count;
      if (missing_quibbles == 0) {
        throw std::runtime_error("Invalid double-colon, too many hex digits.");
      }
      output_idx += missing_quibbles;
    }

    int is_upper;
    size_t bitshift = quibble_half_address_bit_shift(output_idx, &is_upper);
    if (is_upper) {
      result.address.upper |= (uint64_t)quibbles[parsed_idx] << bitshift;
    } else {
      result.address.lower |= (uint64_t)quibbles[parsed_idx] << bitshift;
    }
  }

  return result;
}

INET_IPAddress ipaddress_from_string(const char* data, size_t size) {
  size_t c = 0;

  // Detect IPv4 vs IPv6
  while (c < size && is_hex_char(data[c])) {
    c++;
  }

  if (c == size) {
    throw std::runtime_error("Expected an IP address");
  }

  if (data[c] == ':') {
    return parse_ipv6(data, size);
  }

  if (c == 0) {
    throw std::runtime_error("Expected a number");
  }

  if (data[c] == '.') {
    return parse_ipv4(data, size);
  }
  throw std::runtime_error("Expected an IP address");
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

INET_IPAddress cidr_from_string(const char* data, size_t size) {
  const std::string_view text(data, size);
  const size_t slash = text.find('/');
  const auto address = text.substr(0, slash);
  size_t octets = 1;
  for (char ch : address) {
    if (ch == ':') {
      return ipaddress_from_string(data, size);
    }
    octets += ch == '.';
  }
  if (address.empty() || octets >= 4) {
    return ipaddress_from_string(data, size);
  }
  const auto missing_octets =
    std::string_view(".0.0.0").substr(0, 2 * (4 - octets));
  if (slash != std::string_view::npos) {
    const auto expanded =
      absl::StrCat(address, missing_octets, text.substr(slash));
    return ipaddress_from_string(expanded.data(), expanded.size());
  }
  uint32_t first_octet = 0;
  for (size_t i = 0; i < address.size() && address[i] != '.'; i++) {
    if (!is_digit_char(address[i]) || first_octet > 255) {
      return ipaddress_from_string(data, size);
    }
    first_octet = first_octet * 10 + (uint32_t)(address[i] - '0');
  }
  const auto expanded = absl::StrCat(address, missing_octets, "/",
                                     classful_mask(first_octet, octets));
  return ipaddress_from_string(expanded.data(), expanded.size());
}

namespace irs::pg {
namespace {

char* WriteIPv4(uint32_t address, char* out) {
  for (int32_t shift = 24; shift >= 0; shift -= 8) {
    if (shift != 24) {
      *out++ = '.';
    }
    out =
      std::to_chars(out, out + 3, static_cast<uint8_t>(address >> shift)).ptr;
  }
  return out;
}

char* WriteIPv6(const duckdb::uhugeint_t& address, char* out) {
  std::array<uint16_t, INET_IPV6_NUM_QUIBBLE> words;
  size_t zero_start = words.size();
  size_t zero_length = 1;
  size_t run = 0;
  for (size_t i = 0; i < words.size(); ++i) {
    int32_t upper = 0;
    const auto shift = quibble_half_address_bit_shift(i, &upper);
    words[i] =
      static_cast<uint16_t>((upper ? address.upper : address.lower) >> shift);
    run = words[i] == 0 ? run + 1 : 0;
    if (run > zero_length) {
      zero_start = i + 1 - run;
      zero_length = run;
    }
  }
  for (size_t i = 0; i < words.size(); ++i) {
    if (i == zero_start) {
      *out++ = ':';
      i += zero_length - 1;
      if (i + 1 == words.size()) {
        *out++ = ':';
      }
      continue;
    }
    if (i != 0) {
      *out++ = ':';
    }
    if (i == 6 && zero_start == 0 &&
        (zero_length == 6 || (zero_length == 5 && words[5] == 0xffff))) {
      return WriteIPv4(static_cast<uint32_t>(address.lower), out);
    }
    out = std::to_chars(out, out + 4, words[i], 16).ptr;
  }
  return out;
}

}  // namespace

size_t WriteInet(const INET_IPAddress& ip, char* buffer, InetMask mask) {
  const bool v4 = ip.type == INET_IP_ADDRESS_V4;
  const auto full_mask = v4 ? IPV4_DEFAULT_MASK : IPV6_DEFAULT_MASK;
  SDB_ASSERT(v4 || ip.type == INET_IP_ADDRESS_V6);
  SDB_ASSERT(ip.mask <= full_mask);
  auto* out = v4 ? WriteIPv4(static_cast<uint32_t>(ip.address.lower), buffer)
                 : WriteIPv6(ip.address, buffer);
  if (mask == InetMask::kAlways ||
      (mask == InetMask::kIfShort && ip.mask != full_mask)) {
    *out++ = '/';
    out = std::to_chars(out, out + 3, static_cast<uint8_t>(ip.mask)).ptr;
  }
  return out - buffer;
}

}  // namespace irs::pg

bool ipaddress_has_host_bits(const INET_IPAddress* ip) {
  const duckdb::uhugeint_t host = ipaddress_host_mask(ip);
  return ((ip->address.upper & host.upper) |
          (ip->address.lower & host.lower)) != 0;
}

INET_IPAddress ipaddress_netmask(const INET_IPAddress* ip) {
  const duckdb::uhugeint_t mask = ip->type == INET_IP_ADDRESS_V4
                                    ? duckdb::uhugeint_t(IPV4_NETWORK_MASK)
                                    : IPV6_NETWORK_MASK;
  const duckdb::uhugeint_t netmask =
    mask ^ (mask >> duckdb::uhugeint_t(ip->mask));

  INET_IPAddress result;
  result.type = ip->type;
  result.address = netmask;
  result.mask = ip->mask;
  return result;
}

INET_IPAddress ipaddress_network(const INET_IPAddress* ip) {
  INET_IPAddress netmask = ipaddress_netmask(ip);
  INET_IPAddress result = {};
  result.type = ip->type;
  result.mask = ip->mask;
  result.address.upper = ip->address.upper & netmask.address.upper;
  result.address.lower = ip->address.lower & netmask.address.lower;
  return result;
}

INET_IPAddress ipaddress_broadcast(const INET_IPAddress* ip) {
  INET_IPAddress network = ipaddress_network(ip);
  INET_IPAddress netmask = ipaddress_netmask(ip);
  const duckdb::uhugeint_t full_mask = ip->type == INET_IP_ADDRESS_V4
                                         ? duckdb::uhugeint_t(IPV4_NETWORK_MASK)
                                         : IPV6_NETWORK_MASK;
  const duckdb::uhugeint_t host_mask = full_mask ^ netmask.address;
  INET_IPAddress result = {};
  result.type = ip->type;
  result.mask = ip->mask;
  result.address.upper = network.address.upper | host_mask.upper;
  result.address.lower = network.address.lower | host_mask.lower;
  return result;
}
