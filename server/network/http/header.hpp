////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <optional>
#include <string_view>
#include <system_error>

namespace sdb::network {

enum class HttpHeader : uint8_t {
  Unknown,
  Host,
  ContentType,
  ContentLength,
  Connection,
  TransferEncoding,
  ContentEncoding,
  AcceptEncoding,
  Accept,
  Expect,
  UserAgent,
  Authorization,
  Location,
  Date,
  Server,
  CacheControl,
  ETag,
  Origin,
  RunAsUser,
};

// Indexed by HttpHeader value (Unknown -> ""); single source of truth for both
// directions. Order MUST match the enum above.
inline constexpr std::string_view kHttpHeaderName[] = {
  "",                        // Unknown
  "host",                    // Host
  "content-type",            // ContentType
  "content-length",          // ContentLength
  "connection",              // Connection
  "transfer-encoding",       // TransferEncoding
  "content-encoding",        // ContentEncoding
  "accept-encoding",         // AcceptEncoding
  "accept",                  // Accept
  "expect",                  // Expect
  "user-agent",              // UserAgent
  "authorization",           // Authorization
  "location",                // Location
  "date",                    // Date
  "server",                  // Server
  "cache-control",           // CacheControl
  "etag",                    // ETag
  "origin",                  // Origin
  "es-security-runas-user",  // RunAsUser
};

inline constexpr std::size_t kHeaderKeyLengths = 32;

constexpr std::size_t HeaderKey(std::string_view name) noexcept {
  return name.size() * 32 + (static_cast<unsigned char>(name.front()) & 31);
}

inline constexpr auto kHeaderByKey = [] {
  std::array<HttpHeader, kHeaderKeyLengths * 32> table{};
  for (std::size_t i = 1; i < std::size(kHttpHeaderName); ++i) {
    table[HeaderKey(kHttpHeaderName[i])] = static_cast<HttpHeader>(i);
  }
  return table;
}();

static_assert([] {
  for (std::size_t i = 1; i < std::size(kHttpHeaderName); ++i) {
    if (kHeaderByKey[HeaderKey(kHttpHeaderName[i])] !=
        static_cast<HttpHeader>(i)) {
      return false;
    }
  }
  return true;
}());

template<typename Visit>
void ForEachDirective(std::string_view header, Visit&& visit) {
  for (const std::string_view directive : absl::StrSplit(header, ',')) {
    const auto equals = directive.find('=');
    auto value = equals == std::string_view::npos
                   ? std::string_view{}
                   : absl::StripAsciiWhitespace(directive.substr(equals + 1));
    if (value.size() > 1 && value.front() == '"' && value.back() == '"') {
      value = value.substr(1, value.size() - 2);
    }
    visit(absl::StripAsciiWhitespace(directive.substr(0, equals)), value);
  }
}

inline std::optional<uint32_t> DeltaSeconds(std::string_view text) noexcept {
  constexpr auto kLongest = uint32_t{1} << 31;
  uint32_t seconds = 0;
  const auto* const end = text.data() + text.size();
  const auto [last, ec] = fast_float::from_chars(text.data(), end, seconds);
  if (ec == std::errc::result_out_of_range && last == end) {
    return kLongest;
  }
  if (ec != std::errc{} || last != end) {
    return std::nullopt;
  }
  return std::min(seconds, kLongest);
}

inline std::string_view HeaderName(HttpHeader header) noexcept {
  return kHttpHeaderName[static_cast<std::uint8_t>(header)];
}

inline HttpHeader InternHeader(std::string_view name) noexcept {
  if (name.empty() || name.size() >= kHeaderKeyLengths) {
    return HttpHeader::Unknown;
  }
  const auto header = kHeaderByKey[HeaderKey(name)];
  return absl::EqualsIgnoreCase(name, HeaderName(header)) ? header
                                                          : HttpHeader::Unknown;
}

}  // namespace sdb::network
