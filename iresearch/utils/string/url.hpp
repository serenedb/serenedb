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

#include <absl/strings/charset.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

namespace irs::url {

inline constexpr auto kUnreserved =
  absl::CharSet::AsciiAlphanumerics() | absl::CharSet("-._~");
inline constexpr auto kPathBytes = kUnreserved | absl::CharSet::Char('/');

size_t EncodedSize(std::string_view text, const absl::CharSet& plain) noexcept;
char* Encode(std::string_view text, const absl::CharSet& plain,
             char* out) noexcept;
void AppendEncoded(std::string& out, std::string_view text,
                   const absl::CharSet& plain = kUnreserved);
void AppendParameter(std::string& out, std::string_view name,
                     std::string_view value);

char* Decode(std::string_view text, bool plus_is_space, char* out) noexcept;
std::string_view AppendDecoded(std::string& out, std::string_view text,
                               bool plus_is_space);
std::string Decoded(std::string_view text);

struct Parts {
  std::string_view scheme;
  std::optional<std::string_view> user_info;
  std::string_view authority;
  std::string_view target;

  std::string_view Path() const noexcept {
    return target.substr(0, target.find('?'));
  }
  std::string_view Query() const noexcept {
    return target.substr(std::min(Path().size() + 1, target.size()));
  }
};

struct Host {
  std::string_view name;
  std::optional<std::string_view> port;
  bool bracketed = false;

  bool IsBareIpv6() const noexcept { return !bracketed && name.contains(':'); }
};

Parts Split(std::string_view url) noexcept;
std::optional<Host> SplitHost(std::string_view authority) noexcept;

constexpr std::string_view WithoutSlashes(std::string_view text) noexcept {
  return text.substr(0, text.find_last_not_of('/') + 1);
}

template<typename Visit>
void ForEachParameter(std::string_view query, Visit&& visit) {
  for (const std::string_view pair :
       absl::StrSplit(query, '&', absl::SkipEmpty())) {
    const auto equals = pair.find('=');
    visit(pair.substr(0, equals), equals == std::string_view::npos
                                    ? std::nullopt
                                    : std::optional{pair.substr(equals + 1)});
  }
}

}  // namespace irs::url
