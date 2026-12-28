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

#include "server/function/types/time_zone.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <iterator>
#include <string_view>

namespace irs::pg {
namespace {

constexpr ConfiguredAbbreviation kAbbreviations[] = {
#include "server/catalog/types/generated/time_zone_abbreviations.gen.inc"
};

constexpr uint64_t KeyOf(std::string_view name) {
  uint64_t key = 0;
  for (const char c : name) {
    key = key << 8 | static_cast<uint8_t>(c >= 'a' && c <= 'z' ? c ^ 0x20 : c);
  }
  return key << 8 * (sizeof(key) - name.size());
}

constexpr auto kKeys = [] {
  std::array<uint64_t, std::size(kAbbreviations)> keys;
  for (size_t i = 0; i < keys.size(); ++i) {
    keys[i] = KeyOf(kAbbreviations[i].abbreviation.name);
  }
  return keys;
}();
static_assert(std::is_sorted(kKeys.begin(), kKeys.end()));

const duckdb::TimeZoneAbbreviation* FindAbbreviation(std::string_view name) {
  if (name.empty() || name.size() > sizeof(uint64_t)) {
    return nullptr;
  }
  const auto key = KeyOf(name);
  const auto it = absl::c_lower_bound(kKeys, key);
  return it != kKeys.end() && *it == key
           ? &kAbbreviations[it - kKeys.begin()].abbreviation
           : nullptr;
}

}  // namespace

std::span<const ConfiguredAbbreviation> TimeZoneAbbreviations() {
  return kAbbreviations;
}

void RegisterTimeZoneAbbreviations() {
  duckdb::TimeZoneNames::abbreviations = FindAbbreviation;
}

}  // namespace irs::pg
