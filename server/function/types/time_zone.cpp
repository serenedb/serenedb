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
#include <absl/strings/ascii.h>

#include <iterator>
#include <string_view>

namespace irs::pg {
namespace {

constexpr ConfiguredAbbreviation kAbbreviations[] = {
#include "server/catalog/types/generated/time_zone_abbreviations.gen.inc"
};

bool LessIgnoringCase(std::string_view lhs, std::string_view rhs) {
  return absl::c_lexicographical_compare(lhs, rhs, [](char l, char r) {
    return absl::ascii_toupper(l) < absl::ascii_toupper(r);
  });
}

const duckdb::TimeZoneAbbreviation* FindAbbreviation(std::string_view name) {
  const auto* entry = absl::c_lower_bound(
    kAbbreviations, name,
    [](const ConfiguredAbbreviation& configured, std::string_view key) {
      return LessIgnoringCase(configured.abbreviation.name, key);
    });
  if (entry == std::end(kAbbreviations) ||
      LessIgnoringCase(name, entry->abbreviation.name)) {
    return nullptr;
  }
  return &entry->abbreviation;
}

}  // namespace

std::span<const ConfiguredAbbreviation> TimeZoneAbbreviations() {
  return kAbbreviations;
}

void RegisterTimeZoneAbbreviations() {
  duckdb::TimeZoneNames::abbreviations = FindAbbreviation;
}

}  // namespace irs::pg
