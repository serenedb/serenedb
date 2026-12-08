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

#include "pg/types/time_zone.h"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <duckdb/common/types/time_zone_names.hpp>
#include <iterator>
#include <string_view>

namespace sdb::pg {
namespace {

constexpr duckdb::TimeZoneAbbreviation kAbbreviations[] = {
#include "pg/catalog/generated/time_zone_abbreviations.gen.inc"
};

bool LessIgnoringCase(std::string_view lhs, std::string_view rhs) {
  return absl::c_lexicographical_compare(lhs, rhs, [](char l, char r) {
    return absl::ascii_toupper(l) < absl::ascii_toupper(r);
  });
}

const duckdb::TimeZoneAbbreviation* FindAbbreviation(std::string_view name) {
  const auto* entry = absl::c_lower_bound(
    kAbbreviations, name,
    [](const duckdb::TimeZoneAbbreviation& abbreviation, std::string_view key) {
      return LessIgnoringCase(abbreviation.name, key);
    });
  if (entry == std::end(kAbbreviations) ||
      LessIgnoringCase(name, entry->name)) {
    return nullptr;
  }
  return entry;
}

}  // namespace

void RegisterTimeZoneAbbreviations() {
  duckdb::TimeZoneNames::abbreviations = FindAbbreviation;
}

}  // namespace sdb::pg
