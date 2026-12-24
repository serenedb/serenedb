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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/types.hpp"

namespace duckdb {

enum class NameCase : uint8_t {
  Exact,
  Any,
};

struct NameMatch {
  explicit operator bool() const noexcept { return found; }

  std::string_view name;
  size_t position = 0;
  bool found = false;
  bool is_ambiguous = false;
};

inline bool HasCapital(std::string_view name) noexcept {
  return absl::c_any_of(name, absl::ascii_isupper);
}

inline NameCase CaseOf(std::string_view written) noexcept {
  return HasCapital(written) ? NameCase::Exact : NameCase::Any;
}

template<typename Names, typename NameOf = std::identity>
NameMatch FindName(const Names& names, std::string_view written,
                   NameCase name_case, NameOf name_of = {}) {
  NameMatch match;
  bool is_lower = false;
  size_t position = 0;
  for (const auto& each : names) {
    const std::string_view name = std::invoke(name_of, each);
    if (name == written) {
      return {.name = name, .position = position, .found = true};
    }
    if (name_case == NameCase::Any && !is_lower && name != match.name &&
        absl::EqualsIgnoreCase(name, written)) {
      is_lower = !HasCapital(name);
      const bool fits = is_lower || match.name.empty();
      match = {
        .name = name,
        .position = position,
        .found = fits,
        .is_ambiguous = !fits,
      };
    }
    ++position;
  }
  return match;
}

[[noreturn]] void ThrowAmbiguousName(std::string_view written,
                                     QueryLocation location = {});

template<typename Names, typename NameOf = std::identity>
NameMatch FindListed(const Names& names, std::string_view written,
                     NameOf name_of = {}) {
  const auto match = FindName(names, written, CaseOf(written), name_of);
  if (match.is_ambiguous) {
    ThrowAmbiguousName(written);
  }
  return match;
}

NameMatch FindField(const LogicalType& type, std::string_view written,
                    NameCase name_case);

std::vector<optional_idx> MatchFields(const LogicalType& known,
                                      const LogicalType& type);

class NameIndex final {
 public:
  NameIndex() = default;
  explicit NameIndex(std::span<const Identifier> names);

  void Reserve(size_t count) { _positions.reserve(count); }
  bool Add(const Identifier& name, size_t position);
  void Set(const Identifier& name, size_t position);

  bool Contains(std::string_view name) const {
    return _positions.contains(name);
  }
  NameMatch Find(std::string_view written, NameCase name_case) const;
  NameMatch FindListed(std::string_view written) const;
  std::vector<NameMatch> Match(std::span<const std::string_view> names) const;

 private:
  void AddFolded(const Identifier& name);

  identifier_map_t<size_t> _positions;
  identifier_map_t<Identifier> _folded;
};

std::vector<Identifier> SpellLike(std::span<const Identifier> known,
                                  std::vector<Identifier> names);

}  // namespace duckdb
