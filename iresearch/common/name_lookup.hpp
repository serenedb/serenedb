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
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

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

template<typename Names, typename NameOf = std::identity>
NameMatch FindName(const Names& names, std::string_view written,
                   NameOf name_of = {}) {
  NameMatch match;
  size_t position = 0;
  for (const auto& each : names) {
    const std::string_view name = std::invoke(name_of, each);
    if (name == written) {
      return {.name = name, .position = position, .found = true};
    }
    if (name != match.name && absl::EqualsIgnoreCase(name, written)) {
      const bool is_only = match.name.empty();
      match = {
        .name = name,
        .position = position,
        .found = is_only,
        .is_ambiguous = !is_only,
      };
    }
    ++position;
  }
  return match;
}

[[noreturn]] void ThrowAmbiguousName(std::string_view written,
                                     QueryLocation location = {});
[[noreturn]] void ThrowListedTwice(std::string_view column,
                                   std::string_view option);
[[noreturn]] void ThrowTwoMeanings(std::string_view written,
                                   std::string_view nearer,
                                   QueryLocation location);

template<typename Names, typename NameOf = std::identity>
NameMatch FindListed(const Names& names, std::string_view written,
                     NameOf name_of = {}) {
  const auto match = FindName(names, written, name_of);
  if (match.is_ambiguous) {
    ThrowAmbiguousName(written);
  }
  return match;
}

NameMatch FindField(const LogicalType& type, std::string_view written);

bool EndsWithIgnoringCase(const QualifiedName& name,
                          const QualifiedNameView& written);

std::vector<optional_idx> MatchFields(const LogicalType& known,
                                      const LogicalType& type);

template<typename Is>
idx_t FindNext(size_t count, size_t& next, const Is& is) {
  for (auto left = count; left != 0; --left) {
    const auto position = next;
    next = position + 1 == count ? 0 : position + 1;
    if (is(position)) {
      return position;
    }
  }
  return DConstants::INVALID_INDEX;
}

std::vector<idx_t> MatchNames(std::span<const std::string_view> wanted,
                              std::span<const std::string_view> names);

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
  NameMatch FindExactly(std::string_view written) const;
  NameMatch Find(std::string_view written) const;
  NameMatch FindListed(std::string_view written) const;
  std::vector<NameMatch> Match(std::span<const std::string_view> names) const;

 private:
  template<typename T>
  using ByName =
    irs::containers::FlatHashMap<Identifier, T, IdentifierHashFunction,
                                 IdentifierEquality>;

  void AddFolded(const Identifier& name);

  ByName<size_t> _positions;
  ByName<Identifier> _folded;
};

std::vector<Identifier> SpellLike(std::span<const Identifier> known,
                                  std::vector<Identifier> names);

}  // namespace duckdb
