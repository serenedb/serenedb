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

#include "iresearch/common/name_lookup.hpp"

#include <string>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {

NameMatch FindField(const LogicalType& type, std::string_view written,
                    NameCase name_case) {
  if (type.id() != LogicalTypeId::STRUCT && type.id() != LogicalTypeId::UNION) {
    return {};
  }
  return FindName(StructType::GetChildTypes(type), written, name_case,
                  [](const auto& field) -> std::string_view {
                    return field.first;
                  });
}

std::vector<optional_idx> MatchFields(const LogicalType& known,
                                      const LogicalType& type) {
  const auto& known_fields = StructType::GetChildTypes(known);
  const auto& fields = StructType::GetChildTypes(type);
  std::vector<optional_idx> positions;
  positions.reserve(fields.size());
  if (StructType::IsUnnamed(known) || StructType::IsUnnamed(type)) {
    for (size_t i = 0; i < fields.size(); ++i) {
      positions.push_back(i < known_fields.size() ? optional_idx{i}
                                                  : optional_idx{});
    }
    return positions;
  }
  NameIndex index;
  index.Reserve(known_fields.size());
  for (size_t i = 0; i < known_fields.size(); ++i) {
    index.Add(known_fields[i].first, i);
  }
  std::vector<std::string_view> names;
  names.reserve(fields.size());
  for (const auto& field : fields) {
    names.push_back(field.first);
  }
  for (const auto& match : index.Match(names)) {
    positions.push_back(match ? optional_idx{match.position} : optional_idx{});
  }
  return positions;
}

NameIndex::NameIndex(std::span<const Identifier> names) {
  Reserve(names.size());
  for (size_t i = 0; i < names.size(); ++i) {
    Add(names[i], i);
  }
}

bool NameIndex::Add(const Identifier& name, size_t position) {
  if (!_positions.try_emplace(name, position).second) {
    return false;
  }
  AddFolded(name);
  return true;
}

void NameIndex::Set(const Identifier& name, size_t position) {
  if (const auto [known, is_new] = _positions.try_emplace(name, position);
      !is_new) {
    known->second = position;
    return;
  }
  AddFolded(name);
}

void NameIndex::AddFolded(const Identifier& name) {
  if (!HasCapital(name)) {
    return;
  }
  const auto [known, is_new] =
    _folded.try_emplace(Identifier{absl::AsciiStrToLower(name)}, name);
  if (!is_new) {
    known->second.clear();
  }
}

NameMatch NameIndex::Find(std::string_view written, NameCase name_case) const {
  const auto exact = [&](std::string_view name) -> NameMatch {
    const auto known = _positions.find(name);
    if (known == _positions.end()) {
      return {};
    }
    return {.name = known->first, .position = known->second, .found = true};
  };
  auto match = exact(written);
  if (match || name_case == NameCase::Exact) {
    return match;
  }
  std::string lowered;
  if (HasCapital(written)) {
    lowered = absl::AsciiStrToLower(written);
    written = lowered;
    match = exact(written);
  }
  if (match || _folded.empty()) {
    return match;
  }
  const auto folded = _folded.find(written);
  if (folded == _folded.end()) {
    return {};
  }
  if (folded->second.empty()) {
    return {.is_ambiguous = true};
  }
  return exact(folded->second);
}

NameMatch NameIndex::FindListed(std::string_view written) const {
  const auto match = Find(written, CaseOf(written));
  if (match.is_ambiguous) {
    ThrowAmbiguousName(written);
  }
  return match;
}

std::vector<NameMatch> NameIndex::Match(
  std::span<const std::string_view> names) const {
  std::vector<NameMatch> matches;
  matches.reserve(names.size());
  irs::containers::FlatHashMap<std::string, size_t> spellings;
  for (const auto name : names) {
    if (!matches.emplace_back(Find(name, NameCase::Exact))) {
      ++spellings[absl::AsciiStrToLower(name)];
    }
  }
  if (spellings.empty()) {
    return matches;
  }
  irs::containers::FlatHashSet<size_t> taken;
  for (const auto& match : matches) {
    if (match) {
      taken.insert(match.position);
    }
  }
  for (size_t i = 0; i < names.size(); ++i) {
    if (matches[i] || (HasCapital(names[i]) &&
                       spellings[absl::AsciiStrToLower(names[i])] != 1)) {
      continue;
    }
    const auto match = Find(names[i], NameCase::Any);
    if (match && !taken.contains(match.position)) {
      matches[i] = match;
    }
  }
  return matches;
}

std::vector<Identifier> SpellLike(std::span<const Identifier> known,
                                  std::vector<Identifier> names) {
  if (known.empty()) {
    return names;
  }
  const NameIndex index{known};
  const auto matches =
    index.Match(std::vector<std::string_view>{names.begin(), names.end()});
  for (size_t i = 0; i < names.size(); ++i) {
    if (matches[i] && names[i] != matches[i].name) {
      names[i] = known[matches[i].position];
    }
  }
  return names;
}

void ThrowAmbiguousName(std::string_view written, QueryLocation location) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_COLUMN),
                  ERR_MSG("column reference \"", written, "\" is ambiguous"),
                  ERR_HINT("Several names differ only in case. Write the one "
                           "you mean with quotes."),
                  CURSOR_POS(location.CursorPosition()));
}

}  // namespace duckdb
