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

#include "iresearch/common/sorting/key_vectors.hpp"

#include "iresearch/utils/assert.hpp"

namespace irs {
namespace {

std::vector<KeyVectors::Column> ColumnsOf(
  std::span<const duckdb::LogicalType> types,
  std::span<const duckdb::OrderModifiers> modifiers,
  std::span<const KeyRange> ranges) {
  std::vector<KeyVectors::Column> columns(types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    SDB_ASSERT(!IsEncodedKey(types[i]));
    auto& column = columns[i];
    column.type = types[i].InternalType();
    column.flip = FlipOf(modifiers[i]);
    column.null_words = {ranges[i].words[0].least, ranges[i].words[1].least};
    column.nulls_first = NullsFirst(modifiers[i]);
  }
  return columns;
}

KeyVectors::Plan PlanOf(std::span<const KeyVectors::Column> columns,
                        std::span<const duckdb::OrderModifiers> modifiers,
                        std::span<const KeyRange> ranges) {
  using Values = KeyVectors::Values;
  std::vector<ordering::KeyPart<Values::Source>> parts;
  for (uint32_t i = 0; i < columns.size(); ++i) {
    VisitKeyParts(
      columns[i].type, modifiers[i], ranges[i],
      [&](uint32_t part) { return Values::Source{.column = i, .part = part}; },
      [&](const auto& part) { parts.push_back(part); });
  }
  return KeyVectors::Plan{Values{columns.data()}, parts};
}

}  // namespace

KeyVectors::KeyVectors(std::span<const duckdb::LogicalType> types,
                       std::span<const duckdb::OrderModifiers> modifiers,
                       std::span<const KeyRange> ranges)
  : _columns{ColumnsOf(types, modifiers, ranges)},
    _plan{PlanOf(_columns, modifiers, ranges)} {}

}  // namespace irs
