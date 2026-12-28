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

#include "iresearch/utils/sort/key_chunk.hpp"

#include <algorithm>
#include <array>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"

namespace irs {
namespace {

KeyLayout::Plan MakePlan(std::span<const duckdb::LogicalType> types,
                         std::span<const duckdb::OrderModifiers> modifiers,
                         std::span<const KeyRange> ranges) {
  KeyColumns columns{types, modifiers, 1, KeyColumns::TextOwner::Columns};
  for (size_t i = 0; i < ranges.size(); ++i) {
    columns.Expect(i, ranges[i]);
  }
  std::vector<ordering::KeyPart<ChunkValues::Source>> parts;
  for (const auto& part : columns.KeyParts()) {
    parts.push_back({
      .source = {.part = static_cast<uint32_t>(parts.size()),
                 .word_bytes = static_cast<uint32_t>(part.source.word_bytes)},
      .range = part.range,
      .flip = part.flip,
      .is_text = part.is_text,
      .nulls_first = part.nulls_first,
    });
  }
  return KeyLayout::Plan{ChunkValues{}, parts};
}

}  // namespace

KeyChunk::KeyChunk(std::span<const duckdb::LogicalType> types,
                   std::span<const duckdb::OrderModifiers> modifiers,
                   std::span<const KeyRange> ranges, size_t capacity)
  : _keys{types, modifiers, capacity, KeyColumns::TextOwner::Columns},
    _first_words{std::make_unique_for_overwrite<uint64_t[]>(capacity)} {
  SDB_ASSERT(capacity <= kRows);
  for (size_t i = 0; i < ranges.size(); ++i) {
    _keys.Expect(i, ranges[i]);
  }
}

void KeyChunk::Restart(size_t input, uint64_t first) {
  _keys.Clear();
  _input = input;
  _first = first;
}

void KeyChunk::Append(const duckdb::DataChunk& keys) {
  _keys.Append(keys);
  _sources.clear();
  _keys.VisitParts(
    [&](const auto& part, size_t) { _sources.push_back(part.source); });
}

KeyLayout::KeyLayout(std::vector<duckdb::LogicalType> types,
                     std::vector<duckdb::OrderModifiers> modifiers,
                     std::vector<KeyRange> ranges)
  : _types{std::move(types)},
    _modifiers{std::move(modifiers)},
    _ranges{std::move(ranges)},
    _plan{MakePlan(_types, _modifiers, _ranges)} {}

std::unique_ptr<KeyChunk> KeyLayout::MakeChunk(size_t capacity) const {
  return std::make_unique<KeyChunk>(_types, _modifiers, _ranges, capacity);
}

void KeyLayout::Append(KeyChunk& chunk, const duckdb::DataChunk& keys) const {
  constexpr size_t kTogether = 256;
  std::array<ordering::WordRow, kTogether> items;
  size_t at = chunk.Rows();
  chunk.Append(keys);
  const auto words = chunk.FirstWords();
  while (at < words.size()) {
    const size_t count = std::min(kTogether, words.size() - at);
    for (size_t i = 0; i < count; ++i) {
      items[i].row = chunk.HandleOf(at + i);
    }
    SortKeys().Load(items.data(), count, 0);
    for (size_t i = 0; i < count; ++i) {
      words[at + i] = items[i].word;
    }
    at += count;
  }
}

}  // namespace irs
