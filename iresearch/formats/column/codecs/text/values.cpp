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

#include "iresearch/formats/column/codecs/text/values.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <span>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/hash/scatter.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace irs::codecs::text {
namespace {

using duckdb::string_t;

}  // namespace

Values::Values(ColumnDataCheckpointData& data) {
  auto& last_distinct = data.tuning.strings.last_distinct;
  const uint64_t rows = data.rows.count;
  codes.reserve(rows);
  const auto expected =
    last_distinct == 0 ? rows : std::min(rows, last_distinct);
  distinct.reserve(expected);
  _codes.reserve(expected);
  for (const auto& chunk : data.rows.chunks) {
    Add(chunk.data);
  }
  last_distinct = distinct.size();
}

uint32_t Values::CodeOf(const Hashed& key) {
  const auto code =
    *_codes.lazy_emplace(key, [&](const auto& construct) noexcept {
      construct(static_cast<uint32_t>(distinct.size() + 1));
    });
  if (code > distinct.size()) {
    distinct.push_back(key.value);
  }
  return code;
}

Values::Recent& Values::RecentOf(const Words& words) noexcept {
  return _recent[ScatteredSlot(words[0] ^ words[1], ScatterShift(kRecent))];
}

void Values::Add(const duckdb::Vector& input) {
  const auto base = codes.size();
  codes.resize(base + input.size());
  const auto values = input.Values<string_t>();
  const auto* last = _last;
  const bool looks_at_recent =
    _looked_up < kFewestLookedUp || _found * kMostPerFound >= _looked_up;
  uint64_t nulls = 0;
  uint64_t bytes = 0;
  uint64_t found = 0;
  constexpr uint32_t kNull = 0;
  constexpr uint32_t kLast = 1;
  std::array<uint32_t, kLast + 1 + kHashedTogether> code_of;
  code_of[kNull] = 0;
  code_of[kLast] = _last_code;
  std::array<string_t, kHashedTogether> fresh;
  std::array<uint32_t, kHashedTogether> places;
  std::array<duckdb::hash_t, kHashedTogether> hashes;
  for (uint64_t begin = 0; begin < input.size(); begin += kHashedTogether) {
    const std::span out{codes.data() + base + begin,
                        std::min(kHashedTogether, input.size() - begin)};
    uint32_t place = kLast;
    uint32_t fresh_count = 0;
    for (uint64_t i = 0; i < out.size(); ++i) {
      const auto entry = values[begin + i];
      if (!entry.IsValid()) {
        out[i] = kNull;
        ++nulls;
        continue;
      }
      const auto& value = entry.GetValueUnsafe();
      bytes += value.GetSize();
      uint32_t code = 0;
      if (looks_at_recent) {
        const auto [head, tail] = std::bit_cast<Words>(value);
        const auto& recent = RecentOf({head, tail});
        const auto difference =
          (recent.words[0] ^ head) | (recent.words[1] ^ tail);
        code = difference == 0 ? recent.code : 0;
      }
      if (code != 0) {
        last = &value;
        code_of[++place] = code;
        ++found;
      } else if (!last || value != *last) {
        last = &value;
        fresh[fresh_count] = value;
        places[fresh_count++] = ++place;
      }
      out[i] = place;
    }
    duckdb::VectorOperations::Hash(duckdb::PhysicalType::VARCHAR,
                                   duckdb::const_data_ptr_cast(fresh.data()),
                                   fresh_count, hashes.data());
    for (uint32_t i = 0; i < fresh_count; ++i) {
      const auto code = CodeOf({fresh[i], hashes[i]});
      code_of[places[i]] = code;
      if (looks_at_recent) {
        const auto words = std::bit_cast<Words>(fresh[i]);
        RecentOf(words) = {words, code};
      }
    }
    for (auto& code : out) {
      code = code_of[code];
    }
    code_of[kLast] = code_of[place];
  }
  if (looks_at_recent) {
    _looked_up += input.size() - nulls;
    _found += found;
  }
  _last = last;
  _last_code = code_of[kLast];
  null_count += nulls;
  raw += bytes;
}

}  // namespace irs::codecs::text
namespace irs::codecs {

Features TextFeatures(ColumnDataCheckpointData& data) {
  return data.Get<text::Values>().GetFeatures();
}

uint64_t TextBytes(ColumnDataCheckpointData& data) {
  return data.Get<text::Values>().raw;
}

}  // namespace irs::codecs
