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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <span>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/hash/scatter.hpp"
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
  if (rows >= kFewestRows) {
    _recent.resize(kRecent);
  }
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

uint32_t Values::RecentCode(const string_t& text) noexcept {
  const auto words = std::bit_cast<Words>(text);
  const auto& recent = RecentOf(words);
  const auto difference =
    (recent.words[0] ^ words[0]) | (recent.words[1] ^ words[1]);
  return difference == 0 ? recent.code : 0;
}

template<bool kNulls>
uint32_t Values::SplitBySameBytes(Texts texts, uint64_t first,
                                  std::span<uint32_t> run_of, Runs& runs) {
  auto [head, tail] = _last ? std::bit_cast<Words>(*_last) : kNoText;
  uint64_t count = 0;
  uint64_t nulls = 0;
  uint64_t bytes = 0;
  for (uint64_t i = 0; i < run_of.size(); ++i) {
    const auto place = texts.PlaceOf(first + i);
    if (kNulls && !texts.IsValid(place)) {
      run_of[i] = Runs::kNull;
      ++nulls;
      continue;
    }
    const auto [text_head, text_tail] =
      std::bit_cast<Words>(texts.values[place]);
    runs.begins[count] = static_cast<uint32_t>(i);
    count += ((text_head ^ head) | (text_tail ^ tail)) != 0;
    run_of[i] = static_cast<uint32_t>(Runs::kLast + count);
    head = text_head;
    tail = text_tail;
    bytes += static_cast<uint32_t>(text_head);
  }
  if (nulls != run_of.size()) {
    auto i = run_of.size() - 1;
    while (run_of[i] == Runs::kNull) {
      --i;
    }
    _last = &texts[first + i];
  }
  null_count += nulls;
  raw += bytes;
  return static_cast<uint32_t>(count);
}

template<bool kNulls>
uint32_t Values::SplitByEqualTexts(Texts texts, uint64_t first,
                                   std::span<uint32_t> run_of, Runs& runs) {
  const auto* last = _last;
  uint32_t count = 0;
  uint64_t nulls = 0;
  uint64_t bytes = 0;
  for (uint64_t i = 0; i < run_of.size(); ++i) {
    const auto place = texts.PlaceOf(first + i);
    if (kNulls && !texts.IsValid(place)) {
      run_of[i] = Runs::kNull;
      ++nulls;
      continue;
    }
    const auto& text = texts.values[place];
    bytes += text.GetSize();
    if (!last || text != *last) {
      runs.fresh[count++] = text;
      last = &text;
    }
    run_of[i] = Runs::kLast + count;
  }
  _last = last;
  null_count += nulls;
  raw += bytes;
  return count;
}

template<bool kNulls>
void Values::AddRows(Texts texts, std::span<uint32_t> rows) {
  Runs runs;
  runs.code_of[Runs::kNull] = 0;
  auto* const code_of = runs.code_of.data() + Runs::kFirst;
  for (uint64_t first = 0; first < rows.size(); first += kRowsTogether) {
    const auto out = rows.subspan(
      first, std::min<uint64_t>(kRowsTogether, rows.size() - first));
    const auto nulls = null_count;
    const bool looks_at_recent = !_recent.empty();
    const auto count = looks_at_recent
                         ? SplitBySameBytes<kNulls>(texts, first, out, runs)
                         : SplitByEqualTexts<kNulls>(texts, first, out, runs);
    if (count == 0 && null_count == nulls) {
      absl::c_fill(out, _last_code);
      continue;
    }
    uint32_t fresh = count;
    if (looks_at_recent) {
      fresh = 0;
      for (uint32_t run = 0; run < count; ++run) {
        const auto& text = texts[first + runs.begins[run]];
        const auto code = RecentCode(text);
        code_of[run] = code;
        if (code == 0) {
          runs.fresh[fresh] = text;
          runs.fresh_runs[fresh++] = run;
        }
      }
      _found += count - fresh;
      _missed += fresh;
    }
    if (fresh != 0) {
      duckdb::VectorOperations::Hash(
        duckdb::PhysicalType::VARCHAR,
        duckdb::const_data_ptr_cast(runs.fresh.data()), fresh,
        runs.hashes.data());
    }
    for (uint32_t i = 0; i < fresh; ++i) {
      const auto& text = runs.fresh[i];
      const auto code = CodeOf({text, runs.hashes[i]});
      if (looks_at_recent) {
        const auto words = std::bit_cast<Words>(text);
        RecentOf(words) = {words, code};
        code_of[runs.fresh_runs[i]] = code;
      } else {
        code_of[i] = code;
      }
    }
    runs.code_of[Runs::kLast] = _last_code;
    for (auto& code : out) {
      code = runs.code_of[code];
    }
    _last_code = runs.code_of[Runs::kLast + count];
    if (_missed >= kMostMissed && _found < _missed) {
      _recent.clear();
    }
  }
}

void Values::Add(const duckdb::Vector& input) {
  const auto base = codes.size();
  codes.resize(base + input.size());
  const std::span rows{codes.data() + base, input.size()};
  duckdb::UnifiedVectorFormat format;
  input.ToUnifiedFormat(format);
  const Texts texts{
    .values = duckdb::UnifiedVectorFormat::GetData<string_t>(format),
    .sel = format.sel->data(),
    .validity = format.validity.GetData(),
  };
  if (format.validity.CanHaveNull()) {
    AddRows<true>(texts, rows);
  } else {
    AddRows<false>(texts, rows);
  }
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
