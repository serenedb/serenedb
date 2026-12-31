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

#include "iresearch/formats/column/codecs/distinct_texts.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/stable_hash.h>
#include <absl/strings/match.h>

#include <algorithm>
#include <array>
#include <bit>
#include <span>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/encoding/pieces.hpp"
#include "iresearch/utils/hash/scatter.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace irs::codecs {

using duckdb::string_t;

void DistinctTexts::Take(const duckdb::LogicalType& type,
                         const WriteRows& rows) {
  const auto expected = std::max<uint64_t>(distinct.size(), kFewestRows);
  null_count = 0;
  raw = 0;
  distinct_bytes = 0;
  holds_ends = false;
  _stats = duckdb::StatsWriter<string_t>{type};
  _is_varchar = type.id() == duckdb::LogicalTypeId::VARCHAR;
  _found = 0;
  _missed = 0;
  _last_code = 0;
  _last = nullptr;
  distinct.clear();
  _hashes.clear();
  codes.clear();
  codes.reserve(rows.count);
  _codes.clear();
  _codes.reserve(std::min(rows.count, expected));
  _recent.clear();
  if (rows.count >= kFewestRows) {
    _recent.resize(kRecent);
  }
  for (size_t at = 0; at != rows.chunks.size();) {
    const auto taken = AddEntries(rows.chunks.subspan(at));
    if (taken == 0) {
      Add(rows.chunks[at].data);
    }
    at += std::max<size_t>(taken, 1);
  }
}

duckdb::BaseStatistics DistinctTexts::Stats(
  const duckdb::LogicalType& type) const {
  auto writer = _stats;
  writer.AddRepeated(Rows() - null_count - distinct.size(),
                     raw - distinct_bytes);
  writer.AddNulls(null_count);
  auto stats = duckdb::BaseStatistics::CreateEmpty(type);
  writer.Merge(stats);
  return stats;
}

void DistinctTexts::See(const Hashed& key) {
  distinct.push_back(key.value);
  _hashes.push_back(key.hash);
  const auto text = key.value.AsView();
  distinct_bytes += text.size();
  _stats.Update(key.value);
  if (!_is_varchar) {
    holds_ends =
      holds_ends || absl::StrContains(text, static_cast<char>(encoding::kTextEnd));
  } else if (!utf8_utils::IsValid(text.data(), text.size())) {
    utf8_utils::ThrowInvalid(text, "a stored text");
  }
}

uint32_t DistinctTexts::CodeOf(const Hashed& key) {
  const auto code =
    *_codes.lazy_emplace(key, [&](const auto& construct) noexcept {
      construct(static_cast<uint32_t>(distinct.size() + 1));
    });
  if (code > distinct.size()) {
    See(key);
  }
  return code;
}

DistinctTexts::Recent& DistinctTexts::RecentOf(const Words& words) noexcept {
  return _recent[ScatteredSlot(words[0] ^ words[1], ScatterShift(kRecent))];
}

uint32_t DistinctTexts::RecentCode(const string_t& text) noexcept {
  const auto words = std::bit_cast<Words>(text);
  const auto& recent = RecentOf(words);
  const auto difference =
    (recent.words[0] ^ words[0]) | (recent.words[1] ^ words[1]);
  return difference == 0 ? recent.code : 0;
}

template<bool kNulls>
uint32_t DistinctTexts::SplitBySameBytes(Texts texts, uint64_t first,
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
uint32_t DistinctTexts::SplitByEqualTexts(Texts texts, uint64_t first,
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
void DistinctTexts::AddRows(Texts texts, std::span<uint32_t> rows) {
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

size_t DistinctTexts::AddEntries(std::span<const WriteChunk> chunks) {
  const auto entries_of = [](const WriteChunk& chunk) {
    return chunk.data.GetVectorType() == duckdb::VectorType::DICTIONARY_VECTOR
             ? &duckdb::DictionaryVector::Child(chunk.data)
             : nullptr;
  };
  const auto* const entries = entries_of(chunks.front());
  if (!entries || entries->GetVectorType() != duckdb::VectorType::FLAT_VECTOR) {
    return 0;
  }
  size_t taken = 0;
  uint64_t rows = 0;
  while (taken != chunks.size() && entries_of(chunks[taken]) == entries) {
    rows += chunks[taken++].count;
  }
  if (entries->size() > kEntriesPerRow * rows) {
    return 0;
  }
  const auto* const texts = duckdb::FlatVector::GetData<string_t>(*entries);
  const auto& validity = duckdb::FlatVector::Validity(*entries);
  _entries.assign(entries->size(), {});
  const auto entry_of = [&](duckdb::sel_t at) {
    return validity.RowIsValid(at)
             ? Entry{CodeOf({texts[at], absl::StableHash(texts[at])}),
                     static_cast<uint32_t>(texts[at].GetSize())}
             : Entry{.code = 0};
  };
  auto row = codes.size();
  codes.resize(row + rows);
  uint64_t bytes = 0;
  uint64_t nulls = 0;
  for (const auto& chunk : chunks.first(taken)) {
    const auto& sel = duckdb::DictionaryVector::SelVector(chunk.data);
    for (duckdb::idx_t i = 0; i != chunk.count; ++i) {
      const auto at = sel.get_index(i);
      auto& entry = _entries[at];
      if (entry.code == kUnseen) [[unlikely]] {
        entry = entry_of(static_cast<duckdb::sel_t>(at));
      }
      codes[row++] = entry.code;
      bytes += entry.size;
      nulls += entry.code == 0 ? 1 : 0;
    }
  }
  raw += bytes;
  null_count += nulls;
  _last = nullptr;
  _last_code = 0;
  return taken;
}

void DistinctTexts::Add(const duckdb::Vector& input) {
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

}  // namespace irs::codecs
