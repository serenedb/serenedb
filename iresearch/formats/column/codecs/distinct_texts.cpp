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
#include <cstring>
#include <span>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/encoding/pieces.hpp"
#include "iresearch/utils/hash/scatter.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace irs::codecs {

using duckdb::idx_t;
using duckdb::string_t;

DistinctTexts::DistinctTexts(const duckdb::LogicalType& type)
  : _type{type},
    _bytes{duckdb::Allocator::DefaultAllocator()},
    _stats{type} {}

void DistinctTexts::Clear() {
  const auto expected = _texts.size();
  _codes.Clear();
  _texts.clear();
  _hashes.clear();
  _bytes.Reset();
  _runs.Clear();
  _unsorted_bytes = 0;
  _by_text.clear();
  _by_text.reserve(expected);
  ForgetEntries();
  _stats.Clear();
  _nulls = 0;
  _row_bytes = 0;
  _text_bytes = 0;
  _found = 0;
  _missed = 0;
  _last_code = 0;
  _last = nullptr;
  _holds_ends = false;
  _looks_at_recent = false;
}

size_t DistinctTexts::Bytes() const noexcept {
  return _codes.Bytes() + _text_bytes +
         _texts.size() * (sizeof(string_t) + sizeof(size_t) + 8) +
         _seen_entries.size() * sizeof(uint32_t) +
         _entries.size() * sizeof(Entry);
}

duckdb::BaseStatistics DistinctTexts::Stats() const {
  auto writer = _stats;
  writer.AddRepeated(Rows() - _nulls - _texts.size(),
                     _row_bytes - _text_bytes);
  writer.AddNulls(_nulls);
  auto stats = duckdb::BaseStatistics::CreateEmpty(_type);
  writer.Merge(stats);
  return stats;
}

void DistinctTexts::See(const Hashed& key) {
  const auto text = key.value.AsView();
  _text_bytes += text.size();
  _hashes.push_back(key.hash);
  _stats.Update(key.value);
  if (_type.id() != duckdb::LogicalTypeId::VARCHAR) {
    _holds_ends =
      _holds_ends ||
      absl::StrContains(text, static_cast<char>(encoding::kTextEnd));
  } else if (!utf8_utils::IsValid(text.data(), text.size())) {
    utf8_utils::ThrowInvalid(text, "a stored text");
  }
  if (key.value.IsInlined()) {
    _texts.push_back(key.value);
  } else {
    auto* const kept = duckdb::char_ptr_cast(_bytes.Allocate(text.size()));
    std::memcpy(kept, text.data(), text.size());
    _texts.emplace_back(kept, static_cast<uint32_t>(text.size()));
  }
  _unsorted_bytes += text.size();
  if (_unsorted_bytes >= TextRuns::kRunBytes) {
    _unsorted_bytes = 0;
    if (_texts.size() * 2 <= Rows()) {
      CloseRuns();
    }
  }
}

void DistinctTexts::CloseRuns() {
  const std::span texts{_texts};
  for (size_t first = _runs.Texts(); first != texts.size();) {
    size_t end = first;
    for (size_t bytes = 0;
         end != texts.size() && (end == first || bytes < TextRuns::kRunBytes);
         ++end) {
      bytes += texts[end].GetSize();
    }
    _runs.Add(texts.subspan(first, end - first), static_cast<uint32_t>(first));
    first = end;
  }
  _bytes.Reset();
}

void DistinctTexts::Sort(TextRuns::Merged& merged) {
  CloseRuns();
  _runs.Merge(merged);
}

uint32_t DistinctTexts::CodeOf(const Hashed& key) {
  const auto code =
    *_by_text.lazy_emplace(key, [&](const auto& construct) noexcept {
      construct(static_cast<uint32_t>(_texts.size() + 1));
    });
  if (code > _texts.size()) {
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
  return difference == 0 &&
             (text.IsInlined() || _texts[recent.code - 1] == text)
           ? recent.code
           : 0;
}

template<bool kNulls>
uint32_t DistinctTexts::SplitBySameBytes(TextRows rows, uint64_t first,
                                         std::span<uint32_t> run_of,
                                         Runs& runs) {
  auto [head, tail] = _last ? std::bit_cast<Words>(*_last) : kNoText;
  uint64_t count = 0;
  uint64_t nulls = 0;
  uint64_t bytes = 0;
  for (uint64_t i = 0; i < run_of.size(); ++i) {
    const auto place = rows.PlaceOf(first + i);
    if (kNulls && !rows.IsValid(place)) {
      run_of[i] = Runs::kNull;
      ++nulls;
      continue;
    }
    const auto [text_head, text_tail] =
      std::bit_cast<Words>(rows.values[place]);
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
    _last = &rows[first + i];
  }
  _nulls += nulls;
  _row_bytes += bytes;
  return static_cast<uint32_t>(count);
}

template<bool kNulls>
uint32_t DistinctTexts::SplitByEqualTexts(TextRows rows, uint64_t first,
                                          std::span<uint32_t> run_of,
                                          Runs& runs) {
  const auto* last = _last;
  uint32_t count = 0;
  uint64_t nulls = 0;
  uint64_t bytes = 0;
  for (uint64_t i = 0; i < run_of.size(); ++i) {
    const auto place = rows.PlaceOf(first + i);
    if (kNulls && !rows.IsValid(place)) {
      run_of[i] = Runs::kNull;
      ++nulls;
      continue;
    }
    const auto& text = rows.values[place];
    bytes += text.GetSize();
    if (!last || text != *last) {
      runs.fresh[count++] = text;
      last = &text;
    }
    run_of[i] = Runs::kLast + count;
  }
  _last = last;
  _nulls += nulls;
  _row_bytes += bytes;
  return count;
}

template<bool kNulls>
void DistinctTexts::AddRows(TextRows rows, std::span<uint32_t> codes) {
  Runs runs;
  runs.code_of[Runs::kNull] = 0;
  auto* const code_of = runs.code_of.data() + Runs::kFirst;
  for (uint64_t first = 0; first < codes.size(); first += kRowsTogether) {
    const auto out = codes.subspan(
      first, std::min<uint64_t>(kRowsTogether, codes.size() - first));
    const auto nulls = _nulls;
    const auto count = _looks_at_recent
                         ? SplitBySameBytes<kNulls>(rows, first, out, runs)
                         : SplitByEqualTexts<kNulls>(rows, first, out, runs);
    if (count == 0 && _nulls == nulls) {
      absl::c_fill(out, _last_code);
      continue;
    }
    uint32_t fresh = count;
    if (_looks_at_recent) {
      fresh = 0;
      for (uint32_t run = 0; run < count; ++run) {
        const auto& text = rows[first + runs.begins[run]];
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
      if (_looks_at_recent) {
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
      _looks_at_recent = false;
    }
  }
}

void DistinctTexts::ForgetEntries() {
  for (const uint32_t entry : _seen_entries) {
    _entries[entry] = {};
  }
  _seen_entries.clear();
  _dictionary.reset();
}

bool DistinctTexts::KnowsEntries(const duckdb::Vector& rows) {
  if (rows.GetVectorType() != duckdb::VectorType::DICTIONARY_VECTOR) {
    return false;
  }
  const auto& dictionary = duckdb::DictionaryVector::Entry(rows);
  if (dictionary == _dictionary) {
    return true;
  }
  const auto& entries = dictionary->data;
  if (dictionary->id.empty() || entries.size() == 0 ||
      entries.size() > kMostEntries ||
      entries.GetVectorType() != duckdb::VectorType::FLAT_VECTOR) {
    return false;
  }
  ForgetEntries();
  _dictionary = dictionary;
  _entries.resize(std::max<size_t>(_entries.size(), entries.size()));
  return true;
}

void DistinctTexts::AddEntries(const duckdb::Vector& rows, idx_t from,
                               std::span<uint32_t> codes) {
  const auto* const texts =
    duckdb::FlatVector::GetData<string_t>(_dictionary->data);
  const auto& validity = duckdb::FlatVector::Validity(_dictionary->data);
  const auto& sel = duckdb::DictionaryVector::SelVector(rows);
  const auto see = [&](Entry& entry, uint32_t at) IRS_NO_INLINE {
    _seen_entries.push_back(at);
    entry = {.code = 0};
    if (validity.RowIsValid(at)) {
      const auto& text = texts[at];
      entry = {CodeOf({text, absl::StableHash(text)}),
               static_cast<uint32_t>(text.GetSize())};
    }
  };
  uint64_t bytes = 0;
  uint64_t nulls = 0;
  for (size_t i = 0; i != codes.size(); ++i) {
    const auto at = static_cast<uint32_t>(sel.get_index(from + i));
    auto& entry = _entries[at];
    if (entry.code == kUnseen) [[unlikely]] {
      see(entry, at);
    }
    codes[i] = entry.code;
    bytes += entry.size;
    nulls += entry.code == 0 ? 1 : 0;
  }
  _row_bytes += bytes;
  _nulls += nulls;
}

void DistinctTexts::Add(const duckdb::Vector& rows, idx_t from, idx_t count) {
  uint32_t room[STANDARD_VECTOR_SIZE];
  if (KnowsEntries(rows)) {
    while (count != 0) {
      const auto take = std::min<idx_t>(count, STANDARD_VECTOR_SIZE);
      AddEntries(rows, from, {room, take});
      _codes.Add(room, take);
      from += take;
      count -= take;
    }
    return;
  }
  const size_t done = Rows();
  if (done < kFewestRows && done + count >= kFewestRows) {
    _looks_at_recent = true;
    _recent.assign(kRecent, {});
  }
  duckdb::UnifiedVectorFormat format;
  rows.ToUnifiedFormat(format);
  TextRows texts{
    .values = duckdb::UnifiedVectorFormat::GetData<string_t>(format),
    .sel = format.sel->data(),
    .validity = format.validity.GetData(),
    .from = from,
  };
  _last = nullptr;
  while (count != 0) {
    const auto take = std::min<idx_t>(count, STANDARD_VECTOR_SIZE);
    const std::span codes{room, take};
    if (format.validity.CannotHaveNull()) {
      AddRows<false>(texts, codes);
    } else {
      AddRows<true>(texts, codes);
    }
    _codes.Add(room, take);
    texts.from += take;
    count -= take;
  }
}

}  // namespace irs::codecs
