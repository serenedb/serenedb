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

#include "server/execution/group_runs.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <type_traits>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/execution/collection/key_type_axis.hpp"
#include "server/execution/run_starts.hpp"

namespace duckdb {
namespace {

template<typename T>
IRS_NO_INLINE bool MarkRunStarts(const UnifiedVectorFormat& format, idx_t count,
                                 idx_t most, validity_t starts[]) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto data = UnifiedVectorFormat::GetData<T>(format);
  const bool nullable = format.validity.CanHaveNull();
  if (!format.sel->IsSet() && (std::is_integral_v<T> || !nullable)) {
    MarkRunStarts(data, format.validity, count, starts);
    return true;
  }
  idx_t runs = 0;
  auto previous = format.sel->get_index(0);
  auto previous_valid = format.validity.RowIsValid(previous);
  for (idx_t begin = 0; begin < count; begin += BITS) {
    const auto end = std::min(begin + BITS, count);
    validity_t bits = 0;
    auto row = std::max<idx_t>(begin, 1);
    if (std::is_integral_v<T> && !nullable && end - begin == BITS) {
      T keys[BITS + 1];
      keys[0] = data[previous];
      for (idx_t i = 0; i < BITS; i++) {
        keys[i + 1] = data[format.sel->get_index(begin + i)];
      }
      bits = AdjacentDifferences(keys);
      previous = format.sel->get_index(end - 1);
      row = end;
    }
    for (; row < end; row++) {
      const auto current = format.sel->get_index(row);
      const auto current_valid = format.validity.RowIsValid(current);
      const auto differs =
        current_valid != previous_valid ||
        (current_valid && !Equals::Operation(data[current], data[previous]));
      bits |= validity_t(differs) << (row - begin);
      previous = current;
      previous_valid = current_valid;
    }
    starts[begin / BITS] |= bits;
    runs += UnsafeNumericCast<idx_t>(std::popcount(bits));
    if (runs * count > most * end) {
      return false;
    }
  }
  return true;
}

using RunKeyAxis = FixedKeyTypeAxis<PhysicalType::VARCHAR>;
constexpr idx_t kMostSkipped = 64;
constexpr idx_t kRowsPerRepeat = 8;

idx_t CountRunStarts(const validity_t starts[], idx_t count) {
  idx_t runs = 0;
  for (idx_t word = 0; word < ValidityMask::EntryCount(count); word++) {
    runs += UnsafeNumericCast<idx_t>(std::popcount(starts[word]));
  }
  return runs;
}

bool CanMarkRunStarts(const Vector& vector) {
  switch (vector.GetVectorType()) {
    case VectorType::CONSTANT_VECTOR:
      return true;
    case VectorType::DICTIONARY_VECTOR:
      return DictionaryVector::SelVector(vector).IsSet();
    default:
      return RunKeyAxis::Contains(vector.GetType().InternalType());
  }
}

bool MarkRunStarts(Vector& vector, idx_t count, idx_t& most,
                   validity_t starts[]) {
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return true;
  }
  const auto type = vector.GetType().InternalType();
  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    validity_t entries[ValidityMask::STANDARD_ENTRY_COUNT] = {1};
    MarkRunStarts(format.sel->data(), ValidityMask{}, count, entries);
    if (!DictionaryVector::DictionaryId(vector).empty() ||
        !RunKeyAxis::Contains(type) ||
        CountRunStarts(entries, count) != count) {
      for (idx_t word = 0; word < ValidityMask::EntryCount(count); word++) {
        starts[word] |= entries[word];
      }
      return true;
    }
    most = std::min(most, count / 2);
  }
  return irs::Resolve<RunKeyAxis>(type, [&]<typename T> IRS_FORCE_INLINE {
    using Stored = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
    return MarkRunStarts<Stored>(format, count, most, starts);
  });
}

}  // namespace

bool GroupRuns::Find(DataChunk& chunk, idx_t most) {
  if (skip != 0) {
    skip--;
    return false;
  }
  if (!Mark(chunk, most)) {
    skip = backoff;
    backoff = std::min(backoff * 2, kMostSkipped);
    return false;
  }
  backoff = 1;
  return true;
}

DataChunk& GroupRuns::Reduce(DataChunk& chunk) {
  const auto rows = chunk.size();
  if (!Find(chunk, rows - rows / kRowsPerRepeat)) {
    count = rows;
    return chunk;
  }
  if (groups.ColumnCount() == 0) {
    groups.InitializeEmpty(chunk.GetTypes());
  }
  groups.Slice(chunk, starts, count);
  return groups;
}

void GroupRuns::Hash(DataChunk& chunk, Vector& hashes) {
  Reduce(chunk).Hash(hashes);
}

bool GroupRuns::Mark(DataChunk& chunk, idx_t most) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto rows = chunk.size();
  if (rows < 2 || !absl::c_all_of(chunk.data, CanMarkRunStarts)) {
    return false;
  }
  const auto words = ValidityMask::EntryCount(rows);
  std::fill_n(bits, words, validity_t(0));
  bits[0] = 1;
  for (auto& column : chunk.data) {
    if (!MarkRunStarts(column, rows, most, bits)) {
      return false;
    }
    count = CountRunStarts(bits, rows);
    if (count > most || count == rows) {
      return false;
    }
  }
  const auto out = starts.data();
  idx_t run = 0;
  for (idx_t word = 0; word < words; word++) {
    for (auto rest = bits[word]; rest != 0; rest &= rest - 1) {
      out[run++] = UnsafeNumericCast<sel_t>(
        word * BITS + UnsafeNumericCast<idx_t>(std::countr_zero(rest)));
    }
  }
  out[count] = UnsafeNumericCast<sel_t>(rows);
  return true;
}

}  // namespace duckdb
