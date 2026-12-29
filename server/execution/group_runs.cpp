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
  if (!format.sel->IsSet() &&
      (std::is_integral_v<T> || format.validity.CannotHaveNull())) {
    MarkRunStarts(data, format.validity, count, starts);
    return true;
  }
  idx_t changes = 0;
  const auto too_many = [&](idx_t begin) {
    changes += UnsafeNumericCast<idx_t>(std::popcount(starts[begin / BITS])) -
               idx_t{begin == 0};
    return changes * count > most * std::min(begin + BITS, count);
  };
  if (format.validity.CannotHaveNull()) {
    T values[BITS + 1];
    for (idx_t begin = 0; begin + 1 < count; begin += BITS) {
      const auto rows = std::min(BITS + 1, count - begin);
      for (idx_t row = 0; row < rows; row++) {
        values[row] = data[format.sel->get_index(begin + row)];
      }
      MarkRunStarts(values, ValidityMask{}, rows, starts + begin / BITS);
      if (too_many(begin)) {
        return false;
      }
    }
    return true;
  }
  auto previous = format.sel->get_index(0);
  auto previous_valid = format.validity.RowIsValid(previous);
  for (idx_t begin = 0; begin < count; begin += BITS) {
    const auto end = std::min(begin + BITS, count);
    validity_t bits = 0;
    for (idx_t row = std::max<idx_t>(begin, 1); row < end; row++) {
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
    if (too_many(begin)) {
      return false;
    }
  }
  return true;
}

using RunKeyAxis = FixedKeyTypeAxis<PhysicalType::VARCHAR>;
constexpr idx_t kMostSkipped = 64;
constexpr idx_t kRowsPerRepeat = 8;
constexpr idx_t kRowsPerSlicedRun = 2;
constexpr idx_t kFirstRows = ValidityMask::BITS_PER_VALUE + 1;

bool ComparesIndices(const Vector& vector) {
  if (vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
    return false;
  }
  if (!RunKeyAxis::Contains(vector.GetType().InternalType())) {
    return true;
  }
  const auto size = DictionaryVector::DictionarySize(vector);
  return size.IsValid() && (!DictionaryVector::DictionaryId(vector).empty() ||
                            2 * size.GetIndex() <= vector.size());
}

bool IsSlice(const Vector& vector) {
  return vector.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
         !ComparesIndices(vector);
}

bool CanMarkRunStarts(const Vector& vector) {
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return true;
  }
  return ComparesIndices(vector)
           ? DictionaryVector::SelVector(vector).IsSet()
           : RunKeyAxis::Contains(vector.GetType().InternalType());
}

idx_t MostRuns(const DataChunk& chunk, idx_t rows) {
  return absl::c_any_of(chunk.data, IsSlice) ? rows / kRowsPerSlicedRun
                                             : rows - rows / kRowsPerRepeat;
}

bool MarkRunStarts(Vector& vector, idx_t count, idx_t most,
                   validity_t starts[]) {
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return true;
  }
  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  if (ComparesIndices(vector)) {
    MarkRunStarts(format.sel->data(), ValidityMask{}, count, starts);
    return true;
  }
  return irs::Resolve<RunKeyAxis>(
    vector.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      using Stored = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
      return MarkRunStarts<Stored>(format, count, most, starts);
    });
}

}  // namespace

bool GroupRuns::Find(DataChunk& chunk, idx_t most) {
  if (skip != 0) {
    skip--;
    const auto rows = chunk.size();
    if (rows < kFirstRows || absl::c_any_of(chunk.data, IsSlice) ||
        !Mark(chunk, kFirstRows, most * kFirstRows / rows)) {
      return false;
    }
  }
  if (!Mark(chunk, chunk.size(), most)) {
    skip = backoff;
    backoff = std::min(backoff * 2, kMostSkipped);
    return false;
  }
  backoff = 1;
  return true;
}

DataChunk& GroupRuns::Reduce(DataChunk& chunk) {
  const auto rows = chunk.size();
  if (!Find(chunk, MostRuns(chunk, rows))) {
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

bool GroupRuns::Mark(DataChunk& chunk, idx_t rows, idx_t most) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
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
    count = 0;
    for (idx_t word = 0; word < words; word++) {
      count += UnsafeNumericCast<idx_t>(std::popcount(bits[word]));
    }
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
