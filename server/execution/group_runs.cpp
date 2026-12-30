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
#include <span>
#include <type_traits>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/utils/bits/words.hpp"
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
  const bool nullable = format.validity.CanHaveNull();
  T values[BITS + 1];
  validity_t valid[2];
  idx_t changes = 0;
  for (idx_t begin = 0; begin + 1 < count; begin += BITS) {
    const auto rows = std::min(BITS + 1, count - begin);
    absl::c_fill(valid, validity_t(0));
    for (idx_t row = 0; row < rows; row++) {
      const auto index = format.sel->get_index(begin + row);
      const auto is_valid = format.validity.RowIsValid(index);
      values[row] = is_valid ? data[index] : T();
      valid[row / BITS] |= validity_t(is_valid) << row % BITS;
    }
    MarkRunStarts(values,
                  nullable ? ValidityMask{valid, BITS + 1} : ValidityMask{},
                  rows, starts + begin / BITS);
    changes += UnsafeNumericCast<idx_t>(std::popcount(starts[begin / BITS])) -
               idx_t{begin == 0};
    if (changes * count > most * std::min(begin + BITS, count)) {
      return false;
    }
  }
  return true;
}

using RunKeyAxis = FixedKeyTypeAxis<PhysicalType::VARCHAR>;
constexpr idx_t kMostSkipped = 8;
constexpr idx_t kLooksPerSkip = 8;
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

idx_t MostRuns(const DataChunk& chunk, idx_t rows, bool cheap) {
  return cheap || absl::c_any_of(chunk.data, IsSlice)
           ? rows / kRowsPerSlicedRun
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

bool HasRows(const Vector& slice, const SelectionVector& rows) {
  return slice.GetBufferRef() &&
         slice.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
         DictionaryVector::SelVector(slice).data() == rows.data();
}

}  // namespace

bool GroupRuns::Find(DataChunk& chunk, idx_t most) {
  const auto rows = chunk.size();
  if (skip != 0) {
    skip -= std::min(skip, rows);
    return false;
  }
  const bool looks_first = failed != 0 && rows > kFirstRows;
  if ((looks_first && !Mark(chunk, kFirstRows, most * kFirstRows / rows)) ||
      !Mark(chunk, rows, most)) {
    failed++;
    skip =
      std::min(failed / kLooksPerSkip, kMostSkipped) * STANDARD_VECTOR_SIZE;
    return false;
  }
  failed = 0;
  return true;
}

DataChunk& GroupRuns::Reduce(DataChunk& chunk, bool cheap) {
  const auto rows = chunk.size();
  if (!Find(chunk, MostRuns(chunk, rows, cheap))) {
    count = rows;
    return chunk;
  }
  if (groups.ColumnCount() == 0) {
    groups.InitializeEmpty(chunk.GetTypes());
  }
  Slice(chunk);
  return groups;
}

void GroupRuns::Hash(DataChunk& chunk, Vector& hashes) {
  Reduce(chunk).Hash(hashes);
}

const SelectionVector& GroupRuns::AtStarts(const SelectionVector& rows) {
  const auto known = std::span{merged}.first(merged_count);
  const auto same = absl::c_find_if(
    known, [&](const MergedRows& other) { return other.from == rows.data(); });
  if (same != known.end()) {
    return same->at_starts;
  }
  if (merged_count == merged.size()) {
    merged.emplace_back().at_starts.Initialize(STANDARD_VECTOR_SIZE);
  }
  auto& next = merged[merged_count++];
  next.from = rows.data();
  auto* const to = next.at_starts.data();
  for (idx_t run = 0; run < count; run++) {
    to[run] = next.from[starts.data()[run]];
  }
  return next.at_starts;
}

void GroupRuns::Slice(DataChunk& chunk) {
  merged_count = 0;
  for (idx_t i = 0; i < chunk.ColumnCount(); i++) {
    auto& column = chunk.data[i];
    auto& slice = groups.data[i];
    if (column.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
      auto& dictionary = downCast<DictionaryBuffer>(column.BufferMutable());
      const auto& rows = AtStarts(dictionary.GetSelVector());
      if (HasRows(slice, rows) &&
          &DictionaryVector::Child(slice) == &dictionary.GetEntry().data) {
        slice.BufferMutable().SetVectorSizeOnly(count);
      } else {
        slice.Dictionary(dictionary.GetEntryPtr(), rows, count);
      }
    } else if (column.GetVectorType() == VectorType::FLAT_VECTOR &&
               HasRows(slice, starts) &&
               DictionaryVector::Child(slice).GetBufferRef() ==
                 column.GetBufferRef()) {
      slice.BufferMutable().SetVectorSizeOnly(count);
    } else {
      slice.Slice(column, starts, count);
    }
  }
  groups.SetCardinalityUnsafe(count);
}

bool GroupRuns::Mark(DataChunk& chunk, idx_t rows, idx_t most) {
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
    count = irs::CountBits(bits, words);
    if (count > most || count == rows) {
      return false;
    }
  }
  starts.SelectMask(bits, rows);
  starts.set_index(count, rows);
  return true;
}

}  // namespace duckdb
