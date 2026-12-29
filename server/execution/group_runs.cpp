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
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/execution/collection/key_type_axis.hpp"
#include "server/execution/run_starts.hpp"

namespace duckdb {
namespace {

template<typename T>
IRS_NO_INLINE void MarkRunStarts(const UnifiedVectorFormat& format, idx_t count,
                                 validity_t starts[]) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto data = UnifiedVectorFormat::GetData<T>(format);
  if (!format.sel->IsSet() &&
      (std::is_integral_v<T> || format.validity.CannotHaveNull())) {
    MarkRunStarts(data, format.validity, count, starts);
    return;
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
  }
}

using RunKeyAxis = FixedKeyTypeAxis<PhysicalType::VARCHAR>;
constexpr idx_t kMostSkipped = 64;
constexpr idx_t kRowsPerRepeat = 8;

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

void MarkRunStarts(Vector& vector, idx_t count, validity_t starts[]) {
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return;
  }
  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    MarkRunStarts(format.sel->data(), ValidityMask{}, count, starts);
    return;
  }
  irs::Resolve<RunKeyAxis>(
    vector.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      using Stored = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
      MarkRunStarts<Stored>(format, count, starts);
    });
}

bool HasRows(const Vector& slice, const SelectionVector& rows) {
  return slice.GetBufferRef() &&
         slice.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
         DictionaryVector::SelVector(slice).data() == rows.data();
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
    MarkRunStarts(column, rows, bits);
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
