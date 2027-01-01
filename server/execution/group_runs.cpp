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
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "server/execution/run_starts.hpp"

namespace duckdb {
namespace {

template<typename T>
IRS_NO_INLINE void MarkRunStarts(const UnifiedVectorFormat& format, idx_t first,
                                 idx_t count, validity_t starts[]) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto data = UnifiedVectorFormat::GetData<T>(format);
  if (!format.sel->IsSet() &&
      (std::is_integral_v<T> || format.validity.CannotHaveNull())) {
    auto* const valid = format.validity.GetData();
    MarkRunStarts(data + first,
                  ValidityMask{valid ? valid + first / BITS : valid, count},
                  count, starts);
    return;
  }
  auto previous = format.sel->get_index(first);
  auto previous_valid = format.validity.RowIsValid(previous);
  for (idx_t begin = 0; begin < count; begin += BITS) {
    const auto end = std::min(begin + BITS, count);
    validity_t bits = 0;
    for (idx_t row = std::max<idx_t>(begin, 1); row < end; row++) {
      const auto current = format.sel->get_index(first + row);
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

template<typename T>
IRS_NO_INLINE void MarkSelectedRunStarts(const UnifiedVectorFormat& format,
                                         idx_t first, idx_t count,
                                         validity_t starts[]) {
  const auto data = UnifiedVectorFormat::GetData<T>(format);
  T values[STANDARD_VECTOR_SIZE];
  for (idx_t row = 0; row < count; row++) {
    const auto index = format.sel->get_index(first + row);
    values[row] = std::is_integral_v<T> || format.validity.RowIsValid(index)
                    ? data[index]
                    : T();
  }
  ValidityMask validity;
  validity.CopySel(format.validity, *format.sel, first, 0, count);
  MarkRunStarts(values, validity, count, starts);
}

using RunKeyAxis = IntegralTypes::With<bool, string_t>;
constexpr idx_t kMostSkipped = 8;
constexpr idx_t kLooksPerSkip = 8;
constexpr idx_t kSampledRows = ValidityMask::BITS_PER_VALUE + 1;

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

bool IsSelection(const Vector& vector) {
  return vector.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
         DictionaryVector::DictionaryId(vector).empty() &&
         RunKeyAxis::Contains(vector.GetType().InternalType());
}

template<bool kComparesValues>
void MarkRunStarts(Vector& vector, idx_t first, idx_t count,
                   validity_t starts[]) {
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return;
  }
  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  const bool compares_selected = kComparesValues && IsSelection(vector);
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      !compares_selected) {
    MarkRunStarts(format.sel->data() + first, ValidityMask{}, count, starts);
    return;
  }
  irs::Resolve<RunKeyAxis>(
    vector.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      using Stored = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
      if (compares_selected) {
        MarkSelectedRunStarts<Stored>(format, first, count, starts);
      } else {
        MarkRunStarts<Stored>(format, first, count, starts);
      }
    });
}

}  // namespace

bool GroupRuns::Find(DataChunk& chunk, idx_t most, bool tries_values) {
  if (skipped_rows != 0) {
    skipped_rows -= std::min(skipped_rows, chunk.size());
    return false;
  }
  const auto by_position = [&] { return Look<false>(chunk, most); };
  const auto by_value = [&] {
    return tries_values && chunk.size() >= kSampledRows &&
           absl::c_any_of(chunk.data, IsSelection) &&
           Look<true>(chunk, std::min(most, chunk.size() / 2));
  };
  if (found == Found::BY_VALUE ? by_value() || by_position()
                               : by_position() || by_value()) {
    failed = 0;
    return true;
  }
  found = Found::NOTHING;
  failed++;
  skipped_rows =
    std::min(failed / kLooksPerSkip, kMostSkipped) * STANDARD_VECTOR_SIZE;
  return false;
}

template<bool kComparesValues>
bool GroupRuns::Look(DataChunk& chunk, idx_t most) {
  static constexpr auto kFinds =
    kComparesValues ? Found::BY_VALUE : Found::BY_POSITION;
  const auto rows = chunk.size();
  if (found != kFinds && rows >= kSampledRows) {
    static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
    const auto first = failed % ((rows - 1) / BITS) * BITS;
    if (!Mark<kComparesValues>(chunk, first, kSampledRows,
                               most * kSampledRows / rows)) {
      return false;
    }
  }
  if (!Mark<kComparesValues>(chunk, 0, rows, most)) {
    return false;
  }
  found = kFinds;
  return true;
}

DataChunk& GroupRuns::Reduce(DataChunk& chunk, idx_t repeated_eighths,
                             bool tries_values) {
  const auto rows = chunk.size();
  if (!Find(chunk, rows - rows * repeated_eighths / 8, tries_values)) {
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
  const auto& reduced = Reduce(chunk);
  VectorOperations::Hash(reduced.data, hashes, reduced.size(), true);
}

template<bool kComparesValues>
bool GroupRuns::Mark(DataChunk& chunk, idx_t first, idx_t rows, idx_t most) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  if (rows < 2 || !absl::c_all_of(chunk.data, CanMarkRunStarts)) {
    return false;
  }
  const auto words = ValidityMask::EntryCount(rows);
  std::fill_n(bits, words, validity_t(0));
  bits[0] = 1;
  for (auto& column : chunk.data) {
    MarkRunStarts<kComparesValues>(column, first, rows, bits);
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
