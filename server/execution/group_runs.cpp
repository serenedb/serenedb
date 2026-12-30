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
#include "iresearch/vector/unified_format.hpp"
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

using RunKeyAxis = IntegralTypes::With<bool, string_t>;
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

}  // namespace

idx_t GroupRuns::SampleRepeats(const Vector& entries) {
  static constexpr idx_t WINDOW = 4;
  const auto type = entries.GetType().InternalType();
  const auto count = entries.size();
  D_ASSERT(count > WINDOW);
  if (!RunKeyAxis::Contains(type)) {
    return 0;
  }
  const auto& validity = FlatVector::Validity(entries);
  idx_t repeats = 0;
  irs::Resolve<RunKeyAxis>(type, [&]<typename T> IRS_FORCE_INLINE {
    const auto* data = FlatVector::GetData<T>(entries);
    for (idx_t sample = 0; sample < SAMPLED; sample++) {
      const auto row =
        sample / WINDOW * (count - WINDOW - 1) / (SAMPLED / WINDOW - 1) +
        sample % WINDOW;
      const auto valid = validity.RowIsValid(row);
      repeats += valid == validity.RowIsValid(row + 1) &&
                 (!valid || Equals::Operation(data[row], data[row + 1]));
    }
  });
  return repeats;
}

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
