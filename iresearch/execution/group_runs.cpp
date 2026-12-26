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

#include "iresearch/execution/group_runs.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <span>
#include <type_traits>

#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/types/row/key_type_axis.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"

namespace duckdb {
namespace {

template<typename T>
validity_t AdjacentDifferences(const T* data) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  if constexpr (std::is_integral_v<T>) {
    using V =
      irs::simd::Vec<std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>,
                     32 / sizeof(T)>;
    validity_t equal = 0;
    for (idx_t lane = 0; lane < BITS; lane += irs::simd::kLanes<V>) {
      const auto next = irs::simd::Load<V>(data + lane + 1);
      const auto current = irs::simd::Load<V>(data + lane);
      equal |= validity_t(irs::simd::MoveMask(next == current)) << lane;
    }
    return ~equal;
  } else {
    validity_t differs = 0;
    for (idx_t pair = 0; pair < BITS; pair++) {
      differs |= validity_t(!Equals::Operation(data[pair + 1], data[pair]))
                 << pair;
    }
    return differs;
  }
}

template<typename T>
void MarkRunStarts(const T* data, idx_t count, validity_t starts[]) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto pairs = count - 1;
  validity_t carry = 0;
  idx_t word = 0;
  for (; word < pairs / BITS; word++) {
    const auto differs = AdjacentDifferences(data + word * BITS);
    starts[word] |= differs << 1 | carry;
    carry = differs >> (BITS - 1);
  }
  validity_t differs = 0;
  for (idx_t pair = word * BITS; pair < pairs; pair++) {
    differs |= validity_t(!Equals::Operation(data[pair + 1], data[pair]))
               << (pair - word * BITS);
  }
  starts[word] |= differs << 1 | carry;
}

template<typename T>
void MarkRunStarts(const UnifiedVectorFormat& format, idx_t count,
                   validity_t starts[]) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto data = UnifiedVectorFormat::GetData<T>(format);
  if (!format.sel->IsSet() && format.validity.CannotHaveNull()) {
    MarkRunStarts(data, count, starts);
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

bool CanMarkRunStarts(const Vector& vector) {
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    return DictionaryVector::SelVector(vector).IsSet();
  }
  return RunKeyAxis::Contains(vector.GetType().InternalType());
}

void MarkRunStarts(Vector& vector, idx_t count, validity_t starts[]) {
  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    MarkRunStarts(format.sel->data(), count, starts);
    return;
  }
  irs::Resolve<RunKeyAxis>(vector.GetType().InternalType(),
                           [&]<typename T> IRS_FORCE_INLINE {
                             MarkRunStarts<T>(format, count, starts);
                           });
}

}  // namespace

idx_t GroupRuns::Find(DataChunk& groups, idx_t most) {
  if (_skip != 0) {
    _skip--;
    return groups.size();
  }
  const auto runs = Select(groups, most);
  if (runs != groups.size()) {
    _backoff = 1;
    return runs;
  }
  _skip = _backoff;
  _backoff = std::min(_backoff * 2, kMostSkipped);
  return runs;
}

idx_t GroupRuns::Select(DataChunk& groups, idx_t most) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto count = groups.size();
  if (count < 2 || !absl::c_all_of(groups.data, CanMarkRunStarts)) {
    return count;
  }
  const auto words = ValidityMask::EntryCount(count);
  std::fill_n(_bits, words, validity_t(0));
  _bits[0] = 1;
  idx_t runs = 0;
  for (auto& column : groups.data) {
    MarkRunStarts(column, count, _bits);
    runs = 0;
    for (idx_t word = 0; word < words; word++) {
      runs += UnsafeNumericCast<idx_t>(std::popcount(_bits[word]));
    }
    if (runs > most) {
      return count;
    }
  }
  const auto out = _starts.data();
  idx_t run = 0;
  for (idx_t word = 0; word < words; word++) {
    for (auto bits = _bits[word]; bits != 0; bits &= bits - 1) {
      out[run++] = UnsafeNumericCast<sel_t>(
        word * BITS + UnsafeNumericCast<idx_t>(std::countr_zero(bits)));
    }
  }
  out[runs] = UnsafeNumericCast<sel_t>(count);
  return runs;
}

DataChunk& GroupRuns::Groups(DataChunk& groups, idx_t runs) {
  if (_groups.ColumnCount() == 0) {
    _groups.InitializeEmpty(groups.GetTypes());
  }
  _groups.Slice(groups, _starts, runs);
  return _groups;
}

void GroupRuns::ListRows(idx_t runs) {
  const auto* starts = _starts.data();
  for (idx_t run = 0; run < runs; run++) {
    absl::c_fill(std::span(_rows + starts[run], _rows + starts[run + 1]),
                 UnsafeNumericCast<sel_t>(run));
  }
}

}  // namespace duckdb
