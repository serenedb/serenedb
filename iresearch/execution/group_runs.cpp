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
void MarkRunStarts(const T* data, const ValidityMask& validity, idx_t count,
                   validity_t starts[]) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto pairs = count - 1;
  const bool nullable = validity.CanHaveNull();
  const auto with_nulls = [&](validity_t differs, idx_t word) {
    if (!nullable) {
      return differs;
    }
    const auto current = validity.GetValidityEntry(word);
    auto next = current >> 1;
    if ((word + 1) * BITS < count) {
      next |= validity.GetValidityEntry(word + 1) << (BITS - 1);
    }
    return (current ^ next) | (current & next & differs);
  };
  validity_t carry = 0;
  idx_t word = 0;
  for (; word < pairs / BITS; word++) {
    const auto differs =
      with_nulls(AdjacentDifferences(data + word * BITS), word);
    starts[word] |= differs << 1 | carry;
    carry = differs >> (BITS - 1);
  }
  validity_t differs = 0;
  for (idx_t pair = word * BITS; pair < pairs; pair++) {
    differs |= validity_t(!Equals::Operation(data[pair + 1], data[pair]))
               << (pair - word * BITS);
  }
  differs =
    with_nulls(differs, word) & ((validity_t(1) << (pairs - word * BITS)) - 1);
  starts[word] |= differs << 1 | carry;
}

template<typename T>
void MarkRunStarts(const UnifiedVectorFormat& format, idx_t count,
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

bool CanMarkRunStarts(const Vector& vector) {
  switch (vector.GetVectorType()) {
    case VectorType::CONSTANT_VECTOR:
      return true;
    case VectorType::DICTIONARY_VECTOR:
      return DictionaryVector::SelVector(vector).IsSet();
    default:
      return GroupRuns::Supports(vector.GetType().InternalType());
  }
}

void MarkRunStarts(Vector& vector, idx_t count, validity_t starts[]) {
  if (vector.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return;
  }
  UnifiedVectorFormat format;
  vector.ToUnifiedFormat(format);
  if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    MarkRunStarts(format.sel->data(), {}, count, starts);
    return;
  }
  irs::Resolve<RunKeyAxis>(vector.GetType().InternalType(),
                           [&]<typename T> IRS_FORCE_INLINE {
                             MarkRunStarts<T>(format, count, starts);
                           });
}

}  // namespace

std::optional<idx_t> GroupRuns::Find(DataChunk& groups, idx_t most) {
  if (_skip != 0) {
    _skip--;
    return std::nullopt;
  }
  const auto runs = Select(groups, most);
  if (runs) {
    _backoff = 1;
    return runs;
  }
  _skip = _backoff;
  _backoff = std::min(_backoff * 2, kMostSkipped);
  return std::nullopt;
}

bool GroupRuns::Supports(PhysicalType type) {
  return RunKeyAxis::Contains(type);
}

std::optional<idx_t> GroupRuns::Mark(DataChunk& groups, idx_t most,
                                     validity_t starts[]) {
  const auto count = groups.size();
  if (count < 2 || !absl::c_all_of(groups.data, CanMarkRunStarts)) {
    return std::nullopt;
  }
  const auto words = ValidityMask::EntryCount(count);
  std::fill_n(starts, words, validity_t(0));
  starts[0] = 1;
  idx_t runs = 0;
  for (auto& column : groups.data) {
    MarkRunStarts(column, count, starts);
    runs = 0;
    for (idx_t word = 0; word < words; word++) {
      runs += UnsafeNumericCast<idx_t>(std::popcount(starts[word]));
    }
    if (runs > most || runs == count) {
      return std::nullopt;
    }
  }
  return runs;
}

std::optional<idx_t> GroupRuns::Select(DataChunk& groups, idx_t most) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  const auto runs = Mark(groups, most, _bits);
  if (!runs) {
    return std::nullopt;
  }
  const auto count = groups.size();
  const auto words = ValidityMask::EntryCount(count);
  if (!_starts.IsSet()) {
    _starts.Initialize(STANDARD_VECTOR_SIZE);
  }
  const auto out = _starts.data();
  idx_t run = 0;
  for (idx_t word = 0; word < words; word++) {
    for (auto bits = _bits[word]; bits != 0; bits &= bits - 1) {
      out[run++] = UnsafeNumericCast<sel_t>(
        word * BITS + UnsafeNumericCast<idx_t>(std::countr_zero(bits)));
    }
  }
  out[*runs] = UnsafeNumericCast<sel_t>(count);
  return runs;
}

DataChunk& GroupRuns::Groups(DataChunk& groups, idx_t runs) {
  if (_groups.ColumnCount() == 0) {
    _groups.InitializeEmpty(groups.GetTypes());
  }
  _groups.Slice(groups, _starts, runs);
  return _groups;
}

}  // namespace duckdb
