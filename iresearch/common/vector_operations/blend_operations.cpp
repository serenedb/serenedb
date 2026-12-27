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

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <utility>

#include "iresearch/common/bitpacking.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"

namespace duckdb {
namespace {

constexpr idx_t WORD_ROWS = RowMask::WORD_ROWS;

template<typename LANE>
using Block =
  irs::simd::Vec<LANE, std::min<idx_t>(8 * sizeof(LANE), 32 / sizeof(LANE))>;

template<typename LANE, idx_t WIDTH>
IRS_FORCE_INLINE inline auto MarkedLanes(uint64_t rows) {
  static constexpr auto LANE_ROWS = []<size_t... I>(std::index_sequence<I...>) {
    return Block<LANE>{
      static_cast<LANE>(uint64_t(1) << I * sizeof(LANE) / WIDTH)...};
  }(std::make_index_sequence<irs::simd::kLanes<Block<LANE>>>{});
  return ((Block<LANE>{} + static_cast<LANE>(rows)) & LANE_ROWS) != 0;
}

template<typename LANE, idx_t WIDTH>
IRS_FORCE_INLINE inline void BlendWord(const_data_ptr_t source, uint64_t rows,
                                       data_ptr_t target) {
  using Values = Block<LANE>;
  for (idx_t at = 0; at < WORD_ROWS * WIDTH; at += sizeof(Values)) {
    irs::simd::Store(target + at, MarkedLanes<LANE, WIDTH>(rows)
                                    ? irs::simd::Load<Values>(source + at)
                                    : irs::simd::Load<Values>(target + at));
    rows >>= sizeof(Values) / WIDTH;
  }
}

template<typename LANE, idx_t WIDTH = sizeof(LANE)>
void BlendValues(const UnifiedVectorFormat& source, bool is_constant,
                 const RowMask& rows, data_ptr_t target) {
  const auto source_at = [&](idx_t row) {
    return source.data + source.sel->get_index(row) * WIDTH;
  };
  std::array<data_t, WORD_ROWS * WIDTH> gathered;
  const auto gather = [&](idx_t first) {
    for (idx_t i = 0; i < WORD_ROWS; i++) {
      std::memcpy(gathered.data() + i * WIDTH, source_at(first + i), WIDTH);
    }
  };
  const auto full_words = rows.size() / WORD_ROWS;
  if (is_constant && full_words != 0) {
    gather(0);
  }
  for (idx_t word = 0; word < full_words; word++) {
    if (rows.data()[word] == 0) {
      continue;
    }
    const auto first = word * WORD_ROWS;
    const_data_ptr_t values = gathered.data();
    if (!source.sel->IsSet()) {
      values = source.data + first * WIDTH;
    } else if (!is_constant) {
      gather(first);
    }
    BlendWord<LANE, WIDTH>(values, rows.data()[word], target + first * WIDTH);
  }
  if (rows.size() % WORD_ROWS != 0) {
    for (auto rest = rows.data()[full_words]; rest != 0; rest &= rest - 1) {
      const auto row = full_words * WORD_ROWS + std::countr_zero(rest);
      std::memcpy(target + row * WIDTH, source_at(row), WIDTH);
    }
  }
}

}  // namespace

bool VectorOperations::CanBlend(const LogicalType& type) {
  return !type.IsNested();
}

void VectorOperations::Blend(const Vector& source, const RowMask& rows,
                             Vector& target) {
  const auto physical_type = target.GetType().InternalType();
  D_ASSERT(source.GetType().InternalType() == physical_type);
  target.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(target, rows.size());
  const bool is_constant =
    source.GetVectorType() == VectorType::CONSTANT_VECTOR;
  UnifiedVectorFormat format;
  source.ToUnifiedFormat(format);
  auto* data = FlatVector::GetDataMutable(target);
  switch (GetTypeIdSize(physical_type)) {
    case 1:
      BlendValues<uint8_t>(format, is_constant, rows, data);
      break;
    case 2:
      BlendValues<uint16_t>(format, is_constant, rows, data);
      break;
    case 4:
      BlendValues<uint32_t>(format, is_constant, rows, data);
      break;
    case 8:
      BlendValues<uint64_t>(format, is_constant, rows, data);
      break;
    default:
      D_ASSERT(GetTypeIdSize(physical_type) == 16);
      BlendValues<uint64_t, 16>(format, is_constant, rows, data);
      break;
  }
  if (physical_type == PhysicalType::VARCHAR) {
    StringVector::AddHeapReference(target, source);
  }
}

void VectorOperations::SetNull(Vector& target, const RowMask& rows) {
  if (!rows.Any()) {
    return;
  }
  target.SetVectorType(VectorType::FLAT_VECTOR);
  auto& validity = FlatVector::ValidityMutable(target);
  validity.EnsureWritable();
  for (idx_t word = 0; word * WORD_ROWS < rows.size(); word++) {
    validity.GetData()[word] &= ~rows.data()[word];
  }
}

void VectorOperations::SetBooleans(Vector& target, const RowMask& rows) {
  target.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(target, rows.size());
  bitpacking::UnpackValues(const_data_ptr_cast(rows.data()), 0,
                           FlatVector::GetDataMutable<uint8_t>(target),
                           rows.size(), 1);
}

}  // namespace duckdb
