////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/types/selection_vector.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <span>
#include <string>

#include "iresearch/common/bit_utils.hpp"
#include "iresearch/common/printer.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/ordering/radix_sort.hpp"
#include "iresearch/utils/simd.hpp"

namespace duckdb {

SelectionData::SelectionData(idx_t count) {
  owned_data = Allocator::DefaultAllocator().Allocate(
    std::max<idx_t>(count, 1) * sizeof(sel_t));
#ifdef DEBUG
  auto data_ptr = reinterpret_cast<sel_t*>(owned_data.get());
  for (idx_t i = 0; i < count; i++) {
    data_ptr[i] = std::numeric_limits<sel_t>::max();
  }
#endif
}

SelectionData::~SelectionData() = default;

namespace {

constexpr idx_t WORD_ROWS = 64;

template<bool MAPPED>
uint64_t MatchMask(const bool* matches, const sel_t* selection,
                   const idx_t first) {
  using Flags = irs::simd::U8x32;
  std::array<bool, WORD_ROWS> mapped;
  const auto* flags = matches + first;
  if constexpr (MAPPED) {
    for (idx_t i = 0; i < WORD_ROWS; i++) {
      mapped[i] = matches[selection[first + i]];
    }
    flags = mapped.data();
  }
  const auto low = irs::simd::MoveMask(irs::simd::Load<Flags>(flags) != 0);
  const auto high =
    irs::simd::MoveMask(irs::simd::Load<Flags>(flags + sizeof(Flags)) != 0);
  return uint64_t(low) | (uint64_t(high) << sizeof(Flags));
}

template<bool MAPPED, bool HAS_TRUE, bool HAS_FALSE>
idx_t SelectMatches(const bool* matches, const sel_t* selection,
                    const idx_t count, sel_t* true_result, sel_t* false_result,
                    const idx_t offset) {
  idx_t true_count = 0;
  idx_t i = 0;
  for (; i + WORD_ROWS <= count; i += WORD_ROWS) {
    const auto mask = MatchMask<MAPPED>(matches, selection, i);
    const auto base = UnsafeNumericCast<sel_t>(offset + i);
    if constexpr (HAS_TRUE) {
      irs::MaterializeBits(base, mask, true_result + true_count);
    }
    if constexpr (HAS_FALSE) {
      irs::MaterializeBits(base, ~mask, false_result + (i - true_count));
    }
    true_count += UnsafeNumericCast<idx_t>(std::popcount(mask));
  }
  for (; i < count; i++) {
    const auto row = UnsafeNumericCast<sel_t>(offset + i);
    if constexpr (HAS_TRUE) {
      true_result[true_count] = row;
    }
    if constexpr (HAS_FALSE) {
      false_result[i - true_count] = row;
    }
    true_count += matches[MAPPED ? selection[i] : i];
  }
  return true_count;
}

}  // namespace

idx_t SelectionVector::SelectFromBoolean(
  const bool* matches, optional_ptr<const SelectionVector> match_sel,
  idx_t count, std::span<sel_t> true_sel, std::span<sel_t> false_sel,
  idx_t offset) {
  if (count == 0) {
    return 0;
  }
  const auto true_result = true_sel.data();
  const auto false_result = false_sel.data();
  const auto selection = match_sel ? match_sel->data() : nullptr;
  D_ASSERT(true_result || false_result);
  D_ASSERT(!true_result || count <= true_sel.size());
  D_ASSERT(!false_result || count <= false_sel.size());
  D_ASSERT(!selection || count <= match_sel->Capacity());
  return irs::Resolve(selection, [&]<bool MAPPED> {
    return irs::Resolve(true_result, [&]<bool HAS_TRUE> {
      return irs::Resolve(false_result, [&]<bool HAS_FALSE> {
        return SelectMatches<MAPPED, HAS_TRUE, HAS_FALSE>(
          matches, selection, count, true_result, false_result, offset);
      });
    });
  });
}

void SelectionVector::Sort(idx_t count) {
  irs::ordering::RadixSortInPlace(
    std::span<sel_t>{sel_vector, count},
    irs::ordering::OneWord{[](const sel_t row) { return row; }});
}

// LCOV_EXCL_STOP

std::shared_ptr<SelectionData> SelectionVector::Slice(
  const SelectionVector& sel, idx_t count) const {
  auto data = std::make_shared<SelectionData>(count);
  auto result_ptr = reinterpret_cast<sel_t*>(data->owned_data.get());
  // for every element, we perform result[i] = target[new[i]]
  for (idx_t i = 0; i < count; i++) {
    auto new_idx = sel.get_index(i);
    auto idx = this->get_index(new_idx);
    result_ptr[i] = UnsafeNumericCast<sel_t>(idx);
  }
  return data;
}

idx_t SelectionVector::SliceInPlace(const SelectionVector& source,
                                    idx_t count) {
  for (idx_t i = 0; i < count; ++i) {
    set_index(i, get_index(source.get_index(i)));
  }

  return count;
}

namespace {

constexpr idx_t SPARSE_WORD_ROWS = 4;

template<bool MAPPED, idx_t SPARSE_ROWS>
idx_t SelectMaskRows(const uint64_t* mask, idx_t count, sel_t* result,
                     const sel_t* source, sel_t offset) {
  const auto row_of = [&](sel_t row) {
    if constexpr (MAPPED) {
      return source[row];
    } else {
      return row;
    }
  };
  idx_t result_count = 0;
  const auto write_word = [&](uint64_t bits, idx_t word) {
    if (UnsafeNumericCast<idx_t>(std::popcount(bits)) <= SPARSE_ROWS) {
      for (; bits != 0; bits &= bits - 1) {
        result[result_count++] = row_of(UnsafeNumericCast<sel_t>(
          offset + word * 64 + std::countr_zero(bits)));
      }
      return;
    }
    for (auto first = UnsafeNumericCast<sel_t>(offset + word * 64); bits != 0;
         bits >>= 8, first += 8) {
      const auto& positions = SET_BIT_POSITIONS[bits & 0xFF];
      for (idx_t j = 0; j < 8; j++) {
        result[result_count + j] = row_of(first + positions[j]);
      }
      result_count += UnsafeNumericCast<idx_t>(std::popcount(bits & 0xFF));
    }
  };
  const auto full_words = count / 64;
  for (idx_t word = 0; word < full_words; word++) {
    write_word(mask[word], word);
  }
  if (count % 64 != 0) {
    write_word(mask[full_words] & ((uint64_t(1) << (count % 64)) - 1),
               full_words);
  }
  return result_count;
}

}  // namespace

idx_t SelectionVector::SelectMask(const uint64_t* mask, idx_t count,
                                  const SelectionVector* sel) {
  D_ASSERT(count <= capacity);
  const auto* source = sel ? sel->data() : nullptr;
  if (capacity >= AlignValue<idx_t, 8>(count)) {
    return source ? SelectMaskRows<true, SPARSE_WORD_ROWS>(
                      mask, count, sel_vector, source, 0)
                  : SelectMaskRows<false, SPARSE_WORD_ROWS>(
                      mask, count, sel_vector, nullptr, 0);
  }
  return source
           ? SelectMaskRows<true, WORD_ROWS>(mask, count, sel_vector, source, 0)
           : SelectMaskRows<false, WORD_ROWS>(mask, count, sel_vector, nullptr,
                                              0);
}

idx_t SelectionVector::SelectMaskFrom(idx_t at, const uint64_t* mask,
                                      idx_t count, sel_t first) {
  D_ASSERT(at + count <= capacity);
  if (capacity - at >= AlignValue<idx_t, 8>(count)) {
    return SelectMaskRows<false, SPARSE_WORD_ROWS>(mask, count, sel_vector + at,
                                                   nullptr, first);
  }
  return SelectMaskRows<false, WORD_ROWS>(mask, count, sel_vector + at, nullptr,
                                          first);
}

void SelectionVector::Verify(idx_t count, idx_t vector_size) const {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  D_ASSERT(vector_size >= 1);
  for (idx_t i = 0; i < count; i++) {
    auto index = get_index(i);
    if (index >= vector_size) {
      throw InternalException(
        "Provided SelectionVector is invalid, index %d points to %d, which is "
        "out of range. "
        "the valid range (0-%d)",
        i, index, vector_size - 1);
    }
  }
#endif
}

idx_t SelectionVector::GetAllocationSize() const {
  if (!selection_data) {
    return 0;
  }
  return selection_data->owned_data.GetSize();
}

}  // namespace duckdb
