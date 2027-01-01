////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/vector/selection.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <numeric>
#include <span>
#include <string>

#include "iresearch/utils/bits/count_zeros.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "iresearch/utils/system/printer.hpp"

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
  const SelectionVector& sel, idx_t count, idx_t offset) const {
  auto data = std::make_shared<SelectionData>(count);
  auto result_ptr = reinterpret_cast<sel_t*>(data->owned_data.get());
  for (idx_t i = 0; i < count; i++) {
    auto new_idx = sel.get_index(offset + i);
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

template<idx_t SPARSE_ROWS>
idx_t SelectMaskRows(const uint64_t* mask, idx_t count, sel_t* result,
                     auto row_of) {
  idx_t result_count = 0;
  const auto write_word = [&](uint64_t bits, idx_t word) {
    if (UnsafeNumericCast<idx_t>(std::popcount(bits)) <= SPARSE_ROWS) {
      for (; bits != 0; bits &= bits - 1) {
        result[result_count++] =
          row_of(UnsafeNumericCast<sel_t>(word * 64 + std::countr_zero(bits)));
      }
      return;
    }
    for (auto first = UnsafeNumericCast<sel_t>(word * 64); bits != 0;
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

constexpr idx_t WIDE_ROWS = 16;

struct RowsFrom {
  sel_t first;

  sel_t operator()(sel_t row) const noexcept { return first + row; }

#if defined(__x86_64__)
  IRS_TARGET_AVX512 IRS_FORCE_INLINE __m512i At(idx_t row,
                                                __mmask16) const noexcept {
    const auto steps =
      _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
    return _mm512_add_epi32(
      _mm512_set1_epi32(static_cast<int>(first + static_cast<sel_t>(row))),
      steps);
  }
#endif
};

struct RowsIn {
  const sel_t* source;

  sel_t operator()(sel_t row) const noexcept { return source[row]; }

#if defined(__x86_64__)
  IRS_TARGET_AVX512 IRS_FORCE_INLINE __m512i
  At(idx_t row, __mmask16 taken) const noexcept {
    return _mm512_maskz_loadu_epi32(taken, source + row);
  }
#endif
};

#if defined(__x86_64__)
template<typename ROWS>
IRS_TARGET_AVX512 idx_t SelectMaskWide(const uint64_t* mask, idx_t count,
                                       sel_t* result,
                                       const ROWS& rows) noexcept {
  idx_t result_count = 0;
  for (idx_t first = 0; first < count; first += WORD_ROWS) {
    auto bits = mask[first / WORD_ROWS];
    if (count - first < WORD_ROWS) {
      bits &= (uint64_t{1} << (count - first)) - 1;
    }
    for (auto row = first; bits != 0; bits >>= WIDE_ROWS, row += WIDE_ROWS) {
      const auto taken = static_cast<__mmask16>(bits);
      _mm512_storeu_si512(result + result_count, _mm512_maskz_compress_epi32(
                                                   taken, rows.At(row, taken)));
      result_count += static_cast<idx_t>(std::popcount(taken));
    }
  }
  return result_count;
}

IRS_TARGET_AVX512_VBMI2 idx_t SelectMaskBytes(const uint64_t* mask, idx_t count,
                                              sel_t* result,
                                              sel_t first) noexcept {
  alignas(64) static constexpr auto STEPS = [] {
    std::array<uint8_t, WORD_ROWS> steps{};
    std::iota(steps.begin(), steps.end(), uint8_t{0});
    return steps;
  }();
  const auto steps = _mm512_load_si512(STEPS.data());
  idx_t result_count = 0;
  for (idx_t row = 0; row < count; row += WORD_ROWS) {
    auto bits = mask[row / WORD_ROWS];
    if (count - row < WORD_ROWS) {
      bits &= (uint64_t{1} << (count - row)) - 1;
    }
    const auto base =
      _mm512_set1_epi32(static_cast<int>(first + static_cast<sel_t>(row)));
    auto places = _mm512_maskz_compress_epi8(bits, steps);
    const auto rows = static_cast<idx_t>(std::popcount(bits));
    for (idx_t done = 0;;) {
      _mm512_storeu_si512(
        result + result_count + done,
        _mm512_add_epi32(base,
                         _mm512_cvtepu8_epi32(_mm512_castsi512_si128(places))));
      done += WIDE_ROWS;
      if (done >= rows) {
        break;
      }
      places = _mm512_shuffle_i32x4(places, places, 0b111001);
    }
    result_count += rows;
  }
  return result_count;
}
#endif

idx_t SelectMaskRows(const uint64_t* mask, idx_t count, sel_t* result,
                     idx_t capacity, const auto& row_of) {
#if defined(__x86_64__)
  if (irs::HasAvx512() && capacity >= AlignValue<idx_t, WIDE_ROWS>(count)) {
    if constexpr (requires { row_of.first; }) {
      if (irs::HasAvx512Vbmi2()) {
        return SelectMaskBytes(mask, count, result, row_of.first);
      }
    }
    return SelectMaskWide(mask, count, result, row_of);
  }
#endif
  if (capacity >= AlignValue<idx_t, 8>(count)) {
    return SelectMaskRows<SPARSE_WORD_ROWS>(mask, count, result, row_of);
  }
  return SelectMaskRows<WORD_ROWS>(mask, count, result, row_of);
}

}  // namespace

idx_t SelectionVector::SelectMask(const uint64_t* mask, idx_t count,
                                  const SelectionVector* sel) {
  D_ASSERT(count <= capacity);
  if (const auto* source = sel ? sel->data() : nullptr) {
    return SelectMaskRows(mask, count, sel_vector, capacity, RowsIn{source});
  }
  return SelectMaskRows(mask, count, sel_vector, capacity, RowsFrom{0});
}

idx_t SelectionVector::SelectMaskFrom(idx_t at, const uint64_t* mask,
                                      idx_t count, sel_t first) {
  D_ASSERT(at + count <= capacity);
  return SelectMaskRows(mask, count, sel_vector + at, capacity - at,
                        RowsFrom{first});
}

void SelectionVector::Verify(idx_t count, idx_t vector_size) const {
#ifdef DEBUG
  DUCKDB_DEBUG_VERIFY_GUARD();
  D_ASSERT(vector_size >= 1);
  for (idx_t i = 0; i < count; i++) {
    auto index = get_index(i);
    if (index >= vector_size) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Provided SelectionVector is invalid, index ", i, " points to ",
                index, ", which is out of range. the valid range (0-",
                vector_size - 1, ")"));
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
