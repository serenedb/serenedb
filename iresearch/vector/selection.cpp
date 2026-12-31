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
#include <functional>
#include <span>
#include <string>

#include "iresearch/utils/bits/count_zeros.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "iresearch/vector/row_mask.hpp"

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
  if constexpr (MAPPED) {
    std::array<bool, WORD_ROWS> mapped;
    for (idx_t i = 0; i < WORD_ROWS; i++) {
      mapped[i] = matches[selection[first + i]];
    }
    return RowMask::Pack(mapped.data());
  }
  return RowMask::Pack(matches + first);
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
  const auto write_word = [&](uint64_t bits, idx_t word) IRS_FORCE_INLINE {
    auto first = UnsafeNumericCast<sel_t>(word * WORD_ROWS);
    const auto rows = UnsafeNumericCast<idx_t>(std::popcount(bits));
    if (rows <= SPARSE_ROWS) {
      for (; bits != 0; bits &= bits - 1) {
        result[result_count++] =
          row_of(first + UnsafeNumericCast<sel_t>(std::countr_zero(bits)));
      }
      return;
    }
    if (rows == WORD_ROWS) {
      for (idx_t j = 0; j < WORD_ROWS; j++) {
        result[result_count + j] = row_of(first + UnsafeNumericCast<sel_t>(j));
      }
      result_count += WORD_ROWS;
      return;
    }
    for (; bits != 0; bits >>= 8, first += 8) {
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

idx_t SelectMaskRows(const uint64_t* mask, idx_t count, sel_t* result,
                     idx_t capacity, auto row_of) {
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
    return SelectMaskRows(mask, count, sel_vector, capacity,
                          [source](sel_t row) { return source[row]; });
  }
  return SelectMaskRows(mask, count, sel_vector, capacity, std::identity{});
}

idx_t SelectionVector::SelectMaskFrom(idx_t at, const uint64_t* mask,
                                      idx_t count, sel_t first) {
  D_ASSERT(at + count <= capacity);
  return SelectMaskRows(mask, count, sel_vector + at, capacity - at,
                        [first](sel_t row) { return first + row; });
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
