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

#include "iresearch/vector/validity_mask.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <bit>
#include <limits>
#include <optional>
#include <span>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/serializer/read_stream.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {
namespace {

std::optional<sel_t> FindOnlyNull(std::span<const validity_t> entries) {
  idx_t with_nulls = 0;
  idx_t at = 0;
  for (idx_t i = 0; i != entries.size(); ++i) {
    const bool has_null = !ValidityMask::AllValid(entries[i]);
    with_nulls += has_null ? 1 : 0;
    at += has_null ? i : 0;
  }
  if (with_nulls == 0) {
    return std::numeric_limits<sel_t>::max();
  }
  if (with_nulls != 1 || !std::has_single_bit(~entries[at])) {
    return std::nullopt;
  }
  return static_cast<sel_t>(at * ValidityMask::BITS_PER_VALUE +
                            std::countr_one(entries[at]));
}

validity_t BitsWithout(sel_t null_row, std::span<const sel_t> rows) {
  using Lanes = irs::simd::U32x16;
  constexpr auto kLanes = irs::simd::kLanes<Lanes>;
  validity_t bits = 0;
  idx_t row = 0;
  for (; row + kLanes <= rows.size(); row += kLanes) {
    const auto lanes = irs::simd::Load<Lanes>(rows.data() + row);
    bits |= validity_t{irs::simd::MoveMask(lanes != null_row)} << row;
  }
  for (; row != rows.size(); ++row) {
    bits |= validity_t{rows[row] != null_row} << row;
  }
  return bits;
}

validity_t BitsAt(const validity_t* entries, std::span<const sel_t> rows) {
  validity_t bits = 0;
  for (idx_t row = 0; row != rows.size(); ++row) {
    const auto at = rows[row];
    bits |= ((entries[at / ValidityMask::BITS_PER_VALUE] >>
              (at % ValidityMask::BITS_PER_VALUE)) &
             1)
            << row;
  }
  return bits;
}

}  // namespace

void ValidityMask::Combine(const Vector& other, idx_t count) {
  UnifiedVectorFormat format;
  other.ToUnifiedFormat(format);
  Combine(format.validity, *format.sel, count);
}

void ValidityMask::Combine(const ValidityMask& other,
                           const SelectionVector& sel, idx_t count) {
  if (other.CannotHaveNull() || !sel.IsSet()) {
    Combine(other, count);
    return;
  }
  ValidityMask selected{count};
  selected.CopySel(other, sel, 0, 0, count);
  Combine(selected, count);
}

void ValidityMask::Combine(const ValidityMask& other, idx_t count) {
  if (other.CannotHaveNull()) {
    // X & 1 = X
    return;
  }
  if (CannotHaveNull()) {
    // 1 & Y = Y
    Initialize(other);
    return;
  }
  if (validity_mask == other.validity_mask) {
    // X & X == X
    return;
  }
  // have to merge
  // create a new validity mask that contains the combined mask
  auto owned_data = std::move(validity_data);
  auto data = GetData();
  auto other_data = other.GetData();

  Initialize(count);
  auto result_data = GetData();

  auto entry_count = ValidityData::EntryCount(count);
  for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
    result_data[entry_idx] = data[entry_idx] & other_data[entry_idx];
  }
}

// LCOV_EXCL_STOP

void ValidityMask::Resize(idx_t new_size) {
  idx_t old_size = capacity;
  if (new_size <= old_size) {
    return;
  }
  capacity = new_size;
  if (validity_mask) {
    auto new_size_count = EntryCount(new_size);
    auto old_size_count = EntryCount(old_size);
    auto new_validity_data = std::make_shared<ValidityBuffer>(new_size);
    auto new_owned_data = new_validity_data->owned_data.get();
    for (idx_t entry_idx = 0; entry_idx < old_size_count; entry_idx++) {
      new_owned_data[entry_idx] = validity_mask[entry_idx];
    }
    for (idx_t entry_idx = old_size_count; entry_idx < new_size_count;
         entry_idx++) {
      new_owned_data[entry_idx] = ValidityData::MAX_ENTRY;
    }
    validity_data = std::move(new_validity_data);
    validity_mask = validity_data->owned_data.get();
  }
}

void ValidityMask::Slice(const ValidityMask& other, idx_t source_offset,
                         idx_t count) {
  if (other.CannotHaveNull()) {
    Reset(std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
    return;
  }
  if (source_offset == 0) {
    Initialize(other);
    return;
  }
  ValidityMask new_mask(count);
  new_mask.SliceInPlace(other, 0, source_offset, count);
  Initialize(new_mask);
}

void ValidityMask::SetInvalidRange(idx_t from, idx_t to) {
  if (from >= to) {
    return;
  }
  D_ASSERT(to <= capacity);
  EnsureWritable();
  auto entry = from / BITS_PER_VALUE;
  const auto last = (to - 1) / BITS_PER_VALUE;
  auto kept = EntryWithValidBits(from % BITS_PER_VALUE);
  for (; entry != last; ++entry) {
    validity_mask[entry] &= kept;
    kept = 0;
  }
  if (const auto ragged = to % BITS_PER_VALUE; ragged != 0) {
    kept |= ValidityBuffer::MAX_ENTRY << ragged;
  }
  validity_mask[last] &= kept;
}

void ValidityMask::IntersectWith(const ValidityMask& other, idx_t count) {
  if (other.CheckAllValid(count)) {
    return;
  }
  EnsureWritable();
  const auto last = (count - 1) / BITS_PER_VALUE;
  for (idx_t entry = 0; entry < last; ++entry) {
    validity_mask[entry] &= other.validity_mask[entry];
  }
  validity_mask[last] &= other.validity_mask[last] |
                         ~EntryWithValidBits(count - last * BITS_PER_VALUE);
}

void ValidityMask::CopySel(const ValidityMask& other,
                           const SelectionVector& sel, idx_t source_offset,
                           idx_t target_offset, idx_t copy_count) {
  if (!other.IsMaskSet() && !IsMaskSet()) {
    // no need to copy anything if neither has any null values
    return;
  }

  if (!sel.IsSet()) {
    SliceInPlace(other, target_offset, source_offset, copy_count);
    return;
  }
  const auto* const source = other.GetData();
  const auto* const selected = sel.data() + source_offset;
  SDB_ASSERT(!source ||
             absl::c_all_of(std::span{selected, copy_count},
                            [&](sel_t row) { return row < other.Capacity(); }));
  const auto entries = EntryCount(other.Capacity());
  const auto only_null = source && entries <= copy_count
                           ? FindOnlyNull({source, entries})
                           : std::nullopt;
  for (idx_t i = 0; i < copy_count;) {
    const idx_t row = target_offset + i;
    const idx_t shift = row % BITS_PER_VALUE;
    const idx_t take = std::min<idx_t>(BITS_PER_VALUE - shift, copy_count - i);
    const auto span = EntryWithValidBits(take);
    const std::span rows{selected + i, take};
    const auto bits = !source     ? span
                      : only_null ? BitsWithout(*only_null, rows)
                                  : BitsAt(source, rows);
    i += take;
    if (!validity_mask) {
      if (bits == span) {
        continue;
      }
      Initialize(capacity);
    }
    auto& entry = validity_mask[row / BITS_PER_VALUE];
    entry = (entry & ~(span << shift)) | (bits << shift);
  }
}

idx_t ValidityMask::SelectValid(const sel_t* rows, const SelectionVector& sel,
                                idx_t begin, idx_t count, sel_t* out) const {
  SDB_ASSERT(count <= STANDARD_VECTOR_SIZE);
  if (CanHaveNull() && !rows && begin == 0) {
    std::array<validity_t, STANDARD_ENTRY_COUNT> room;
    const auto* entries = GetData();
    if (sel.IsSet()) {
      ValidityMask{room.data(), count}.CopySel(*this, sel, 0, 0, count);
      entries = room.data();
    }
    return SelectionVector{out, STANDARD_VECTOR_SIZE}.SelectMask(
      entries, count, sel.IsSet() ? &sel : nullptr);
  }
  idx_t valid = 0;
  for (auto row = begin; row != begin + count; ++row) {
    const auto at = sel.get_index(rows ? rows[row] : row);
    out[valid] = static_cast<sel_t>(at);
    valid += RowIsValid(at) ? 1 : 0;
  }
  return valid;
}

void ValidityMask::SliceInPlace(const ValidityMask& other, idx_t target_offset,
                                idx_t source_offset, idx_t count) {
  if (count == 0 ||
      (CannotHaveNull() &&
       other.CheckAllValid(source_offset + count, source_offset))) {
    return;
  }
  EnsureWritable();
  const idx_t ragged = count % BITS_PER_VALUE;
  const idx_t entire_units = count / BITS_PER_VALUE;
  if (IsAligned(source_offset) && IsAligned(target_offset)) {
    auto target_validity = GetData();
    auto source_validity = other.GetData();
    auto source_offset_entries = EntryCount(source_offset);
    auto target_offset_entries = EntryCount(target_offset);
    if (!source_validity) {
      // if source has no validity mask - set all bytes to 1
      memset(target_validity + target_offset_entries, 0xFF,
             sizeof(validity_t) * entire_units);
    } else {
      memcpy(target_validity + target_offset_entries,
             source_validity + source_offset_entries,
             sizeof(validity_t) * entire_units);
    }
    if (ragged) {
      auto src_entry = source_validity
                         ? source_validity[source_offset_entries + entire_units]
                         : ValidityBuffer::MAX_ENTRY;
      src_entry &= (ValidityBuffer::MAX_ENTRY >> (BITS_PER_VALUE - ragged));

      target_validity += target_offset_entries + entire_units;
      auto tgt_entry = *target_validity;
      tgt_entry &= (ValidityBuffer::MAX_ENTRY << ragged);

      *target_validity = tgt_entry | src_entry;
    }
    return;
  } else if (IsAligned(target_offset) && other.GetData()) {
    // Simple common case where we are shifting into an aligned mask (e.g., 0 in
    // Slice above)
    const idx_t tail = source_offset % BITS_PER_VALUE;
    const idx_t head = BITS_PER_VALUE - tail;
    auto source_validity = other.GetData() + (source_offset / BITS_PER_VALUE);
    auto target_validity = this->GetData() + (target_offset / BITS_PER_VALUE);
    auto src_entry = *source_validity++;
    for (idx_t i = 0; i < entire_units; ++i) {
      // Start with head of previous src
      validity_t tgt_entry = src_entry >> tail;
      src_entry = *source_validity++;
      // Add in tail of current src
      tgt_entry |= (src_entry << head);
      *target_validity++ = tgt_entry;
    }
    // Finish last ragged entry
    if (ragged) {
      // Start with head of previous src
      validity_t tgt_entry = (src_entry >> tail);
      //  Add in the tail of the next src, if head was too small
      if (head < ragged) {
        src_entry = *source_validity++;
        tgt_entry |= (src_entry << head);
      }
      //  Mask off the bits that go past the ragged end
      tgt_entry &= (ValidityBuffer::MAX_ENTRY >> (BITS_PER_VALUE - ragged));
      // Restore the ragged end of the target
      tgt_entry |= *target_validity & (ValidityBuffer::MAX_ENTRY << ragged);
      *target_validity++ = tgt_entry;
    }
    return;
  }

  auto source_validity = other.GetData();
  auto target_validity = GetData();
  idx_t done = 0;
  while (done < count) {
    const idx_t tgt_bit = target_offset + done;
    const idx_t tgt_shift = tgt_bit % BITS_PER_VALUE;
    const idx_t n = std::min<idx_t>(count - done, BITS_PER_VALUE - tgt_shift);
    validity_t bits = ValidityBuffer::MAX_ENTRY;
    if (source_validity) {
      const idx_t src_bit = source_offset + done;
      const idx_t src_entry = src_bit / BITS_PER_VALUE;
      const idx_t src_shift = src_bit % BITS_PER_VALUE;
      bits = source_validity[src_entry] >> src_shift;
      if (src_shift != 0 && src_shift + n > BITS_PER_VALUE) {
        bits |= source_validity[src_entry + 1] << (BITS_PER_VALUE - src_shift);
      }
    }
    const validity_t n_mask = n == BITS_PER_VALUE
                                ? ValidityBuffer::MAX_ENTRY
                                : ((static_cast<validity_t>(1) << n) - 1);
    auto& tgt = target_validity[tgt_bit / BITS_PER_VALUE];
    tgt = (tgt & ~(n_mask << tgt_shift)) | ((bits & n_mask) << tgt_shift);
    done += n;
  }
}

}  // namespace duckdb
