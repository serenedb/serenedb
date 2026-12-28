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

#include "server/execution/join/perfect_hash_join_table.hpp"

#include <array>
#include <bit>
#include <new>

#include "iresearch/utils/meta/dispatch.hpp"
#include "server/execution/aggregate/ht_entry.hpp"
#include "server/execution/collection/key_type_axis.hpp"
#include "server/execution/collection/tuple_data_layout.hpp"

namespace duckdb {

PerfectHashJoinTable::~PerfectHashJoinTable() = default;

void PerfectHashJoinTable::InitializeEntries(idx_t from, idx_t to) {
  memset(entries.get() + from * sizeof(uint64_t), 0,
         (to - from) * sizeof(uint64_t));
  if (track_matches) {
    static_assert(sizeof(std::atomic<uint64_t>) == sizeof(uint64_t),
                  "Bitmap words must hold atomic flags");
    auto matches = GetMatchEntries();
    for (idx_t i = from; i < to; i++) {
      new (&matches[i]) std::atomic<uint64_t>(0);
    }
  }
}

idx_t PerfectHashJoinTable::GetRowsInKeyOrder(
  std::span<data_ptr_t> rows) const {
  D_ASSERT(type == Type::ROWS);
  idx_t count = 0;
  for (const auto entry : GetEntries()) {
    if (entry) {
      rows[count++] = cast_uint64_to_pointer(entry);
    }
  }
  return count;
}

void PerfectHashJoinTable::ConvertToDictionary(Allocator& allocator,
                                               idx_t pointer_offset) {
  D_ASSERT(type == Type::ROWS);
  const auto directory = GetEntries();
  const auto word_count = (directory.size() + 63) / 64;
  auto ranks = allocator.Allocate(word_count * 2 * sizeof(uint64_t));
  auto words = reinterpret_cast<uint64_t*>(ranks.get());
  uint64_t position = 0;
  bool dense = true;
  for (idx_t word = 0; word < word_count; word++) {
    uint64_t bits = 0;
    words[2 * word + 1] = position;
    for (idx_t slot = word * 64;
         slot < std::min<idx_t>(directory.size(), (word + 1) * 64); slot++) {
      if (directory[slot]) {
        D_ASSERT(Load<uint32_t>(cast_uint64_to_pointer(directory[slot]) +
                                pointer_offset) == position);
        dense = dense && slot == position;
        bits |= static_cast<uint64_t>(1) << (slot % 64);
        position++;
      }
    }
    words[2 * word] = bits;
  }
  dense_slots = dense ? position : 0;
  entries = std::move(ranks);
  type = Type::DICTIONARY;
}

namespace {

template<typename T>
IRS_FORCE_INLINE uhugeint_t KeyDistance(T high, T low) {
  if constexpr (sizeof(T) == sizeof(uhugeint_t)) {
    return uhugeint_t(static_cast<uint64_t>(high.upper), high.lower) -
           uhugeint_t(static_cast<uint64_t>(low.upper), low.lower);
  } else {
    return uhugeint_t(0,
                      static_cast<uint64_t>(high) - static_cast<uint64_t>(low));
  }
}

IRS_FORCE_INLINE void SetBitShared(std::atomic<uint64_t>& word, uint64_t mask) {
  if (!(word.load(std::memory_order_relaxed) & mask)) {
    word.fetch_or(mask, std::memory_order_relaxed);
  }
}

template<typename T>
class TypedPerfectHashJoinTable final : public PerfectHashJoinTable {
 public:
  TypedPerfectHashJoinTable(Type type, bool nulls_equal, bool track_matches)
    : PerfectHashJoinTable(type, nulls_equal, track_matches) {}

  void UpdateBounds(const Vector& keys) final {
    if (range_too_large) {
      return;
    }
    const auto values = keys.Values<T>();
    const auto count = keys.GetVectorType() == VectorType::CONSTANT_VECTOR
                         ? std::min<idx_t>(keys.size(), 1)
                         : keys.size();
    auto chunk_min = NumericLimits<T>::Maximum();
    auto chunk_max = NumericLimits<T>::Minimum();
    irs::Resolve(values.CanHaveNull(), [&]<bool HAS_NULL> {
      for (idx_t i = 0; i < count; i++) {
        const auto entry = values[i];
        if (HAS_NULL && !entry.IsValid()) {
          continue;
        }
        const auto value = entry.GetValueUnsafe();
        chunk_min = std::min(chunk_min, value);
        chunk_max = std::max(chunk_max, value);
      }
    });
    if (chunk_min <= chunk_max) {
      WidenBounds(chunk_min, chunk_max);
      CheckRange();
    }
  }

  void MergeBounds(const PerfectHashJoinTable& other_p) final {
    auto& other = static_cast<const TypedPerfectHashJoinTable&>(other_p);
    range_too_large = range_too_large || other.range_too_large;
    if (!range_too_large && other.has_bounds) {
      WidenBounds(other.min, other.max);
      CheckRange();
    }
  }

  idx_t EstimateSize(idx_t build_count, idx_t pointer_table_size) const final {
    if (range_too_large || build_count == 0) {
      return 0;
    }
    // Reserve one additional slot for NULL, including an all-NULL build.
    const auto slots = has_bounds ? KeyDistance(max, min).lower + 2 : 1;
    const auto bytes = IsBitmap() ? ((slots + 63) / 64) * sizeof(uint64_t)
                                  : slots * sizeof(uint64_t);
    const auto budget =
      IsBitmap() && !track_matches
        ? std::min<idx_t>(GetMaxBytes() / sizeof(uint64_t), build_count) *
            sizeof(uint64_t)
        : std::min<idx_t>(GetMaxBytes(), pointer_table_size);
    if (bytes > budget / (track_matches ? 2 : 1)) {
      return 0;
    }
    return bytes * (track_matches ? 2 : 1);
  }

  bool Initialize(Allocator& allocator, idx_t build_count,
                  idx_t pointer_table_size) final {
    const auto size = EstimateSize(build_count, pointer_table_size);
    if (!size) {
      return false;
    }
    domain_size = has_bounds ? KeyDistance(max, min).lower + 1 : 0;
    const auto bytes = size / (track_matches ? 2 : 1);
    entries = allocator.TryAllocateHuge(bytes);
    if (track_matches) {
      match_entries = allocator.TryAllocateHuge(bytes);
    }
    return true;
  }

  bool Insert(const Vector& rows, const TupleDataLayout& layout,
              idx_t pointer_offset, optional_ptr<const JoinChainRule> rule,
              bool parallel) final {
    return irs::Resolve(parallel, [&]<bool PARALLEL> {
      if (rule) {
        InsertDecidingRows<PARALLEL>(rows, layout, pointer_offset, *rule);
        return false;
      }
      return irs::Resolve(IsBitmap(), [&]<bool BITMAP> IRS_FORCE_INLINE {
        return InsertRows<BITMAP, PARALLEL>(rows, layout, pointer_offset);
      });
    });
  }

  void GetRowPointers(const Vector& keys,
                      optional_ptr<const SelectionVector> sel, idx_t& count,
                      Vector& pointers, SelectionVector& matches) const final {
    D_ASSERT(GetType() == Type::ROWS);
    Slots slots;
    FindSlots(keys.Values<T>(), sel, count, slots);
    FlatVector::SetSize(pointers, count_t(keys.size()));
    const auto directory = GetEntries().data();
    const auto result = FlatVector::GetDataMutable<data_ptr_t>(pointers);
    count = irs::Resolve(sel && sel->IsSet(), [&]<bool HAS_SEL> {
      idx_t match_count = 0;
      for (idx_t i = 0; i < count; i++) {
        const auto row = HAS_SEL ? sel->get_index_unsafe(i) : i;
        const auto slot = slots[i];
        const auto pointer =
          directory[slot & ~MISS_BIT] & -static_cast<uint64_t>(slot < MISS_BIT);
        result[row] = cast_uint64_to_pointer(pointer);
        matches.AppendIf(match_count, row, pointer != 0);
      }
      return match_count;
    });
  }

  idx_t ProbeMembership(const Vector& keys,
                        std::unique_ptr<bool[]>& found_match) const final {
    D_ASSERT(IsBitmap());
    const auto count = keys.size();
    Slots slots;
    FindSlots(keys.Values<T>(), nullptr, count, slots);
    const auto words = GetEntries().data();
    const auto found_rows = found_match.get();
    return irs::Resolve(track_matches, [&]<bool TRACK_MATCHES> {
      const auto matches = TRACK_MATCHES ? GetMatchEntries().data() : nullptr;
      idx_t match_count = 0;
      VisitPrefetched(
        count, ShouldPrefetch(slots, count),
        [&](idx_t i) { return &words[SlotWord(slots[i])]; },
        [&](idx_t i) {
          const auto slot = slots[i];
          const bool found =
            (words[SlotWord(slot)] >> (slot % 64)) & (slot < MISS_BIT);
          if (TRACK_MATCHES && found) {
            SetBitShared(matches[SlotWord(slot)], uint64_t{1} << (slot % 64));
          }
          found_rows[i] = found;
          match_count += found;
        });
      return match_count;
    });
  }

  idx_t SelectMatches(std::span<const data_ptr_t> rows,
                      const TupleDataLayout& layout, idx_t& offset,
                      std::span<data_ptr_t> result, bool matched) const final {
    const auto matches = GetMatchEntries().data();
    const auto key_offset = layout.GetOffsets()[0];
    const auto column_count = layout.ColumnCount();
    idx_t count = 0;
    while (offset < rows.size() && count < result.size()) {
      const auto row = rows[offset++];
      const auto valid =
        TemplatedValidityMask<uint8_t>(row, column_count).RowIsValid(0);
      const auto slot =
        valid ? GetIndex(Load<T>(row + key_offset)) : domain_size;
      const auto found =
        ((matches[slot / 64].load(std::memory_order_relaxed) >> (slot % 64)) &
         1) != 0;
      result[count] = row;
      count += found == matched;
    }
    return count;
  }

  idx_t ProbeDictionary(const Vector& keys, SelectionVector& probe_sel,
                        SelectionVector& build_sel) const final {
    D_ASSERT(GetType() == Type::DICTIONARY);
    const auto key_count = keys.size();
    Slots slots;
    FindSlots(keys.Values<T>(), nullptr, key_count, slots);
    const auto probe = probe_sel.data();
    const auto build = build_sel.data();
    idx_t count = 0;
    if (const auto dense = dense_slots) {
      for (idx_t i = 0; i < key_count; i++) {
        const auto slot = slots[i];
        probe[count] = UnsafeNumericCast<sel_t>(i);
        build[count] = slot;
        count += slot < dense;
      }
      return count;
    }
    const auto words = GetEntries().data();
    for (idx_t i = 0; i < key_count; i++) {
      const auto slot = slots[i];
      const auto word = 2 * SlotWord(slot);
      const auto bit = slot % 64;
      const auto bits = words[word];
      probe[count] = UnsafeNumericCast<sel_t>(i);
      build[count] = UnsafeNumericCast<sel_t>(
        words[word + 1] + std::popcount(bits & ((uint64_t{1} << bit) - 1)));
      count += (bits >> bit) & (slot < MISS_BIT);
    }
    return count;
  }

 private:
  using Slots = std::array<uint32_t, STANDARD_VECTOR_SIZE>;

  void VisitSlots(const Vector& rows, const TupleDataLayout& layout,
                  auto&& visit) const {
    const auto key_offset = layout.GetOffsets()[0];
    const auto column_count = layout.ColumnCount();
    for (auto entry : rows.Values<data_ptr_t>()) {
      const auto row = entry.GetValue();
      const auto valid =
        TemplatedValidityMask<uint8_t>(row, column_count).RowIsValid(0);
      if (!valid && !nulls_equal) {
        continue;
      }
      const auto slot =
        valid ? GetIndex(Load<T>(row + key_offset)) : domain_size;
      D_ASSERT(slot <= domain_size);
      visit(row, slot);
    }
  }

  template<bool PARALLEL>
  void InsertDecidingRows(const Vector& rows, const TupleDataLayout& layout,
                          const idx_t pointer_offset,
                          const JoinChainRule& rule) {
    using Target = JoinChainRule::Target<uint64_t>;
    const auto directory = GetAtomicEntries().data();
    std::array<data_ptr_t, STANDARD_VECTOR_SIZE> inserted;
    Slots slots;
    idx_t count = 0;
    VisitSlots(rows, layout, [&](const data_ptr_t row, const auto slot) {
      const auto kept =
        cast_uint64_to_pointer(directory[slot].load(std::memory_order_relaxed));
      __builtin_prefetch(kept ? kept : row);
      inserted[count] = row;
      slots[count++] = UnsafeNumericCast<uint32_t>(slot);
    });
    rule.InsertDecidingRows<PARALLEL>(
      count, pointer_offset,
      [&](const idx_t i) IRS_FORCE_INLINE {
        const auto row = inserted[i];
        return Target{directory[slots[i]], cast_pointer_to_uint64(row), row};
      },
      [](const uint64_t entry) { return cast_uint64_to_pointer(entry); });
  }

  template<bool BITMAP, bool PARALLEL>
  bool InsertRows(const Vector& rows, const TupleDataLayout& layout,
                  const idx_t pointer_offset) {
    const auto directory = GetEntries().data();
    const auto atomic_directory = GetAtomicEntries().data();
    bool has_chains = false;
    VisitSlots(rows, layout, [&](const data_ptr_t row, const auto slot) {
      if constexpr (BITMAP) {
        const auto mask = uint64_t{1} << (slot % 64);
        if constexpr (PARALLEL) {
          SetBitShared(atomic_directory[slot / 64], mask);
        } else {
          directory[slot / 64] |= mask;
        }
      } else {
        const auto pointer = cast_pointer_to_uint64(row);
        const auto previous = PARALLEL
                                ? atomic_directory[slot].exchange(
                                    pointer, std::memory_order_relaxed)
                                : std::exchange(directory[slot], pointer);
        Store<uint64_t>(previous, row + pointer_offset);
        has_chains |= previous != 0;
      }
    });
    return has_chains;
  }

  //! The slot of every key: NULL has the one after the domain, a key outside
  //! the domain has only the high bit set, so that its word is zero.
  void FindSlots(const VectorIterator<T>& keys,
                 optional_ptr<const SelectionVector> sel, const idx_t count,
                 Slots& slots) const {
    D_ASSERT(count <= STANDARD_VECTOR_SIZE);
    const auto low = min;
    const auto size = domain_size;
    irs::Resolve(keys.CanHaveNull(), [&]<bool HAS_NULL> IRS_FORCE_INLINE {
      irs::Resolve(sel && sel->IsSet(), [&]<bool HAS_SEL> {
        for (idx_t i = 0; i < count; i++) {
          const auto entry = keys[HAS_SEL ? sel->get_index_unsafe(i) : i];
          if (HAS_NULL && !entry.IsValid()) {
            slots[i] = UnsafeNumericCast<uint32_t>(size);
            continue;
          }
          // Unsigned distance rejects keys outside the bounded domain.
          const auto distance = KeyDistance(entry.GetValueUnsafe(), low);
          const auto valid = (distance.upper == 0) & (distance.lower < size);
          slots[i] = valid ? static_cast<uint32_t>(distance.lower) : MISS_BIT;
        }
      });
    });
  }

  static idx_t SlotWord(uint32_t slot) { return (slot & ~MISS_BIT) / 64; }

  bool ShouldPrefetch(const Slots& slots, const idx_t count) const {
    if (count < PREFETCH_MIN_COUNT ||
        EntryCount() * sizeof(uint64_t) <= PREFETCH_MIN_BYTES) {
      return false;
    }
    constexpr idx_t SAMPLE_COUNT = 32;
    std::array<idx_t, SAMPLE_COUNT> sampled_words;
    idx_t sample_count = 0;
    idx_t word_variation = 0;
    const auto step = (count + SAMPLE_COUNT - 1) / SAMPLE_COUNT;
    idx_t min_word = EntryCount();
    idx_t max_word = 0;
    for (idx_t i = 0; i < count; i += step) {
      if (slots[i] >= domain_size) {
        continue;
      }
      const auto word = SlotWord(slots[i]);
      // Reject repeated sampled words to avoid prefetching hot keys.
      for (idx_t j = 0; j < sample_count; j++) {
        if (sampled_words[j] == word) {
          return false;
        }
      }
      sampled_words[sample_count++] = word;
      word_variation |= word ^ sampled_words[0];
      min_word = std::min(min_word, word);
      max_word = std::max(max_word, word);
    }
    if (sample_count < SAMPLE_COUNT / 2) {
      return false;
    }
    // Estimate distinct words after accounting for power-of-two spacing.
    D_ASSERT(word_variation != 0);
    const auto word_stride =
      word_variation & (static_cast<idx_t>(0) - word_variation);
    return (max_word - min_word) / word_stride >=
           PREFETCH_MIN_BYTES / sizeof(uint64_t);
  }

  void WidenBounds(T new_min, T new_max) {
    min = has_bounds ? std::min(min, new_min) : new_min;
    max = has_bounds ? std::max(max, new_max) : new_max;
    has_bounds = true;
  }

  void CheckRange() {
    const auto max_slots = IsBitmap()
                             ? GetMaxBytes() * 8 / (track_matches ? 2 : 1)
                             : GetMaxBytes() / sizeof(uint64_t);
    range_too_large =
      KeyDistance(max, min) >= static_cast<uhugeint_t>(max_slots - 1);
  }

  idx_t GetIndex(T value) const {
    D_ASSERT(has_bounds && value >= min && value <= max);
    return KeyDistance(value, min).lower;
  }

  idx_t GetMaxBytes() const {
    return IsBitmap() ? MAX_BITMAP_BYTES : MAX_BYTES;
  }

  static constexpr idx_t MAX_BITMAP_BYTES = 64ULL * 1024ULL * 1024ULL;
  static constexpr uint32_t MISS_BIT = static_cast<uint32_t>(1) << 31;
  static_assert(MAX_BITMAP_BYTES * 8 < MISS_BIT,
                "Bitmap slots must leave the high bit available");
  static_assert(MAX_BYTES / sizeof(uint64_t) < MISS_BIT,
                "Directory slots must leave the high bit available");
  bool has_bounds = false;
  bool range_too_large = false;
  T min{};
  T max{};
  idx_t domain_size = 0;
};

using PerfectHashKeyAxis =
  KeyTypeAxis<PhysicalType::INT8, PhysicalType::INT16, PhysicalType::INT32,
              PhysicalType::INT64, PhysicalType::INT128, PhysicalType::UINT8,
              PhysicalType::UINT16, PhysicalType::UINT32, PhysicalType::UINT64,
              PhysicalType::UINT128>;

}  // namespace

std::unique_ptr<PerfectHashJoinTable> PerfectHashJoinTable::Create(
  PhysicalType key_type, Type type, bool nulls_equal, bool track_matches) {
  if (!PerfectHashKeyAxis::Contains(key_type)) {
    return nullptr;
  }
  return irs::Resolve<PerfectHashKeyAxis>(
    key_type, [&]<typename T> -> std::unique_ptr<PerfectHashJoinTable> {
      return std::make_unique<TypedPerfectHashJoinTable<T>>(type, nulls_equal,
                                                            track_matches);
    });
}

}  // namespace duckdb
