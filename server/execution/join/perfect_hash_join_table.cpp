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

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <new>
#include <utility>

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

void PerfectHashJoinTable::StartRuns() {
  D_ASSERT(type == Type::RUNS);
  uint32_t start = 0;
  for (auto& offset : GetOffsets().subspan(1)) {
    start += std::exchange(offset, start);
  }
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

template<typename T>
T LowerKey(T key, uint64_t distance) {
  if constexpr (sizeof(T) == sizeof(uhugeint_t)) {
    return key - T(distance);
  } else {
    return static_cast<T>(static_cast<uint64_t>(key) - distance);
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
    const auto bytes = [&] -> idx_t {
      switch (GetType()) {
        case Type::BITMAP:
          return ((slots + 63) / 64) * sizeof(uint64_t);
        case Type::RUNS:
          return AlignValue((slots + 2) * sizeof(uint32_t));
        case Type::ROWS:
        case Type::DICTIONARY:
          return slots * sizeof(uint64_t);
      }
    }();
    const auto budget =
      IsBitmap() && !track_matches
        ? std::min<idx_t>(MAX_BYTES / sizeof(uint64_t), build_count) *
            sizeof(uint64_t)
        : std::min<idx_t>(MAX_BYTES, pointer_table_size);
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
    entries = allocator.Allocate(bytes);
    if (track_matches) {
      match_entries = allocator.Allocate(bytes);
    }
    return true;
  }

  bool Insert(const Vector& rows, const TupleDataLayout& layout,
              idx_t pointer_offset, bool parallel) final {
    std::array<data_ptr_t, STANDARD_VECTOR_SIZE> found;
    Slots slots;
    const auto count = FindRowSlots(rows, layout, found, slots);
    return irs::Resolve(parallel, [&]<bool PARALLEL> {
      switch (GetType()) {
        case Type::BITMAP:
          InsertBits<PARALLEL>(slots, count);
          return false;
        case Type::RUNS: {
          const auto counts = GetOffsets().data() + 1;
          VisitSlots(slots, count, counts,
                     [&](idx_t begin, idx_t end, uint32_t& rows_of_key) {
                       Add<PARALLEL>(rows_of_key, end - begin);
                     });
          return true;
        }
        case Type::ROWS:
        case Type::DICTIONARY:
          return InsertRows<PARALLEL>(found, slots, count, pointer_offset);
      }
    });
  }

  idx_t PlaceRows(const Vector& rows, const TupleDataLayout& layout,
                  std::span<data_ptr_t> placed, std::span<uint32_t> positions,
                  bool parallel) final {
    D_ASSERT(GetType() == Type::RUNS);
    Slots slots;
    const auto count = FindRowSlots(rows, layout, placed, slots);
    const auto ends = GetOffsets().data() + 1;
    irs::Resolve(parallel, [&]<bool PARALLEL> {
      VisitSlots(slots, count, ends,
                 [&](idx_t begin, idx_t end, uint32_t& end_of_key) {
                   auto position = Add<PARALLEL>(end_of_key, end - begin);
                   for (auto i = begin; i < end; i++) {
                     positions[i] = position++;
                   }
                 });
    });
    return count;
  }

  bool RebuildWithRoom(Allocator& allocator, std::span<const data_ptr_t> rows,
                       const TupleDataLayout& layout, idx_t max_bytes) final {
    D_ASSERT(GetType() == Type::ROWS && nulls_equal);
    const auto key_offset = layout.GetOffsets()[0];
    const auto column_count = layout.ColumnCount();
    auto low = NumericLimits<T>::Maximum();
    auto high = NumericLimits<T>::Minimum();
    for (const auto row : rows) {
      if (TemplatedValidityMask<uint8_t>(row, column_count).RowIsValid(0)) {
        const auto key = Load<T>(row + key_offset);
        low = std::min(low, key);
        high = std::max(high, key);
      }
    }
    const auto max_domain =
      std::min<idx_t>(max_bytes / sizeof(uint64_t), MISS_BIT) - 1;
    if (low > high || KeyDistance(high, low) >= uhugeint_t(max_domain)) {
      return false;
    }
    const auto used = KeyDistance(high, low).lower + 1;
    const auto room = std::min(used, max_domain - used);
    const T floor = low < T(0) ? NumericLimits<T>::Minimum() : T(0);
    min = LowerKey(
      low, std::min(uhugeint_t(room / 2), KeyDistance(low, floor)).lower);
    domain_size = std::min(uhugeint_t(used + room - 1),
                           KeyDistance(NumericLimits<T>::Maximum(), min))
                    .lower +
                  1;
    entries = allocator.Allocate((domain_size + 1) * sizeof(uint64_t));
    InitializeEntries(0, EntryCount());
    return InsertDistinct(rows, layout);
  }

  bool InsertDistinct(std::span<const data_ptr_t> rows,
                      const TupleDataLayout& layout) final {
    const auto key_offset = layout.GetOffsets()[0];
    const auto column_count = layout.ColumnCount();
    const auto directory = GetEntries().data();
    for (const auto row : rows) {
      auto slot = domain_size;
      if (TemplatedValidityMask<uint8_t>(row, column_count).RowIsValid(0)) {
        const auto distance = KeyDistance(Load<T>(row + key_offset), min);
        if (distance >= uhugeint_t(domain_size)) {
          return false;
        }
        slot = distance.lower;
      }
      directory[slot] = cast_pointer_to_uint64(row);
    }
    return true;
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
      VisitPrefetched(
        count, entries.GetSize() > PREFETCH_MIN_BYTES,
        [&](idx_t i) { return &directory[slots[i] & ~MISS_BIT]; },
        [&](idx_t i) {
          const auto row = HAS_SEL ? sel->get_index_unsafe(i) : i;
          const auto slot = slots[i];
          const auto pointer = directory[slot & ~MISS_BIT] &
                               -static_cast<uint64_t>(slot < MISS_BIT);
          result[row] = cast_uint64_to_pointer(pointer);
          matches.AppendIf(match_count, row, pointer != 0);
        });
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

  idx_t ProbeRuns(const Vector& keys, SelectionVector& probe_sel,
                  std::span<uint32_t> begins, std::span<uint32_t> ends,
                  idx_t& matches) const final {
    D_ASSERT(GetType() == Type::RUNS);
    const auto key_count = keys.size();
    Slots slots;
    FindSlots(keys.Values<T>(), nullptr, key_count, slots);
    const auto offsets = GetOffsets().data();
    const auto no_rows = UnsafeNumericCast<uint32_t>(domain_size + 1);
    const auto probe = probe_sel.data();
    idx_t count = 0;
    idx_t total = 0;
    VisitPrefetched(
      key_count, entries.GetSize() > PREFETCH_MIN_BYTES,
      [&](idx_t i) { return &offsets[std::min(slots[i], no_rows)]; },
      [&](idx_t i) {
        const auto slot = std::min(slots[i], no_rows);
        const auto begin = offsets[slot];
        const auto end = offsets[slot + 1];
        probe[count] = UnsafeNumericCast<sel_t>(i);
        begins[count] = begin;
        ends[count] = end;
        total += end - begin;
        count += begin != end;
      });
    matches = total;
    return count;
  }

 private:
  using Slots = std::array<uint32_t, STANDARD_VECTOR_SIZE>;

  template<bool PARALLEL>
  IRS_FORCE_INLINE static uint32_t Add(uint32_t& value, const uint32_t added) {
    if constexpr (PARALLEL) {
      return std::atomic_ref{value}.fetch_add(added, std::memory_order_relaxed);
    } else {
      return std::exchange(value, value + added);
    }
  }

  idx_t FindRowSlots(const Vector& rows, const TupleDataLayout& layout,
                     const std::span<data_ptr_t> found, Slots& slots) const {
    const auto key_offset = layout.GetOffsets()[0];
    const auto column_count = layout.ColumnCount();
    idx_t count = 0;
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
      found[count] = row;
      slots[count] = UnsafeNumericCast<uint32_t>(slot);
      count++;
    }
    return count;
  }

  template<typename Entry, typename Visit>
  IRS_FORCE_INLINE void VisitSlots(const Slots& slots, const idx_t count,
                                   Entry* const directory,
                                   Visit&& visit) const {
    const bool prefetch = entries.GetSize() > PREFETCH_MIN_BYTES;
    uint32_t changes = 0;
    for (idx_t i = 1; i < count; i++) {
      changes += slots[i] != slots[i - 1];
    }
    if (changes >= count / 2) {
      VisitPrefetched(
        count, prefetch, [&](idx_t i) { return &directory[slots[i]]; },
        [&](idx_t i) { visit(i, i + 1, directory[slots[i]]); });
      return;
    }
    std::array<sel_t, STANDARD_VECTOR_SIZE + 1> begins;
    begins[0] = 0;
    idx_t visits = 1;
    for (idx_t i = 1; i < count; i++) {
      begins[visits] = UnsafeNumericCast<sel_t>(i);
      visits += slots[i] != slots[i - 1];
    }
    begins[visits] = UnsafeNumericCast<sel_t>(count);
    VisitPrefetched(
      visits, prefetch, [&](idx_t i) { return &directory[slots[begins[i]]]; },
      [&](idx_t i) {
        visit(begins[i], begins[i + 1], directory[slots[begins[i]]]);
      });
  }

  template<bool PARALLEL>
  void InsertBits(const Slots& slots, const idx_t count) {
    const auto words = GetEntries().data();
    const auto atomic_words = GetAtomicEntries().data();
    for (idx_t i = 0; i < count; i++) {
      const auto slot = slots[i];
      const auto mask = uint64_t{1} << (slot % 64);
      if constexpr (PARALLEL) {
        SetBitShared(atomic_words[slot / 64], mask);
      } else {
        words[slot / 64] |= mask;
      }
    }
  }

  template<bool PARALLEL>
  bool InsertRows(const std::span<const data_ptr_t> rows, const Slots& slots,
                  const idx_t count, const idx_t pointer_offset) {
    bool has_chains = false;
    VisitSlots(slots, count, GetEntries().data(),
               [&](idx_t begin, idx_t end, uint64_t& entry) {
                 for (auto i = begin + 1; i < end; i++) {
                   Store<uint64_t>(cast_pointer_to_uint64(rows[i - 1]),
                                   rows[i] + pointer_offset);
                 }
                 const auto last = cast_pointer_to_uint64(rows[end - 1]);
                 const auto previous = PARALLEL
                                         ? std::atomic_ref{entry}.exchange(
                                             last, std::memory_order_relaxed)
                                         : std::exchange(entry, last);
                 Store<uint64_t>(previous, rows[begin] + pointer_offset);
                 has_chains |= previous != 0 || end - begin > 1;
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
    const auto max_slots = IsBitmap() ? MAX_BYTES * 8 / (track_matches ? 2 : 1)
                                      : MAX_BYTES / sizeof(uint64_t);
    range_too_large =
      KeyDistance(max, min) >= static_cast<uhugeint_t>(max_slots - 1);
  }

  idx_t GetIndex(T value) const {
    D_ASSERT(has_bounds && value >= min && value <= max);
    return KeyDistance(value, min).lower;
  }

  static constexpr uint32_t MISS_BIT = static_cast<uint32_t>(1) << 31;
  static_assert(MAX_BYTES * 8 < MISS_BIT,
                "Slots must leave the high bit available");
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
