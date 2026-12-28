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

#pragma once

#include <atomic>
#include <optional>
#include <span>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "iresearch/utils/sort/ordered_bytes.hpp"
#include "iresearch/utils/sort/top_k.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/aggregate/top_amounts.hpp"
#include "server/execution/collection/key_type_axis.hpp"

namespace duckdb {

enum class PrunedAmount : uint8_t {
  COUNT,
  SUM,
  MAXIMUM,
  MINIMUM,
};

using ExtremeTypes =
  KeyTypeAxis<PhysicalType::BOOL, PhysicalType::INT8, PhysicalType::INT16,
              PhysicalType::INT32, PhysicalType::INT64, PhysicalType::UINT8,
              PhysicalType::UINT16, PhysicalType::UINT32, PhysicalType::UINT64,
              PhysicalType::FLOAT, PhysicalType::DOUBLE>;
using SignedTypes =
  KeyTypeAxis<PhysicalType::INT8, PhysicalType::INT16, PhysicalType::INT32,
              PhysicalType::INT64, PhysicalType::INT128>;

template<typename T>
IRS_FORCE_INLINE int64_t PrunedKey(const T value) {
  if constexpr (std::is_same_v<T, hugeint_t>) {
    const auto low = hugeint_t(std::numeric_limits<int64_t>::min());
    const auto high = hugeint_t(std::numeric_limits<int64_t>::max());
    return value < low    ? std::numeric_limits<int64_t>::min()
           : high < value ? std::numeric_limits<int64_t>::max()
                          : int64_t(value.lower);
  } else if constexpr (std::is_same_v<T, uint64_t>) {
    return int64_t(value ^ (uint64_t(1) << 63));
  } else if constexpr (std::is_same_v<T, float>) {
    return int64_t(Radix::EncodeFloat(value));
  } else if constexpr (std::is_same_v<T, double>) {
    return PrunedKey(Radix::EncodeDouble(value));
  } else {
    return int64_t(value);
  }
}

struct PrunedValue {
  PrunedAmount amount;
  PhysicalType type;

  static std::optional<PrunedValue> Of(const BoundAggregateFunction& function,
                                       optional_ptr<FunctionData> bind_data);

  bool Adds() const {
    return amount == PrunedAmount::COUNT || amount == PrunedAmount::SUM;
  }
  bool Ranks(const OrderType order) const {
    return (order == OrderType::ASCENDING) == (amount == PrunedAmount::MINIMUM);
  }
  std::optional<int64_t> Minimum(ExpressionType comparison,
                                 const Value& value) const;

 private:
  std::optional<int64_t> Key(const Value& value) const;
};

template<typename T, bool OPTIONAL>
struct AmountOf {
  static constexpr bool COUNTS = !OPTIONAL;

  const idx_t state_offset;
  const int64_t unset;
  const int64_t flip;

  IRS_FORCE_INLINE int64_t operator()(const const_data_ptr_t row) const {
    const auto state = row + state_offset;
    if constexpr (OPTIONAL) {
      return Load<bool>(state + sizeof(T)) ? PrunedKey(Load<T>(state)) ^ flip
                                           : unset;
    } else {
      return Load<int64_t>(state);
    }
  }
};

class GroupPruning {
 public:
  GroupPruning(PrunedValue value_p, idx_t state_offset_p, idx_t limit_p,
               int64_t minimum_p, bool strict_p, bool nulls_first_p,
               optional_idx sign_column_p, PhysicalType sign_type_p)
    : value(value_p),
      strict(strict_p),
      nulls_first(nulls_first_p),
      state_offset(state_offset_p),
      limit(limit_p),
      minimum(minimum_p),
      sign_column(sign_column_p),
      floor(minimum_p),
      sign_type(sign_type_p) {}

  int64_t KeptUnset() const {
    return nulls_first ? std::numeric_limits<int64_t>::max()
                       : std::numeric_limits<int64_t>::min();
  }
  template<typename F>
  void ResolveAdded(const int64_t unset, F&& f) const {
    D_ASSERT(value.Adds());
    if (value.amount == PrunedAmount::COUNT) {
      f(AmountOf<int64_t, false>{state_offset, unset, 0});
    } else if (value.type == PhysicalType::INT128) {
      f(AmountOf<hugeint_t, true>{state_offset, unset, 0});
    } else {
      f(AmountOf<int64_t, true>{state_offset, unset, 0});
    }
  }
  template<typename F>
  void ResolveExtreme(const int64_t unset, F&& f) const {
    D_ASSERT(!value.Adds());
    const int64_t flip = value.amount == PrunedAmount::MINIMUM ? -1 : 0;
    irs::Resolve<ExtremeTypes>(value.type, [&]<typename T> IRS_FORCE_INLINE {
      f(AmountOf<T, true>{state_offset, unset, flip});
    });
  }
  template<typename F>
  void Resolve(const int64_t unset, F&& f) const {
    if (value.Adds()) {
      ResolveAdded(unset, f);
    } else {
      ResolveExtreme(unset, f);
    }
  }
  void ReadAmounts(const data_ptr_t rows[], idx_t count, int64_t amounts[],
                   int64_t unset) const;
  int64_t NthLargest(int64_t amounts[], idx_t count) const;

  int64_t Proven() const { return floor.Proven(); }
  int64_t LeastKept() const { return floor.LeastKept(); }
  int64_t LeastMerged() const {
    return value.amount == PrunedAmount::COUNT ? LeastKept() : Proven();
  }
  bool FloorIsAbove(const double amount) const {
    return double(LeastKept()) - double(strict) > amount;
  }
  void RaiseFloor(const int64_t proven, const bool holds_groups) {
    floor.Raise(proven, holds_groups && strict &&
                          proven != std::numeric_limits<int64_t>::min() &&
                          proven != std::numeric_limits<int64_t>::max());
  }
  bool Samples() const {
    return limit != 0 || value.amount != PrunedAmount::COUNT;
  }
  void Sample(const GroupedAggregateHashTable& table);
  double MeanAmount(idx_t sink_rows, idx_t rows) const;

  void CheckSigns(DataChunk& payload) {
    if (sign_column.IsValid() && Sound()) {
      FindNegative(payload.data[sign_column.GetIndex()], payload.size());
    }
  }
  bool Sound() const { return !unsound.load(std::memory_order_relaxed); }

  void Reset();

  const PrunedValue value;
  const bool strict;
  const bool nulls_first;
  const idx_t state_offset;
  const idx_t limit;

 private:
  void FindNegative(const Vector& input, idx_t count);

  const int64_t minimum;
  const optional_idx sign_column;
  irs::TopFloor floor;
  std::atomic<double> sampled_amount{0};
  std::atomic<idx_t> sampled_rows{0};
  std::atomic<bool> unsound{false};
  const PhysicalType sign_type;
};

class TopCandidates {
 public:
  explicit TopCandidates(GroupPruning& pruning_p) : pruning(pruning_p) {}

  void Reset(idx_t partition_rows);
  void Offer(const data_ptr_t group_rows[], const data_ptr_t row_locations[],
             idx_t count);
  bool GaveUp() const { return gave_up; }
  void Refresh() {
    if (!gave_up && row_count >= pruning.limit) {
      Shrink();
    }
  }
  idx_t Finish();
  data_ptr_t* Rows() { return rows.get(); }

 private:
  idx_t FirstCompaction() const {
    return std::max<idx_t>(4 * pruning.limit, 2 * STANDARD_VECTOR_SIZE);
  }
  void Compact();
  void Shrink();

  GroupPruning& pruning;
  idx_t maximum = 0;
  idx_t capacity = 0;
  std::unique_ptr<data_ptr_t[]> rows;
  std::unique_ptr<int64_t[]> amounts;
  irs::ordering::BestValues<int64_t> best;
  idx_t row_count = 0;
  idx_t next_compaction = 0;
  bool filtering = false;
  bool distinct = true;
  bool gave_up = false;
};

struct WideBins {
  using Word = uint32_t;
  static constexpr bool ADDS = true;
  static constexpr idx_t BINS_PER_WORD = 1;
  static constexpr uint32_t MAXIMUM = std::numeric_limits<uint32_t>::max();

  static void Add(Word words[], const uint32_t bin, const uint64_t amount) {
    words[bin] = uint32_t(std::min<uint64_t>(words[bin] + amount, MAXIMUM));
  }
  static uint32_t Get(const Word words[], const uint32_t bin) {
    return words[bin];
  }
};

struct ExtremeBins : WideBins {
  static constexpr bool ADDS = false;

  static void Add(Word words[], const uint32_t bin, const uint64_t load) {
    words[bin] = std::max(words[bin], uint32_t(load));
  }
};

struct PackedBins {
  using Word = uint64_t;
  static constexpr bool ADDS = true;
  static constexpr idx_t BINS_PER_WORD = 32;
  static constexpr uint32_t MAXIMUM = 3;

  static void Add(Word words[], const uint32_t bin, const uint64_t amount) {
    auto& word = words[bin / BINS_PER_WORD];
    const auto shift = bin % BINS_PER_WORD * 2;
    const auto load = uint32_t(word >> shift) & MAXIMUM;
    const auto sum = uint32_t(std::min<uint64_t>(load + amount, MAXIMUM));
    word ^= uint64_t(load ^ sum) << shift;
  }
  static uint32_t Get(const Word words[], const uint32_t bin) {
    return uint32_t(words[bin / BINS_PER_WORD] >> (bin % BINS_PER_WORD * 2)) &
           MAXIMUM;
  }
  static idx_t KeptLoad(std::span<const Word> words, uint64_t low);
};

class RowBins {
 public:
  RowBins(GroupPruning& pruning, const TupleDataLayout& layout);

  double RowsPerGroup(TupleDataCollection& data);
  bool Prepare(idx_t row_count, double mean_amount, double group_rows,
               bool may_pack, idx_t positions);
  bool Packed() const { return packed; }
  idx_t KeptRows(idx_t row_count) const;
  bool MergeHeaviestFirst();
  void MergeRest() { round = Round::REST; }
  void MergeAll() { round = Round::ALL; }

  bool KnowsPositions() const { return positional; }
  void Add(TupleDataCollection& collection, bool at_positions);
  void Add(optional_idx position, const data_ptr_t rows[], idx_t count);
  idx_t Keep(optional_idx position, const data_ptr_t rows[], idx_t count,
             validity_t kept[], validity_t dropped[]) const;

 private:
  enum class Round : uint8_t {
    ALL,
    HEAVIEST,
    REST,
  };
  struct Loads {
    uint64_t low;
    uint64_t high;
    bool drops_lower;
  };

  bool Prunes(idx_t row_count, double mean_amount, double group_rows,
              bool may_pack);
  uint64_t Threshold() const;
  Loads MergedLoads(uint32_t maximum) const;
  template<typename BINS, bool POSITIONAL, typename AMOUNT>
  void AddRows(typename BINS::Word words[], uint32_t bins_of_rows[],
               const data_ptr_t rows[], idx_t count, AMOUNT&& amount_of);
  template<typename BINS>
  void AddRows(typename BINS::Word words[], optional_idx position,
               const data_ptr_t rows[], idx_t count);
  template<typename BINS>
  idx_t KeepRows(const typename BINS::Word words[], optional_idx position,
                 const data_ptr_t rows[], idx_t count, validity_t kept[],
                 validity_t dropped[]) const;

  GroupPruning& pruning;
  const idx_t hash_offset;
  Round round = Round::ALL;
  bool packed = false;
  bool positional = false;
  uint32_t heaviest_load = 0;
  idx_t bits = 0;
  idx_t amount_shift = 0;
  int64_t lowest_key = 0;
  double mean_load = 0;
  std::vector<uint32_t> wide_words;
  std::vector<uint64_t> packed_words;
  std::vector<uint32_t> sorted_loads;
  std::unique_ptr<uint32_t[]> row_bins;
  idx_t row_bins_capacity = 0;
  uint64_t chunk_amounts[STANDARD_VECTOR_SIZE];
  std::vector<hash_t> sampled_hashes;
  RandomEngine random;
};

}  // namespace duckdb
