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

#include "iresearch/execution/group_pruning.hpp"

#include <algorithm>
#include <bit>

#include "iresearch/common/types/row/tuple_data_iterator.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/core_functions/aggregate/distributive_functions.hpp"
#include "iresearch/function/aggregate/distributive_functions.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/simd.hpp"
#include "pdqsort.h"

namespace duckdb {

std::optional<PrunedValue> PrunedValue::Of(
  const BoundAggregateFunction& function,
  const optional_ptr<FunctionData> bind_data) {
  const auto& name = function.GetName();
  PrunedAmount amount;
  if (name == CountStarFun::Name || name == CountFun::Name) {
    amount = PrunedAmount::COUNT;
  } else if (name == SumFun::Name || name == SumNoOverflowFun::Name) {
    amount = PrunedAmount::SUM;
  } else if (name == MaxFun::Name) {
    amount = PrunedAmount::MAXIMUM;
  } else if (name == MinFun::Name) {
    amount = PrunedAmount::MINIMUM;
  } else {
    return std::nullopt;
  }
  if (!function.HasGetStateTypeCallback()) {
    return std::nullopt;
  }
  const auto layout = function.GetStateType(bind_data);
  const auto type = layout.type.InternalType();
  if (amount == PrunedAmount::COUNT) {
    if (layout.field.kind != AggregateFieldKind::PRIMITIVE ||
        type != PhysicalType::INT64) {
      return std::nullopt;
    }
    return PrunedValue{amount, type};
  }
  if (layout.field.kind != AggregateFieldKind::OPTIONAL_VALUE ||
      layout.field.field_offset != GetTypeIdSize(type) ||
      layout.type.id() == LogicalTypeId::TIME_TZ) {
    return std::nullopt;
  }
  const auto readable =
    amount == PrunedAmount::SUM
      ? type == PhysicalType::INT64 || type == PhysicalType::INT128
      : ExtremeTypes::Contains(type);
  if (!readable) {
    return std::nullopt;
  }
  return PrunedValue{amount, type};
}

std::optional<int64_t> PrunedValue::Key(const Value& value) const {
  const auto value_type = value.type().InternalType();
  if (amount == PrunedAmount::SUM) {
    if (!SignedTypes::Contains(value_type)) {
      return std::nullopt;
    }
    return irs::Resolve<SignedTypes>(value_type, [&]<typename T> {
      return PrunedKey(value.GetValueUnsafe<T>());
    });
  }
  if (value_type != type) {
    return std::nullopt;
  }
  const int64_t flip = amount == PrunedAmount::MINIMUM ? -1 : 0;
  return irs::Resolve<ExtremeTypes>(value_type, [&]<typename T> {
    return PrunedKey(value.GetValueUnsafe<T>()) ^ flip;
  });
}

std::optional<int64_t> PrunedValue::Minimum(const ExpressionType comparison,
                                            const Value& value) const {
  const auto at_most = amount == PrunedAmount::MINIMUM;
  const auto inclusive =
    comparison == (at_most ? ExpressionType::COMPARE_LESSTHANOREQUALTO
                           : ExpressionType::COMPARE_GREATERTHANOREQUALTO);
  const auto exclusive =
    comparison == (at_most ? ExpressionType::COMPARE_LESSTHAN
                           : ExpressionType::COMPARE_GREATERTHAN);
  if (!inclusive && !exclusive) {
    return std::nullopt;
  }
  const auto key = Key(value);
  if (!key || (exclusive && *key == std::numeric_limits<int64_t>::max())) {
    return std::nullopt;
  }
  return *key + int64_t(exclusive);
}

void GroupPruning::ReadAmounts(const data_ptr_t rows[], const idx_t count,
                               int64_t amounts[], const int64_t unset) const {
  Resolve(unset, [&](const auto amount_of) {
    for (idx_t i = 0; i < count; i++) {
      amounts[i] = amount_of(rows[i]);
    }
  });
}

int64_t GroupPruning::NthLargest(int64_t amounts[], const idx_t count) const {
  D_ASSERT(count >= limit && limit != 0);
  const auto nth = amounts + limit - 1;
  duckdb_pdqsort::nth_element_branchless(amounts, nth, amounts + count,
                                         std::greater<int64_t>());
  return *nth;
}

void GroupPruning::Sample(const GroupedAggregateHashTable& table) {
  static constexpr idx_t SAMPLED_GROUPS = 65536;
  const auto sampled = std::min<idx_t>(table.Count(), SAMPLED_GROUPS);
  if (sampled == 0 || sampled < limit) {
    return;
  }
  auto group_rows = std::make_unique_for_overwrite<data_ptr_t[]>(sampled);
  const auto found = table.GroupRows(group_rows.get(), sampled);
  if (found == 0 || found < limit) {
    return;
  }
  static constexpr auto UNKNOWN = std::numeric_limits<int64_t>::min();
  auto amounts = std::make_unique_for_overwrite<int64_t[]>(found);
  ReadAmounts(group_rows.get(), found, amounts.get(), UNKNOWN);
  if (value.amount != PrunedAmount::COUNT) {
    double total = 0;
    idx_t known = 0;
    for (idx_t i = 0; i < found; i++) {
      const auto amount = amounts[i];
      total += amount == UNKNOWN ? 0 : double(amount);
      known += amount != UNKNOWN;
    }
    sampled_amount.fetch_add(total, std::memory_order_relaxed);
    sampled_rows.fetch_add(known, std::memory_order_relaxed);
  }
  if (limit != 0) {
    const auto nth = NthLargest(amounts.get(), found);
    if (nth != UNKNOWN) {
      RaiseFloor(nth - int64_t(strict));
    }
  }
}

double GroupPruning::MeanAmount(const idx_t sink_rows, const idx_t rows) const {
  if (value.amount == PrunedAmount::COUNT) {
    return double(sink_rows) / double(std::max<idx_t>(rows, 1));
  }
  const auto sampled = sampled_rows.load(std::memory_order_relaxed);
  return sampled == 0
           ? NumericLimits<double>::Maximum()
           : sampled_amount.load(std::memory_order_relaxed) / double(sampled);
}

template<typename T>
static bool HasNegative(const Vector& input, const idx_t count) {
  auto lowest = T(0);
  switch (input.GetVectorType()) {
    case VectorType::CONSTANT_VECTOR:
      return !ConstantVector::IsNull(input) &&
             ConstantVector::GetData<T>(input)[0] < T(0);
    case VectorType::DICTIONARY_VECTOR: {
      const auto size = DictionaryVector::DictionarySize(input);
      if (size.IsValid() && size.GetIndex() <= count) {
        return HasNegative<T>(DictionaryVector::Child(input), size.GetIndex());
      }
      break;
    }
    case VectorType::FLAT_VECTOR: {
      const auto values = FlatVector::GetData<T>(input);
      const auto& validity = FlatVector::Validity(input);
      if (validity.CannotHaveNull()) {
        for (idx_t i = 0; i < count; i++) {
          lowest = std::min(lowest, values[i]);
        }
      } else {
        for (idx_t i = 0; i < count; i++) {
          lowest =
            std::min(lowest, validity.RowIsValidUnsafe(i) ? values[i] : T(0));
        }
      }
      return lowest < T(0);
    }
    default:
      break;
  }
  UnifiedVectorFormat format;
  input.ToUnifiedFormat(format);
  const auto values = UnifiedVectorFormat::GetData<T>(format);
  for (idx_t i = 0; i < count; i++) {
    const auto index = format.sel->get_index(i);
    lowest = std::min(lowest,
                      format.validity.RowIsValid(index) ? values[index] : T(0));
  }
  return lowest < T(0);
}

void GroupPruning::FindNegative(const Vector& input, const idx_t count) {
  if (irs::Resolve<SignedTypes>(
        sign_type, [&]<typename T> { return HasNegative<T>(input, count); })) {
    unsound.store(true, std::memory_order_relaxed);
  }
}

void GroupPruning::Reset() {
  floor = minimum;
  sampled_amount = 0;
  sampled_rows = 0;
  unsound = false;
}

void TopCandidates::Reset(const idx_t partition_rows) {
  maximum = std::max<idx_t>(
    std::max<idx_t>(8 * pruning.limit, 2 * STANDARD_VECTOR_SIZE),
    partition_rows / 16);
  const auto needed =
    std::min<idx_t>(2 * maximum, partition_rows) + STANDARD_VECTOR_SIZE;
  if (needed > capacity) {
    capacity = needed;
    rows = std::make_unique_for_overwrite<data_ptr_t[]>(capacity);
    amounts = std::make_unique_for_overwrite<int64_t[]>(capacity);
  }
  row_count = 0;
  known_count = 0;
  next_compaction = FirstCompaction();
  filtering = false;
  distinct = true;
  gave_up = false;
}

void TopCandidates::Offer(const data_ptr_t group_rows[],
                          const data_ptr_t row_locations[], const idx_t count) {
  if (gave_up) {
    return;
  }
  D_ASSERT(row_count + count <= capacity);
  const auto out = rows.get() + row_count;
  idx_t offered = 0;
  if (filtering) {
    const auto floor = pruning.Floor();
    const auto minimum =
      floor + (pruning.DropsTies(floor) && known_count >= pruning.limit);
    pruning.Resolve(pruning.KeptUnset(), [&](const auto amount_of) {
      for (idx_t i = 0; i < count; i++) {
        const auto row = group_rows[i];
        out[offered] = row;
        offered += amount_of(row) >= minimum;
      }
    });
    distinct = distinct && offered == 0;
  } else {
    for (idx_t i = 0; i < count; i++) {
      const auto row = group_rows[i];
      out[offered] = row;
      offered += row == row_locations[i];
    }
  }
  row_count += offered;
  if (row_count >= next_compaction) {
    Shrink();
  }
}

void TopCandidates::Shrink() {
  Compact();
  if (row_count > maximum) {
    gave_up = true;
    row_count = 0;
    return;
  }
  next_compaction = std::max<idx_t>(2 * row_count, FirstCompaction());
}

void TopCandidates::Compact() {
  const auto begin = rows.get();
  auto count = row_count;
  if (!distinct) {
    duckdb_pdqsort::pdqsort_branchless(begin, begin + count);
    count = NumericCast<idx_t>(
      std::ranges::unique(begin, begin + count).begin() - begin);
    distinct = true;
  }
  if (count >= pruning.limit) {
    pruning.ReadAmounts(begin, count, amounts.get(),
                        std::numeric_limits<int64_t>::min());
    pruning.RaiseFloor(pruning.NthLargest(amounts.get(), count));
  }
  const auto floor = pruning.Floor();
  const auto drops_ties = pruning.DropsTies(floor);
  const auto minimum = floor + drops_ties;
  const auto unset = pruning.KeptUnset();
  idx_t kept = 0;
  idx_t known = 0;
  pruning.Resolve(unset, [&](const auto amount_of) {
    for (idx_t i = 0; i < count; i++) {
      const auto row = begin[i];
      const auto amount = amount_of(row);
      const auto keeps = amount >= minimum;
      begin[i] = begin[kept];
      begin[kept] = row;
      kept += keeps;
      known += keeps && amount != unset;
    }
    for (idx_t i = kept; drops_ties && i < count && known < pruning.limit;
         i++) {
      const auto row = begin[i];
      const auto ties = amount_of(row) == floor;
      begin[kept] = row;
      kept += ties;
      known += ties;
    }
  });
  row_count = kept;
  known_count = known;
  filtering = true;
}

idx_t TopCandidates::Finish() {
  D_ASSERT(!gave_up);
  Compact();
  return row_count;
}

static constexpr idx_t MINIMUM_BIN_BITS = 6;
static constexpr idx_t MAXIMUM_WIDE_BITS = 16;
static constexpr idx_t ROWS_PER_WIDE_BIN = 16;
static constexpr idx_t PACKED_BINS_PER_GROUP = 4;
static constexpr idx_t SCALED_FLOOR_BITS = 24;
static constexpr idx_t HEAVIEST_BINS_PER_GROUP = 4;
static constexpr double GROUP_ROWS_NOISE = 1.2;

RowBins::RowBins(GroupPruning& pruning_p, const TupleDataLayout& layout)
  : pruning(pruning_p),
    hash_offset(layout.GetOffsets()[layout.ColumnCount() - 1]) {}

static double EstimateGroups(const idx_t sample_rows, const idx_t sample_groups,
                             const idx_t row_count) {
  static constexpr idx_t STEPS = 32;
  const auto unsampled = std::log1p(-double(sample_rows) / double(row_count));
  auto low = double(sample_groups);
  auto high = double(row_count);
  for (idx_t step = 0; step < STEPS; step++) {
    const auto groups = std::sqrt(low * high);
    const auto expected_groups =
      -groups * std::expm1(unsampled * double(row_count) / groups);
    (expected_groups < double(sample_groups) ? low : high) = groups;
  }
  return high;
}

double RowBins::RowsPerGroup(TupleDataCollection& data) {
  static constexpr idx_t PIECES = 32;
  static constexpr idx_t PIECE_ROWS = 256;
  const auto row_count = data.Count();
  const auto chunk_count = data.ChunkCount();
  const auto whole = row_count <= PIECES * PIECE_ROWS;
  const auto pieces = whole ? chunk_count : std::min(PIECES, chunk_count);
  sampled_hashes.assign(
    std::bit_ceil(2 * std::min(row_count, PIECES * PIECE_ROWS)), 0);
  const auto mask = sampled_hashes.size() - 1;
  idx_t sample_rows = 0;
  idx_t sample_groups = 0;
  random.SetSeed(row_count);
  for (idx_t piece = 0; piece < pieces; piece++) {
    const auto first_chunk = piece * chunk_count / pieces;
    const auto chunks = (piece + 1) * chunk_count / pieces - first_chunk;
    const auto chunk_idx =
      first_chunk + random.NextRandomInteger(0, NumericCast<uint32_t>(chunks));
    TupleDataChunkIterator iterator(data,
                                    TupleDataPinProperties::UNPIN_AFTER_DONE,
                                    chunk_idx, chunk_idx + 1, false);
    const auto rows = iterator.GetRowLocations();
    do {
      const auto chunk_rows = iterator.GetCurrentChunkCount();
      const auto count = whole ? chunk_rows : std::min(chunk_rows, PIECE_ROWS);
      const auto begin = random.NextRandomInteger(
        0, NumericCast<uint32_t>(chunk_rows - count + 1));
      for (idx_t i = begin; i < begin + count; i++) {
        const auto hash = Load<hash_t>(rows[i] + hash_offset);
        const auto key = hash | 1;
        auto slot = hash & mask;
        while (sampled_hashes[slot] != 0 && sampled_hashes[slot] != key) {
          slot = (slot + 1) & mask;
        }
        sample_groups += sampled_hashes[slot] == 0;
        sampled_hashes[slot] = key;
      }
      sample_rows += count;
    } while (iterator.Next());
  }
  if (sample_groups == 0) {
    return 1;
  }
  const auto groups = whole
                        ? double(sample_groups)
                        : EstimateGroups(sample_rows, sample_groups, row_count);
  return double(row_count) / groups;
}

static uint64_t ExtremeLoad(const int64_t key, const int64_t lowest_key) {
  if (key < lowest_key) {
    return 0;
  }
  const auto distance = uint64_t(key) - uint64_t(lowest_key);
  return distance >= ExtremeBins::MAXIMUM ? ExtremeBins::MAXIMUM : distance + 1;
}

uint64_t RowBins::Threshold() const {
  const auto floor = pruning.Floor();
  if (!pruning.value.Adds()) {
    return ExtremeLoad(floor, lowest_key);
  }
  return floor <= 0
           ? 0
           : (uint64_t(floor) >> amount_shift) + (packed && pruning.strict);
}

bool RowBins::Prunes(const idx_t row_count, const double mean_amount,
                     const double group_rows, const bool may_pack) {
  packed = false;
  bits = MINIMUM_BIN_BITS;
  if (!pruning.value.Adds()) {
    lowest_key = pruning.Floor();
    if (lowest_key == std::numeric_limits<int64_t>::min() ||
        double(lowest_key) <= mean_amount) {
      return false;
    }
    const auto groups = double(row_count) / group_rows;
    while (bits < MAXIMUM_WIDE_BITS && double(idx_t(1) << bits) < groups) {
      bits++;
    }
    return true;
  }
  const auto floor = uint64_t(std::max<int64_t>(pruning.Floor(), 0));
  const auto scales = pruning.value.amount != PrunedAmount::COUNT;
  const auto floor_bits = scales ? idx_t(std::bit_width(floor)) : 0;
  amount_shift = std::max(floor_bits, SCALED_FLOOR_BITS) - SCALED_FLOOR_BITS;
  mean_load = mean_amount / double(uint64_t(1) << amount_shift);
  while (bits < MAXIMUM_WIDE_BITS && (ROWS_PER_WIDE_BIN << bits) < row_count) {
    bits++;
  }
  const auto all_loads = mean_load * double(row_count);
  const auto group_load = mean_load * group_rows;
  const auto groups_to_reach = [&] {
    return double(Threshold()) / (GROUP_ROWS_NOISE * group_load);
  };
  if (double(Threshold()) * double(idx_t(1) << bits) > all_loads) {
    return groups_to_reach() > 1;
  }
  packed = may_pack;
  if (!packed || Threshold() > PackedBins::MAXIMUM || groups_to_reach() <= 1) {
    packed = false;
    return false;
  }
  const auto other_groups = std::ceil(groups_to_reach()) - 1;
  const auto needed =
    double(PACKED_BINS_PER_GROUP) * all_loads / group_load / other_groups;
  bits =
    std::max<idx_t>(MINIMUM_BIN_BITS, idx_t(std::bit_width(uint64_t(needed))));
  return true;
}

bool RowBins::Prepare(const idx_t row_count, const double mean_amount,
                      const double group_rows, const bool may_pack,
                      const idx_t positions) {
  if (!Prunes(row_count, mean_amount, group_rows, may_pack)) {
    return false;
  }
  positional = positions != 0;
  if (positions > row_bins_capacity) {
    row_bins_capacity = positions;
    row_bins = std::make_unique_for_overwrite<uint32_t[]>(row_bins_capacity);
  }
  const auto bin_count = idx_t(1) << bits;
  round = Round::ALL;
  if (packed) {
    packed_words.assign(bin_count / PackedBins::BINS_PER_WORD, 0);
  } else {
    wide_words.assign(bin_count, 0);
  }
  return true;
}

RowBins::Loads RowBins::MergedLoads(const uint32_t maximum) const {
  static constexpr auto UNBOUNDED = std::numeric_limits<uint64_t>::max();
  switch (round) {
    case Round::HEAVIEST:
      return {heaviest_load, UNBOUNDED, false};
    case Round::REST:
      return {std::min<uint64_t>(Threshold(), maximum), heaviest_load, true};
    default:
      return {std::min<uint64_t>(Threshold(), maximum), UNBOUNDED, true};
  }
}

bool RowBins::MergeHeaviestFirst() {
  const auto heaviest = HEAVIEST_BINS_PER_GROUP * pruning.limit;
  if (packed || heaviest >= wide_words.size()) {
    return false;
  }
  sorted_loads = wide_words;
  const auto nth = sorted_loads.begin() + NumericCast<int64_t>(heaviest - 1);
  duckdb_pdqsort::nth_element_branchless(
    sorted_loads.begin(), nth, sorted_loads.end(), std::greater<uint32_t>());
  if (*nth <= Threshold()) {
    return false;
  }
  heaviest_load = *nth;
  round = Round::HEAVIEST;
  return true;
}

idx_t PackedBins::KeptLoad(const std::vector<Word>& words, const uint64_t low) {
  static constexpr uint64_t ONES = 0x5555555555555555;
  D_ASSERT(low == 2 || low == 3);
  idx_t twos = 0;
  idx_t threes = 0;
  for (const auto word : words) {
    const auto high = (word >> 1) & ONES;
    twos += UnsafeNumericCast<idx_t>(std::popcount(high));
    threes += UnsafeNumericCast<idx_t>(std::popcount(high & word));
  }
  return low == 2 ? 2 * twos + threes : 3 * threes;
}

idx_t RowBins::KeptRows(const idx_t row_count) const {
  if (packed) {
    const auto kept_load =
      PackedBins::KeptLoad(packed_words, MergedLoads(PackedBins::MAXIMUM).low);
    return std::min<idx_t>(row_count, idx_t(double(kept_load) / mean_load) + 1);
  }
  const auto loads = MergedLoads(WideBins::MAXIMUM);
  idx_t filled_bins = 1;
  idx_t kept_bins = 0;
  for (const auto load : wide_words) {
    filled_bins += load != 0;
    kept_bins += load >= loads.low && load < loads.high;
  }
  return (row_count * kept_bins + filled_bins - 1) / filled_bins;
}

template<typename BINS, bool POSITIONAL, typename AMOUNT>
void RowBins::AddRows(typename BINS::Word words[], uint32_t bins_of_rows[],
                      const data_ptr_t rows[], const idx_t count,
                      AMOUNT&& amount_of) {
  const auto mask = (hash_t(1) << bits) - 1;
  const auto offset = hash_offset;
  if constexpr (std::is_same_v<BINS, PackedBins> && POSITIONAL) {
    D_ASSERT(count <= STANDARD_VECTOR_SIZE);
    for (idx_t i = 0; i < count; i++) {
      const auto row = rows[i];
      const auto bin = uint32_t(Load<hash_t>(row + offset) & mask);
      bins_of_rows[i] = bin;
      chunk_amounts[i] = amount_of(row);
      __builtin_prefetch(words + bin / BINS::BINS_PER_WORD, 1);
    }
    for (idx_t i = 0; i < count; i++) {
      BINS::Add(words, bins_of_rows[i], chunk_amounts[i]);
    }
    return;
  }
  for (idx_t i = 0; i < count; i++) {
    const auto row = rows[i];
    const auto bin = uint32_t(Load<hash_t>(row + offset) & mask);
    BINS::Add(words, bin, amount_of(row));
    if constexpr (POSITIONAL) {
      bins_of_rows[i] = bin;
    }
  }
}

template<typename BINS>
void RowBins::AddRows(typename BINS::Word words[], const optional_idx position,
                      const data_ptr_t rows[], const idx_t count) {
  const auto at_position = positional && position.IsValid();
  D_ASSERT(!at_position || position.GetIndex() + count <= row_bins_capacity);
  const auto bins_of_rows =
    at_position ? row_bins.get() + position.GetIndex() : nullptr;
  static constexpr auto HIGHEST = std::numeric_limits<int64_t>::max();
  irs::Resolve(at_position, [&]<bool POSITIONAL> IRS_FORCE_INLINE {
    if constexpr (BINS::ADDS) {
      pruning.ResolveAdded(
        pruning.nulls_first ? HIGHEST : 0,
        [&](const auto amount_of) IRS_FORCE_INLINE {
          const auto shift =
            std::remove_cvref_t<decltype(amount_of)>::COUNTS ? 0 : amount_shift;
          const auto round_up = (uint64_t(1) << shift) - 1;
          AddRows<BINS, POSITIONAL>(
            words, bins_of_rows, rows, count,
            [&](const data_ptr_t row) IRS_FORCE_INLINE {
              return (uint64_t(amount_of(row)) + round_up) >> shift;
            });
        });
    } else {
      pruning.ResolveExtreme(
        pruning.KeptUnset(), [&](const auto amount_of) IRS_FORCE_INLINE {
          const auto lowest = lowest_key;
          AddRows<BINS, POSITIONAL>(
            words, bins_of_rows, rows, count,
            [&](const data_ptr_t row)
              IRS_FORCE_INLINE { return ExtremeLoad(amount_of(row), lowest); });
        });
    }
  });
}

void RowBins::Add(const optional_idx position, const data_ptr_t rows[],
                  const idx_t count) {
  if (packed) {
    AddRows<PackedBins>(packed_words.data(), position, rows, count);
  } else if (pruning.value.Adds()) {
    AddRows<WideBins>(wide_words.data(), position, rows, count);
  } else {
    AddRows<ExtremeBins>(wide_words.data(), position, rows, count);
  }
}

void RowBins::Add(TupleDataCollection& collection, const bool at_positions) {
  if (collection.Count() == 0) {
    return;
  }
  TupleDataChunkIterator iterator(
    collection, TupleDataPinProperties::UNPIN_AFTER_DONE, false);
  const auto rows = iterator.GetRowLocations();
  idx_t offset = 0;
  do {
    const auto count = iterator.GetCurrentChunkCount();
    Add(at_positions ? optional_idx(offset) : optional_idx(), rows, count);
    offset += count;
  } while (iterator.Next());
}

template<typename LOADS, typename LOAD>
static idx_t MarkRows(const LOADS& loads, const idx_t count, validity_t kept[],
                      validity_t dropped[], LOAD&& load_of) {
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  idx_t kept_count = 0;
  for (idx_t begin = 0; begin < count; begin += BITS) {
    const auto rows = std::min(BITS, count - begin);
    validity_t lower = 0;
    validity_t higher = 0;
    for (idx_t i = 0; i < rows; i++) {
      const uint64_t load = load_of(begin + i);
      lower |= validity_t(load < loads.low) << i;
      higher |= validity_t(load >= loads.high) << i;
    }
    const auto word = begin / BITS;
    kept[word] = ~(lower | higher) & (~validity_t(0) >> (BITS - rows));
    dropped[word] = loads.drops_lower ? lower : 0;
    kept_count += UnsafeNumericCast<idx_t>(std::popcount(kept[word]));
  }
  return kept_count;
}

template<typename LOADS>
static idx_t MarkRows(const LOADS& loads, const uint32_t words[],
                      const uint32_t bins_of_rows[], const idx_t count,
                      validity_t kept[], validity_t dropped[]) {
  using irs::simd::U32x8;
  static constexpr idx_t BITS = ValidityMask::BITS_PER_VALUE;
  static constexpr idx_t LANES = irs::simd::kLanes<U32x8>;
  const auto low = uint32_t(loads.low);
  const auto highest =
    uint32_t(std::min<uint64_t>(loads.high - 1, WideBins::MAXIMUM));
  const auto full = count / BITS * BITS;
  idx_t kept_count = 0;
  for (idx_t begin = 0; begin < full; begin += BITS) {
    validity_t lower = 0;
    validity_t higher = 0;
    for (idx_t i = 0; i < BITS; i += LANES) {
      const auto bins =
        irs::simd::Load<irs::simd::I32x8>(bins_of_rows + begin + i);
      const auto row_loads = irs::simd::Gather(words, bins);
      lower |= validity_t(irs::simd::MoveMask(row_loads < low)) << i;
      higher |= validity_t(irs::simd::MoveMask(row_loads > highest)) << i;
    }
    const auto word = begin / BITS;
    kept[word] = ~(lower | higher);
    dropped[word] = loads.drops_lower ? lower : 0;
    kept_count += UnsafeNumericCast<idx_t>(std::popcount(kept[word]));
  }
  return kept_count + MarkRows(loads, count - full, kept + full / BITS,
                               dropped + full / BITS,
                               [&](const idx_t i) IRS_FORCE_INLINE {
                                 return words[bins_of_rows[full + i]];
                               });
}

template<typename BINS>
idx_t RowBins::KeepRows(const typename BINS::Word words[],
                        const optional_idx position, const data_ptr_t rows[],
                        const idx_t count, validity_t kept[],
                        validity_t dropped[]) const {
  const auto loads = MergedLoads(BINS::MAXIMUM);
  if (positional && position.IsValid()) {
    D_ASSERT(position.GetIndex() + count <= row_bins_capacity);
    const auto bins_of_rows = row_bins.get() + position.GetIndex();
    if constexpr (std::is_same_v<BINS, WideBins>) {
      return MarkRows(loads, words, bins_of_rows, count, kept, dropped);
    } else {
      return MarkRows(loads, count, kept, dropped,
                      [&](const idx_t i) IRS_FORCE_INLINE {
                        return BINS::Get(words, bins_of_rows[i]);
                      });
    }
  }
  const auto mask = (hash_t(1) << bits) - 1;
  const auto offset = hash_offset;
  return MarkRows(
    loads, count, kept, dropped, [&](const idx_t i) IRS_FORCE_INLINE {
      return BINS::Get(words, uint32_t(Load<hash_t>(rows[i] + offset) & mask));
    });
}

idx_t RowBins::Keep(const optional_idx position, const data_ptr_t rows[],
                    const idx_t count, validity_t kept[],
                    validity_t dropped[]) const {
  if (packed) {
    return KeepRows<PackedBins>(packed_words.data(), position, rows, count,
                                kept, dropped);
  }
  return KeepRows<WideBins>(wide_words.data(), position, rows, count, kept,
                            dropped);
}

}  // namespace duckdb
