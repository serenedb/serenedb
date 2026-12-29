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

#include "iresearch/common/sorting/hash_grouping.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>

#include <algorithm>
#include <array>
#include <functional>
#include <span>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/common/sorting/row_merge.hpp"
#include "iresearch/common/types/row/tuple_data_iterator.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/ordering/unstable_sort.hpp"

namespace duckdb {

void HashBinTracker::Resize(const idx_t radix_bits) {
  const auto count = RadixPartitioning::NumberOfPartitions(radix_bits);
  if (bins.size() != count) {
    is_active = is_active && bins.empty();
    bins.assign(count, Bin());
  }
}

void HashBinTracker::Update(const Vector& hashes, const idx_t count,
                            const idx_t radix_bits) {
  Resize(radix_bits);
  if (!is_active) {
    return;
  }
  UnifiedVectorFormat format;
  hashes.ToUnifiedFormat(format);
  const auto data = UnifiedVectorFormat::GetData<hash_t>(format);
  for (idx_t i = 0; i < count; ++i) {
    const auto hash = data[format.sel->get_index(i)];
    auto& bin = bins[RadixPartitioning::ApplyMask(hash, radix_bits)];
    bin.all &= hash;
    bin.any |= hash;
  }
  is_active = absl::c_any_of(
    bins, [](const Bin& bin) { return bin.all == bin.any || !bin.any; });
}

void HashBinTracker::Combine(const HashBinTracker& other,
                             const idx_t radix_bits) {
  Resize(radix_bits);
  is_active = is_active && other.is_active && other.bins.size() == bins.size();
  if (!is_active) {
    return;
  }
  for (idx_t i = 0; i < bins.size(); ++i) {
    bins[i].all &= other.bins[i].all;
    bins[i].any |= other.bins[i].any;
  }
}

bool HashBinTracker::HasSingleHash(const idx_t bin) const {
  return is_active && bin < bins.size() && bins[bin].all == bins[bin].any;
}

static constexpr idx_t SHARED_UNIT_ROWS = 15 * STANDARD_VECTOR_SIZE;

static idx_t RowsPerUnit(const idx_t count, const idx_t thread_rows,
                         const idx_t thread_rows_left) {
  constexpr idx_t LEAST_SHARED_ROWS = 60 * STANDARD_VECTOR_SIZE;
  constexpr idx_t BINS_PER_THREAD = 4;
  const auto most_alone =
    std::max(LEAST_SHARED_ROWS,
             std::min(thread_rows / BINS_PER_THREAD, thread_rows_left));
  return count <= most_alone ? AlignValue<idx_t, STANDARD_VECTOR_SIZE>(count)
                             : SHARED_UNIT_ROWS;
}

HashGrouping::HashGrouping(ClientContext& client, const HashedSort& hashed_sort,
                           TupleDataCollection& rows,
                           irs::TrackedVector<Batch> batches_p,
                           const idx_t max_sort_rows,
                           const idx_t thread_rows_left,
                           const bool has_single_hash)
  : client(client),
    hashed_sort(hashed_sort),
    rows(rows),
    batches(std::move(batches_p)),
    max_sort_rows(
      std::min<idx_t>(max_sort_rows, std::numeric_limits<int32_t>::max())),
    has_single_hash(has_single_hash),
    count(rows.Count()),
    unit_rows(RowsPerUnit(count, this->max_sort_rows, thread_rows_left)),
    units(irs::math::DivCeil64(count, unit_rows)),
    hash_offset(
      rows.GetLayout().GetOffsets()[hashed_sort.payload_types.size()]),
    steps(STEP_COUNT) {}

bool HashGrouping::Run() {
  if (units == 1 && claimed.exchange(true)) {
    return true;
  }
  const auto grouped = TryGroup();
  steps.Run(FINISH, 1, [&](idx_t) { Finish(grouped); });
  return grouped;
}

bool HashGrouping::HasOrder() const {
  return hashed_sort.orders.size() > hashed_sort.partition_key_count;
}

bool HashGrouping::TryGroup() {
  steps.Run(SAMPLE, 1, [&](idx_t) { Sample(); });
  if (needs_sort) {
    return false;
  }
  steps.Run(ALLOCATE_LOCATIONS, 1, [&](idx_t) { AllocateLocations(); });
  steps.Run(LOCATE, units, [&](const idx_t unit) { Locate(unit); });
  steps.Run(CHOOSE, 1, [&](idx_t) { sorts_faster = SortsFaster(); });
  if (sorts_faster) {
    return false;
  }
  steps.Run(PREPARE_GROUPS, 1, [&](idx_t) {
    AllocateGroups();
    OrderBatches();
  });
  steps.Run(GROUP, units, [&](const idx_t unit) { Group(unit); });
  steps.Run(MERGE, 1, [&](idx_t) { Merge(); });
  steps.Run(PLACE, units, [&](const idx_t unit) { Place(unit); });
  steps.Run(COLLECT, units, [&](const idx_t unit) { Collect(unit, false); });
  if (collided) {
    return false;
  }
  if (!unordered) {
    return true;
  }
  if (largest > max_sort_rows) {
    return false;
  }
  steps.Run(SORT, sort_units.size() - 1, [&](const idx_t unit) { Sort(unit); });
  steps.Run(COLLECT_SORTED, units,
            [&](const idx_t unit) { Collect(unit, true); });
  return !sorted_collided;
}

void HashGrouping::AllocateLocations() {
  location_data =
    BufferAllocator::Get(client).Allocate(count * sizeof(data_ptr_t));
  locations = reinterpret_cast<data_ptr_t*>(location_data.get());
}

void HashGrouping::AllocateGroups() {
  auto& allocator = BufferAllocator::Get(client);
  group_data = allocator.Allocate(count * sizeof(uint32_t));
  ordered_data = allocator.Allocate(count * sizeof(data_ptr_t));
  groups = reinterpret_cast<uint32_t*>(group_data.get());
  ordered = reinterpret_cast<data_ptr_t*>(ordered_data.get());
  tables.resize(units);
  positions.resize(units, irs::ScratchVector<idx_t>(allocator));
  collected.resize(units);
}

void HashGrouping::Locate(const idx_t unit) {
  const auto begin = unit * rows.ChunkCount() / units;
  const auto end = (unit + 1) * rows.ChunkCount() / units;
  if (begin == end) {
    return;
  }
  idx_t row = 0;
  if (begin) {
    TupleDataScanState state;
    rows.InitializeScan(state);
    row = rows.Seek(state, begin);
  }
  TupleDataChunkIterator iterator(
    rows, TupleDataPinProperties::KEEP_EVERYTHING_PINNED, begin, end, false);
  do {
    const auto chunk_rows = iterator.GetCurrentChunkCount();
    std::copy_n(iterator.GetRowLocations(), chunk_rows, locations + row);
    row += chunk_rows;
  } while (iterator.Next());
}

bool HashGrouping::SortsFaster() const {
  constexpr idx_t NARROW_ROW_BYTES = 32;
  constexpr idx_t SAMPLED = 1024;
  constexpr idx_t PARTITION_BYTES = HashPartitionTable::BYTES_PER_PARTITION;
  const auto keys =
    std::span(hashed_sort.sort_ids).first(hashed_sort.partition_key_count);
  const auto is_costly_to_sort = [&](const column_t column) {
    return !TypeIsConstantSize(
      hashed_sort.payload_types[column].InternalType());
  };
  if (absl::c_any_of(keys, is_costly_to_sort)) {
    return false;
  }
  const auto row_bytes = rows.SizeInBytes() / count;
  const auto read_bytes = std::min<idx_t>(row_bytes, ABSL_CACHELINE_SIZE);
  const auto cache = irs::CacheOfThread(TaskScheduler::QueryThreads(client)) *
                     (unordered ? 1 : 2);
  const auto most =
    cache * std::max(row_bytes, NARROW_ROW_BYTES) / NARROW_ROW_BYTES;
  if (count * (read_bytes + PARTITION_BYTES) <= most) {
    return false;
  }

  std::array<idx_t, SAMPLED> sampled;
  for (idx_t i = 0; i < SAMPLED; ++i) {
    sampled[i] = Hash<uint64_t>(i) % (count - 1);
    __builtin_prefetch(locations[sampled[i]] + hash_offset);
    __builtin_prefetch(locations[sampled[i] + 1] + hash_offset);
  }
  std::array<hash_t, SAMPLED> hashes;
  idx_t beside_others = 0;
  for (idx_t i = 0; i < SAMPLED; ++i) {
    hashes[i] = GetHash(sampled[i]);
    beside_others += hashes[i] != GetHash(sampled[i] + 1);
  }
  irs::ordering::UnstableSort(std::span<hash_t>(hashes), std::less<>());
  idx_t pairs = 0;
  idx_t equal = 0;
  for (idx_t i = 1; i < SAMPLED; ++i) {
    equal = hashes[i] == hashes[i - 1] ? equal + 1 : 0;
    pairs += equal;
  }
  const auto partition_count =
    pairs == 0 ? count : std::min(count, SAMPLED * SAMPLED / (2 * pairs));
  return count * beside_others / SAMPLED * read_bytes +
           partition_count * PARTITION_BYTES >
         most;
}

hash_t HashGrouping::GetHash(const idx_t row) const {
  return Load<hash_t>(locations[row] + hash_offset);
}

void HashGrouping::OrderBatches() {
  absl::c_stable_sort(batches, [](const Batch& lhs, const Batch& rhs) {
    return lhs.index < rhs.index;
  });
  if (HasOrder()) {
    irs::TrackedVector<data_ptr_t> ends;
    ends.reserve(batches.size() * 2);
    for (const auto& batch : batches) {
      ends.push_back(locations[batch.begin]);
      ends.push_back(locations[batch.end - 1]);
    }
    const auto sort_keys = CreateSortKeys(ends.data(), ends.size());

    struct KeyedBatch {
      string_t first;
      Batch batch;
    };
    const auto may_read_backwards = batches.size() > 1 || units > 1;
    irs::TrackedVector<KeyedBatch> keyed;
    keyed.reserve(batches.size());
    for (idx_t i = 0; i < batches.size(); ++i) {
      const auto& first = sort_keys.keys[2 * i];
      const auto& last = sort_keys.keys[2 * i + 1];
      batches[i].backwards = may_read_backwards && last < first;
      keyed.push_back({batches[i].backwards ? last : first, batches[i]});
    }
    absl::c_stable_sort(keyed,
                        [](const KeyedBatch& lhs, const KeyedBatch& rhs) {
                          return lhs.first < rhs.first;
                        });
    absl::c_transform(
      keyed, batches.begin(),
      [](const KeyedBatch& keyed_batch) { return keyed_batch.batch; });
  }

  batch_begins.reserve(batches.size());
  idx_t begin = 0;
  for (const auto& batch : batches) {
    batch_begins.push_back(begin);
    begin += batch.end - batch.begin;
  }
  D_ASSERT(begin == count);
}

void HashGrouping::Sample() {
  if (!HasOrder()) {
    return;
  }
  const auto& longest =
    *absl::c_max_element(batches, [](const Batch& lhs, const Batch& rhs) {
      return lhs.end - lhs.begin < rhs.end - rhs.begin;
    });
  const auto chunk_count = rows.ChunkCount();
  const auto chunk_idx = std::min(
    chunk_count * (longest.begin + longest.end) / (2 * count), chunk_count - 1);
  TupleDataChunkIterator iterator(
    rows, TupleDataPinProperties::KEEP_EVERYTHING_PINNED, chunk_idx,
    chunk_idx + 1, false);
  const auto sample = iterator.GetRowLocations();
  const auto sample_rows =
    std::min(iterator.GetCurrentChunkCount(), SAMPLE_ROWS);
  const auto sort_keys = CreateSortKeys(sample, sample_rows);

  HashPartitionTable table;
  irs::TrackedVector<idx_t> last_rows;
  idx_t most = 0;
  Breaks between_rows;
  Breaks between_peers;
  for (idx_t row = 0; row < sample_rows; ++row) {
    const auto& curr = sort_keys.keys[row];
    if (row) {
      between_rows.Add(sort_keys.keys[row - 1], curr);
    }
    const auto partition = table.Find(Load<hash_t>(sample[row] + hash_offset));
    if (partition == last_rows.size()) {
      last_rows.push_back(row);
    } else {
      between_peers.Add(
        sort_keys.keys[std::exchange(last_rows[partition], row)], curr);
    }
    most = std::max(most, ++table.partitions[partition].count);
  }
  const auto has_peers = between_peers.pairs * 8 >= sample_rows;
  if ((has_peers ? between_peers : between_rows).IsUnordered()) {
    unordered = true;
    needs_sort = count * most / sample_rows > max_sort_rows;
  }
}

template<typename Visit>
void HashGrouping::ForEachRow(const idx_t unit, Visit&& visit) const {
  auto position = unit * unit_rows;
  const auto end = std::min(position + unit_rows, count);
  auto batch_idx = static_cast<idx_t>(
    absl::c_upper_bound(batch_begins, position) - batch_begins.begin() - 1);
  while (position < end) {
    const auto& batch = batches[batch_idx];
    auto offset = position - batch_begins[batch_idx];
    const auto stop =
      std::min(batch.end - batch.begin, offset + (end - position));
    position += stop - offset;
    if (batch.backwards) {
      for (; offset < stop; ++offset) {
        visit(batch.end - 1 - offset, ~idx_t(0));
      }
    } else {
      for (; offset < stop; ++offset) {
        visit(batch.begin + offset, idx_t(1));
      }
    }
    ++batch_idx;
  }
}

void HashGrouping::Group(const idx_t unit) {
  auto& table = tables[unit];
  auto last_hash = GetHash(0);
  auto partition = table.Find(last_hash);
  if (has_single_hash) {
    table.partitions[partition].count =
      std::min(unit_rows, count - unit * unit_rows);
    return;
  }
  const auto last_row = count - 1;
  const auto hash_at = hash_offset;
  const data_ptr_t* const IRS_RESTRICT row_locations = locations;
  uint32_t* const IRS_RESTRICT row_groups = groups;
  ForEachRow(unit, [&](const idx_t row, const idx_t step) IRS_FORCE_INLINE {
    __builtin_prefetch(
      row_locations[std::min(row + step * 2 * PREFETCH_ROWS, last_row)] +
      hash_at);
    table.Prefetch(Load<hash_t>(
      row_locations[std::min(row + step * PREFETCH_ROWS, last_row)] + hash_at));
    const auto hash = Load<hash_t>(row_locations[row] + hash_at);
    if (hash != last_hash) {
      partition = table.Find(hash);
      last_hash = hash;
    }
    row_groups[row] = partition;
    ++table.partitions[partition].count;
  });
}

void HashGrouping::Merge() {
  auto& merged = tables[0];
  const auto first_unit_partitions = merged.partitions.size();
  for (idx_t unit = 1; unit < units; ++unit) {
    auto& ids = positions[unit];
    ids.reserve(tables[unit].partitions.size());
    for (const auto& partition : tables[unit].partitions) {
      const auto id = merged.Find(partition.hash);
      merged.partitions[id].count += partition.count;
      ids.push_back(id);
    }
  }
  partitions = std::move(merged.partitions);

  idx_t begin = 0;
  idx_t unit_begin = 0;
  sort_units.push_back(0);
  for (idx_t i = 0; i < partitions.size(); ++i) {
    auto& partition = partitions[i];
    if (begin - unit_begin >= SHARED_UNIT_ROWS) {
      sort_units.push_back(i);
      unit_begin = begin;
    }
    partition.begin = begin;
    begin += partition.count;
    largest = std::max(largest, partition.count);
  }
  sort_units.push_back(partitions.size());

  if (units > 1) {
    irs::ScratchVector<idx_t> ends(partitions.size());
    for (idx_t i = 0; i < partitions.size(); ++i) {
      ends[i] = partitions[i].begin + partitions[i].count;
    }
    for (auto unit = units; unit-- > 1;) {
      auto& next = positions[unit];
      for (idx_t i = 0; i < next.size(); ++i) {
        auto& end = ends[next[i]];
        end -= tables[unit].partitions[i].count;
        next[i] = end;
      }
    }
  }
  auto& first_positions = positions[0];
  first_positions.resize(first_unit_partitions);
  for (idx_t i = 0; i < first_unit_partitions; ++i) {
    first_positions[i] = partitions[i].begin;
  }
}

void HashGrouping::Place(const idx_t unit) {
  const data_ptr_t* const IRS_RESTRICT from = locations;
  const uint32_t* const IRS_RESTRICT row_groups = groups;
  data_ptr_t* const IRS_RESTRICT to = ordered;
  idx_t* const IRS_RESTRICT next = positions[unit].data();
  if (has_single_hash) {
    auto position = next[0];
    ForEachRow(unit, [&](const idx_t row, idx_t)
                       IRS_FORCE_INLINE { to[position++] = from[row]; });
    return;
  }
  ForEachRow(unit, [&](const idx_t row, idx_t) IRS_FORCE_INLINE {
    to[next[row_groups[row]]++] = from[row];
  });
}

void HashGrouping::Gather(TupleDataScanState& state, data_ptr_t* row_locations,
                          const idx_t count, DataChunk& chunk) const {
  const auto row_width = rows.GetLayout().GetRowWidth();
  for (idx_t i = 0; i < count; ++i) {
    __builtin_prefetch(row_locations[i]);
    __builtin_prefetch(row_locations[i] + row_width - 1);
  }

  const auto& sel = *FlatVector::IncrementalSelectionVector();
  const auto& columns = state.chunk_state.column_ids;
  Vector location_vector(LogicalType::POINTER, data_ptr_cast(row_locations),
                         count);
  chunk.Reset();
  TupleDataCollection::ResetCachedCastVectors(state.chunk_state, columns);
  rows.Gather(location_vector, sel, count, columns, chunk, sel,
              state.chunk_state.cached_cast_vectors);
  chunk.SetChildCardinality(count);
}

template<typename Visit>
void HashGrouping::GatherSortColumns(data_ptr_t* row_locations,
                                     const idx_t count, Visit&& visit) const {
  const auto& sort_ids = hashed_sort.sort_ids;
  std::vector<column_t> columns(
    sort_ids.begin() + NumericCast<int64_t>(hashed_sort.partition_key_count),
    sort_ids.end());
  TupleDataScanState state;
  rows.InitializeScan(state, std::move(columns),
                      TupleDataPinProperties::ALREADY_PINNED);
  DataChunk chunk;
  rows.InitializeScanChunk(state, chunk);
  for (idx_t row = 0; row < count; row += chunk.size()) {
    Gather(state, row_locations + row,
           std::min<idx_t>(count - row, STANDARD_VECTOR_SIZE), chunk);
    visit(chunk);
  }
}

HashGrouping::SortKeys HashGrouping::CreateSortKeys(data_ptr_t* row_locations,
                                                    const idx_t count) const {
  const auto modifiers = HashedSort::KeyModifiers(
    std::span(hashed_sort.orders).subspan(hashed_sort.partition_key_count));
  SortKeys result;
  result.keys.reserve(count);
  GatherSortColumns(row_locations, count, [&](DataChunk& chunk) {
    auto& key_vector = result.vectors.emplace_back(LogicalType::BLOB);
    CreateSortKeyHelpers::CreateSortKey(chunk, modifiers, key_vector);
    const auto chunk_keys = FlatVector::GetData<string_t>(key_vector);
    result.keys.insert(result.keys.end(), chunk_keys,
                       chunk_keys + chunk.size());
  });
  return result;
}

idx_t HashGrouping::CountKeyChanges(const DataChunk& chunk,
                                    Vector& orders) const {
  const auto pairs = chunk.size() - 1;
  std::array<int8_t, STANDARD_VECTOR_SIZE> changes;
  std::fill_n(changes.begin(), pairs, int8_t(0));
  for (const auto column :
       std::span(hashed_sort.sort_ids).first(hashed_sort.partition_key_count)) {
    const auto& keys = chunk.data[column];
    VectorOperations::DistinctComparatorFill(
      Vector(keys, 0, pairs), Vector(keys, 1, pairs + 1), orders, pairs);
    const auto found = FlatVector::GetData<int8_t>(orders);
    for (idx_t i = 0; i < pairs; ++i) {
      changes[i] |= found[i];
    }
  }
  uint32_t count = 0;
  for (idx_t i = 0; i < pairs; ++i) {
    count += changes[i] != 0;
  }
  return count;
}

bool HashGrouping::Check(RowOrderCheck& order_check, Vector& key_orders,
                         const DataChunk& chunk, const idx_t partition_steps,
                         const bool is_sorted) {
  if (is_sorted || !HasOrder()) {
    if (CountKeyChanges(chunk, key_orders) == partition_steps) {
      return true;
    }
    (is_sorted ? sorted_collided : collided) = true;
    return false;
  }
  order_check.Compare(chunk);
  const auto& found = order_check.Partitions();
  if (found.up + found.down != partition_steps) {
    collided = true;
    return false;
  }
  if (order_check.Orders().down) {
    unordered = true;
    return false;
  }
  return true;
}

void HashGrouping::Collect(const idx_t unit, const bool is_sorted) {
  if (is_sorted ? sorted_collided.load()
                : collided.load() || unordered.load()) {
    return;
  }
  const auto begin = unit * unit_rows;
  const auto end = std::min(begin + unit_rows, count);

  TupleDataScanState state;
  rows.InitializeScan(state, hashed_sort.partition_ids,
                      TupleDataPinProperties::ALREADY_PINNED);
  DataChunk chunk;
  rows.InitializeScanChunk(state, chunk);
  auto collection =
    std::make_unique<ColumnDataCollection>(client, hashed_sort.payload_types);
  ColumnDataAppendState append_state;
  collection->InitializeAppend(append_state);

  RowOrderCheck order_check(HashedSort::KeyTypes(hashed_sort.orders),
                            HashedSort::KeyModifiers(hashed_sort.orders),
                            hashed_sort.sort_ids,
                            hashed_sort.partition_key_count);
  Vector key_orders(LogicalType::TINYINT);
  const auto begins_before = [](const HashPartition& partition,
                                const idx_t row) {
    return partition.begin < row;
  };
  auto next = absl::c_lower_bound(partitions, begin, begins_before);
  for (auto row = begin; row < end; row += chunk.size()) {
    if (next != partitions.end() && next->begin == row) {
      ++next;
    } else {
      Gather(state, ordered + row - 1, 2, chunk);
      if (!Check(order_check, key_orders, chunk, 0, is_sorted)) {
        return;
      }
    }
    const auto chunk_rows = std::min<idx_t>(end - row, STANDARD_VECTOR_SIZE);
    const auto first = next;
    next = std::lower_bound(first, partitions.end(), row + chunk_rows,
                            begins_before);
    Gather(state, ordered + row, chunk_rows, chunk);
    if (!Check(order_check, key_orders, chunk, static_cast<idx_t>(next - first),
               is_sorted)) {
      return;
    }
    collection->Append(append_state, chunk);
  }
  collected[unit] = std::move(collection);
}

void HashGrouping::Sort(const idx_t unit) {
  const auto first =
    partitions.begin() + NumericCast<int64_t>(sort_units[unit]);
  const auto last =
    partitions.begin() + NumericCast<int64_t>(sort_units[unit + 1]);
  const auto begin = first->begin;
  const auto end = std::prev(last)->begin + std::prev(last)->count;

  const auto orders =
    std::span(hashed_sort.orders).subspan(hashed_sort.partition_key_count);
  irs::KeyColumns keys(
    HashedSort::KeyTypes(orders), HashedSort::KeyModifiers(orders), end - begin,
    irs::KeyColumns::TextOwner::Caller, Allocator::Get(client));
  const auto check_stop = [&] { client.InterruptCheck(); };
  GatherSortColumns(ordered + begin, end - begin, [&](const DataChunk& chunk) {
    check_stop();
    keys.Append(chunk);
  });
  irs::KeyColumns::Sorter sorter(keys, check_stop);

  irs::ScratchVector<uint32_t> scratch(Allocator::Get(client));
  for (auto partition = first; partition != last; ++partition) {
    const auto from = partition->begin - begin;
    const auto partition_rows = ordered + partition->begin;
    if (sorter.SortFew(from, partition->count, partition_rows)) {
      continue;
    }
    const auto order = irs::RoomFor(scratch, partition->count);
    if (sorter.Sort(from, from + partition->count, order)) {
      continue;
    }
    const auto unsorted = locations + partition->begin;
    std::copy_n(partition_rows, partition->count, unsorted);
    for (idx_t i = 0; i < partition->count; ++i) {
      partition_rows[i] = unsorted[order[i]];
    }
  }
}

void HashGrouping::Finish(const bool grouped) {
  if (grouped) {
    result = std::move(collected[0]);
    for (idx_t unit = 1; unit < units; ++unit) {
      result->Combine(*collected[unit]);
    }
    partition_begins.reserve(partitions.size());
    for (const auto& partition : partitions) {
      partition_begins.push_back(partition.begin);
    }
  } else {
    rows.Unpin();
  }
  collected.clear();
  tables.clear();
  positions.clear();
  location_data.Reset();
  group_data.Reset();
  ordered_data.Reset();
}

}  // namespace duckdb
