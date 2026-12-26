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
#include <pdqsort.h>

#include <array>
#include <functional>

#include "iresearch/common/radix_partitioning.hpp"
#include "iresearch/common/sorting/hashed_sort.hpp"
#include "iresearch/common/sorting/scalar_sort_key.hpp"
#include "iresearch/common/types/row/tuple_data_iterator.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/storage/buffer_manager.hpp"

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

HashGrouping::PartitionTable::Slot& HashGrouping::PartitionTable::FindSlot(
  const hash_t hash) {
  const auto mask = slots.size() - 1;
  auto slot = hash & mask;
  while (slots[slot].partition != EMPTY && slots[slot].hash != hash) {
    slot = (slot + 1) & mask;
  }
  return slots[slot];
}

uint32_t HashGrouping::PartitionTable::Find(const hash_t hash) {
  auto& slot = FindSlot(hash);
  if (slot.partition != EMPTY) {
    return slot.partition;
  }
  const auto partition = static_cast<uint32_t>(partitions.size());
  slot = {hash, partition};
  partitions.emplace_back(hash);
  if (partitions.size() * 2 > slots.size()) {
    slots.assign(slots.size() * 4, Slot());
    for (uint32_t i = 0; i <= partition; ++i) {
      FindSlot(partitions[i].hash) = {partitions[i].hash, i};
    }
  }
  return partition;
}

HashGrouping::HashGrouping(ClientContext& client, const HashedSort& hashed_sort,
                           TupleDataCollection& rows,
                           std::vector<Batch> batches_p,
                           const idx_t max_sort_rows,
                           const bool has_single_hash)
  : client(client),
    hashed_sort(hashed_sort),
    rows(rows),
    batches(std::move(batches_p)),
    max_sort_rows(
      std::min<idx_t>(max_sort_rows, std::numeric_limits<int32_t>::max())),
    has_single_hash(has_single_hash),
    count(rows.Count()),
    unit_rows(count <= SINGLE_UNIT_ROWS ? SINGLE_UNIT_ROWS : SHARED_UNIT_ROWS),
    units((count + unit_rows - 1) / unit_rows),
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

bool HashGrouping::HasScalarOrder() const {
  const auto order_idx = hashed_sort.partition_key_count;
  return hashed_sort.orders.size() == order_idx + 1 &&
         ScalarSortKey::Supports(
           hashed_sort.payload_types[hashed_sort.sort_ids[order_idx]]);
}

bool HashGrouping::TryGroup() {
  steps.Run(SAMPLE, 1, [&](idx_t) { Sample(); });
  if (needs_sort) {
    return false;
  }
  const auto chunk_units =
    (rows.ChunkCount() * STANDARD_VECTOR_SIZE + unit_rows - 1) / unit_rows;
  steps.Run(ALLOCATE, 1, [&](idx_t) { Allocate(); });
  steps.Run(LOCATE, chunk_units, [&](const idx_t unit) { Locate(unit); });
  steps.Run(ORDER_BATCHES, 1, [&](idx_t) { OrderBatches(); });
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
  if (largest > max_sort_rows || !HasScalarOrder()) {
    return false;
  }
  steps.Run(SORT, sort_units.size() - 1, [&](const idx_t unit) { Sort(unit); });
  steps.Run(COLLECT_SORTED, units,
            [&](const idx_t unit) { Collect(unit, true); });
  return !sorted_collided;
}

void HashGrouping::Allocate() {
  auto& allocator = BufferAllocator::Get(client);
  location_data = allocator.Allocate(count * sizeof(data_ptr_t));
  group_data = allocator.Allocate(count * sizeof(uint32_t));
  ordered_data = allocator.Allocate(count * sizeof(data_ptr_t));
  locations = reinterpret_cast<data_ptr_t*>(location_data.get());
  groups = reinterpret_cast<uint32_t*>(group_data.get());
  ordered = reinterpret_cast<data_ptr_t*>(ordered_data.get());
  tables.resize(units);
  positions.resize(units);
  collected.resize(units);
}

void HashGrouping::Locate(const idx_t unit) {
  const auto unit_chunks = unit_rows / STANDARD_VECTOR_SIZE;
  const auto begin = unit * unit_chunks;
  const auto end = std::min(begin + unit_chunks, rows.ChunkCount());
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

hash_t HashGrouping::GetHash(const idx_t row) const {
  return Load<hash_t>(locations[row] + hash_offset);
}

void HashGrouping::OrderBatches() {
  absl::c_stable_sort(batches, [](const Batch& lhs, const Batch& rhs) {
    return lhs.index < rhs.index;
  });
  if (HasOrder()) {
    std::vector<data_ptr_t> ends;
    ends.reserve(batches.size() * 2);
    for (const auto& batch : batches) {
      ends.push_back(locations[batch.begin]);
      ends.push_back(locations[batch.end - 1]);
    }
    const auto sort_keys = CreateSortKeys(ends.data(), ends.size());

    const auto may_read_backwards = batches.size() > 1 || units > 1;
    std::vector<std::pair<string_t, Batch>> keyed;
    keyed.reserve(batches.size());
    for (idx_t i = 0; i < batches.size(); ++i) {
      const auto& first = sort_keys.keys[2 * i];
      const auto& last = sort_keys.keys[2 * i + 1];
      batches[i].backwards = may_read_backwards && last < first;
      keyed.emplace_back(batches[i].backwards ? last : first, batches[i]);
    }
    absl::c_stable_sort(keyed, [](const auto& lhs, const auto& rhs) {
      return lhs.first < rhs.first;
    });
    absl::c_transform(keyed, batches.begin(),
                      [](const auto& batch) { return batch.second; });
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

  PartitionTable table;
  std::vector<idx_t> last_rows;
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
    needs_sort =
      !HasScalarOrder() || count * most / sample_rows > max_sort_rows;
  }
}

template<typename OP>
void HashGrouping::ForEachRow(const idx_t unit, OP&& operation) const {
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
        operation(batch.end - 1 - offset, ~idx_t(0));
      }
    } else {
      for (; offset < stop; ++offset) {
        operation(batch.begin + offset, idx_t(1));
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
  ForEachRow(unit, [&](const idx_t row, const idx_t step) {
    __builtin_prefetch(
      locations[std::min(row + step * 2 * PREFETCH_ROWS, count - 1)] +
      hash_offset);
    table.Prefetch(GetHash(std::min(row + step * PREFETCH_ROWS, count - 1)));
    const auto hash = GetHash(row);
    if (hash != last_hash) {
      partition = table.Find(hash);
      last_hash = hash;
    }
    groups[row] = partition;
    ++table.partitions[partition].count;
  });
}

void HashGrouping::Merge() {
  auto& merged = tables[0];
  positions[0].resize(merged.partitions.size());
  std::vector<std::vector<uint32_t>> merged_ids(units);
  for (idx_t unit = 1; unit < units; ++unit) {
    for (const auto& partition : tables[unit].partitions) {
      const auto id = merged.Find(partition.hash);
      auto& target = merged.partitions[id];
      merged_ids[unit].push_back(id);
      positions[unit].push_back(target.count);
      target.count += partition.count;
    }
  }
  partitions = std::move(merged.partitions);

  idx_t begin = 0;
  idx_t unit_begin = 0;
  sort_units.push_back(0);
  for (idx_t i = 0; i < partitions.size(); ++i) {
    auto& partition = partitions[i];
    if (begin - unit_begin >= unit_rows) {
      sort_units.push_back(i);
      unit_begin = begin;
    }
    partition.begin = begin;
    begin += partition.count;
    largest = std::max(largest, partition.count);
  }
  sort_units.push_back(partitions.size());

  for (idx_t i = 0; i < positions[0].size(); ++i) {
    positions[0][i] = partitions[i].begin;
  }
  for (idx_t unit = 1; unit < units; ++unit) {
    for (idx_t i = 0; i < positions[unit].size(); ++i) {
      positions[unit][i] += partitions[merged_ids[unit][i]].begin;
    }
  }
}

void HashGrouping::Place(const idx_t unit) {
  const auto next = positions[unit].data();
  if (has_single_hash) {
    ForEachRow(unit, [&](const idx_t row, idx_t) {
      ordered[next[0]++] = locations[row];
    });
    return;
  }
  ForEachRow(unit, [&](const idx_t row, idx_t) {
    ordered[next[groups[row]]++] = locations[row];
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

HashGrouping::SortKeys HashGrouping::CreateSortKeys(data_ptr_t* row_locations,
                                                    const idx_t count) const {
  std::vector<column_t> columns;
  std::vector<OrderModifiers> modifiers;
  for (auto i = hashed_sort.partition_key_count; i < hashed_sort.orders.size();
       ++i) {
    columns.push_back(hashed_sort.sort_ids[i]);
    modifiers.emplace_back(hashed_sort.orders[i].type,
                           hashed_sort.orders[i].null_order);
  }
  TupleDataScanState state;
  rows.InitializeScan(state, std::move(columns),
                      TupleDataPinProperties::ALREADY_PINNED);
  DataChunk chunk;
  rows.InitializeScanChunk(state, chunk);

  SortKeys result;
  result.keys.reserve(count);
  for (idx_t row = 0; row < count; row += chunk.size()) {
    Gather(state, row_locations + row,
           std::min<idx_t>(count - row, STANDARD_VECTOR_SIZE), chunk);
    auto& key_vector = result.vectors.emplace_back(LogicalType::BLOB);
    CreateSortKeyHelpers::CreateSortKey(chunk, modifiers, key_vector);
    const auto chunk_keys = FlatVector::GetData<string_t>(key_vector);
    result.keys.insert(result.keys.end(), chunk_keys,
                       chunk_keys + chunk.size());
  }
  return result;
}

std::vector<absl::uint128> HashGrouping::CreateSortItems(
  data_ptr_t* row_locations, const idx_t count) const {
  const auto& order = hashed_sort.orders[hashed_sort.partition_key_count];
  TupleDataScanState state;
  rows.InitializeScan(state,
                      {hashed_sort.sort_ids[hashed_sort.partition_key_count]},
                      TupleDataPinProperties::ALREADY_PINNED);
  DataChunk chunk;
  rows.InitializeScanChunk(state, chunk);

  const auto flip =
    order.type == OrderType::DESCENDING ? ~uint64_t(0) : uint64_t(0);
  const uint64_t null_rank = order.null_order == OrderByNullType::NULLS_LAST;
  std::array<uint64_t, STANDARD_VECTOR_SIZE> keys;
  std::vector<absl::uint128> items;
  items.reserve(count);
  for (idx_t row = 0; row < count; row += chunk.size()) {
    Gather(state, row_locations + row,
           std::min<idx_t>(count - row, STANDARD_VECTOR_SIZE), chunk);
    ScalarSortKey::Create(chunk.data[0], chunk.size(), keys.data());
    const auto& validity = FlatVector::Validity(chunk.data[0]);
    for (idx_t i = 0; i < chunk.size(); ++i) {
      const auto is_valid = validity.RowIsValid(i);
      const auto rank = is_valid ? 1 - null_rank : null_rank;
      const auto key = is_valid ? keys[i] ^ flip : 0;
      items.push_back(
        absl::MakeUint128(rank << 32 | key >> 32, key << 32 | (row + i)));
    }
  }
  return items;
}

bool HashGrouping::Check(RowOrderCheck& order_check, const DataChunk& chunk,
                         const idx_t partition_starts, const bool is_sorted) {
  order_check.Reset(chunk.size());
  idx_t peers = 0;
  for (const auto key_id : hashed_sort.partition_key_ids) {
    peers = order_check.KeepPeers(chunk.data[key_id]);
  }
  if (peers + partition_starts + 1 != chunk.size()) {
    (is_sorted ? sorted_collided : collided) = true;
    return false;
  }
  if (!is_sorted &&
      order_check.CountBreaks(hashed_sort.orders, hashed_sort.sort_ids,
                              hashed_sort.partition_key_count, chunk)) {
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

  RowOrderCheck order_check;
  const auto starts_after = [](const idx_t row, const Partition& partition) {
    return row < partition.begin;
  };
  auto next = absl::c_upper_bound(partitions, begin, starts_after);
  for (auto row = begin; row < end; row += chunk.size()) {
    const auto chunk_rows = std::min<idx_t>(end - row, STANDARD_VECTOR_SIZE);
    if (next != partitions.end() && next->begin == row) {
      ++next;
    }
    if (std::prev(next)->begin != row) {
      Gather(state, ordered + row - 1, 2, chunk);
      if (!Check(order_check, chunk, 0, is_sorted)) {
        return;
      }
    }
    const auto first = next;
    next = std::upper_bound(first, partitions.end(), row + chunk_rows - 1,
                            starts_after);
    Gather(state, ordered + row, chunk_rows, chunk);
    if (!Check(order_check, chunk, static_cast<idx_t>(next - first),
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

  auto items = CreateSortItems(ordered + begin, end - begin);
  for (auto partition = first; partition != last; ++partition) {
    const auto from =
      items.begin() + NumericCast<int64_t>(partition->begin - begin);
    const auto to = from + NumericCast<int64_t>(partition->count);
    duckdb_pdqsort::pdqsort_branchless(from, to, std::less<>());
  }

  std::vector<data_ptr_t> sorted;
  sorted.reserve(items.size());
  for (const auto& item : items) {
    sorted.push_back(
      ordered[begin + static_cast<uint32_t>(absl::Uint128Low64(item))]);
  }
  absl::c_copy(sorted, ordered + begin);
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
