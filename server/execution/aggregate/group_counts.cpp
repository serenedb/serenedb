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

#include "server/execution/aggregate/group_counts.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>

#include "iresearch/io/buffer/memory_tag.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace irs {
namespace {

constexpr size_t kWindowWords = STANDARD_VECTOR_SIZE / 64;
constexpr size_t kLoadRanges = 64;
constexpr size_t kRunsPerPart = size_t{1} << 14;

}  // namespace

KeyReader::KeyReader(duckdb::ClientContext& context, const GroupKeys& keys)
  : _keys{keys} {
  if (keys.are_columns) {
    _values.InitializeEmpty(keys.types);
  } else {
    _executor.emplace(context, keys.expressions);
    _values.Initialize(context, keys.types);
  }
}

duckdb::DataChunk& KeyReader::Read(duckdb::DataChunk& rows) {
  if (_executor) {
    _values.Reset();
    _executor->Execute(rows, _values);
    return _values;
  }
  for (size_t key = 0; key < _keys.columns.size(); ++key) {
    _values.data[key].Reference(rows.data[_keys.columns[key]]);
  }
  _values.SetCardinalityUnsafe(rows.size());
  return _values;
}

size_t KeyRuns::Find(duckdb::DataChunk& keys, size_t rows_to_come) {
  _rows = keys.size();
  for (auto& column : keys.data) {
    if (duckdb::DictionaryVector::CanCacheHashes(column) &&
        !duckdb::DictionaryVector::GetCachedHashes(column, rows_to_come)) {
      column.Flatten();
    }
  }
  _runs.Reduce(keys, 1, true).Hash(_hashes);
  SDB_IF_FAILURE("group_hashes_collide") {
    _hashes.Flatten();
    auto* const hashes =
      duckdb::FlatVector::GetDataMutable<duckdb::hash_t>(_hashes);
    for (size_t i = 0; i < _runs.count; ++i) {
      if (hashes[i] % 8 == 0) {
        hashes[i] &= uint64_t{0xff} << 48;
      }
    }
  }
  return _runs.count;
}

size_t KeyRuns::Write(uint64_t* out) const {
  if (_hashes.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
    *out = HashRun::Of(
      *duckdb::ConstantVector::GetData<duckdb::hash_t>(_hashes), _rows);
    return 1;
  }
  const auto* const hashes =
    duckdb::FlatVector::GetData<duckdb::hash_t>(_hashes);
  const size_t runs = _runs.count;
  if (runs == _rows) {
    for (size_t i = 0; i < runs; ++i) {
      out[i] = HashRun::Of(hashes[i], 1);
    }
    return runs;
  }
  const auto* const starts = _runs.starts.data();
  for (size_t i = 0; i < runs; ++i) {
    out[i] = HashRun::Of(hashes[i], starts[i + 1] - starts[i]);
  }
  return runs;
}

uint32_t* HashRunWriter::LoadsFor(size_t rows) {
  static constexpr size_t kBytes = HashRun::kBins * sizeof(uint32_t);
  static constexpr size_t kMostRows = std::numeric_limits<uint32_t>::max();
  if (_loads.empty() || _rows_in_loads + rows > kMostRows) {
    _loads.push_back(duckdb::BufferAllocator::Get(_context).Allocate(kBytes));
    std::memset(_loads.back().get(), 0, kBytes);
    _rows_in_loads = 0;
  }
  _rows_in_loads += rows;
  return reinterpret_cast<uint32_t*>(_loads.back().get());
}

HashRunBlock& HashRunWriter::BlockFor(size_t words) {
  if (_blocks.empty() || _blocks.back().runs + words > _end) {
    auto& buffers = duckdb::BufferManager::GetBufferManager(_context);
    const size_t bytes = buffers.GetBlockSize();
    _pin = buffers.Allocate(duckdb::QueryContext{_context},
                            duckdb::MemoryTag::HASH_TABLE, bytes, false);
    _blocks.emplace_back(_pin.GetBlockHandle());
    _end = bytes / sizeof(uint64_t);
  }
  return _blocks.back();
}

void HashRunWriter::Write(duckdb::DataChunk& rows, size_t window, size_t offset,
                          const duckdb::SelectionVector* sel) {
  static constexpr size_t kWindowsPerDictionary =
    duckdb::DEFAULT_ROW_GROUP_SIZE / STANDARD_VECTOR_SIZE;
  const size_t count = rows.size();
  const size_t most_runs =
    _runs.Find(_keys.Read(rows), count * kWindowsPerDictionary);
  auto& block = BlockFor(most_runs + (sel ? kWindowWords : 0));
  auto* const words = reinterpret_cast<uint64_t*>(_pin.GetDataMutable());
  const auto* const out = words + block.runs;
  const size_t runs = _runs.Write(words + block.runs);
  auto* const loads = LoadsFor(count);
  if (runs == count) {
    for (size_t i = 0; i < runs; ++i) {
      ++loads[HashRun::BinOf(out[i])];
    }
  } else {
    for (size_t i = 0; i < runs; ++i) {
      loads[HashRun::BinOf(out[i])] += HashRun::LengthOf(out[i]);
    }
  }
  SDB_ASSERT(!_windows[window].block);
  auto& written = _windows[window];
  written = {
    .block = &block,
    .begin = static_cast<uint32_t>(block.runs),
    .rows = static_cast<uint16_t>(count),
    .runs = static_cast<uint16_t>(runs),
    .offset = static_cast<uint16_t>(offset),
  };
  block.runs += runs;
  if (sel) {
    _end -= kWindowWords;
    written.passed_rows = static_cast<uint32_t>(_end);
    auto* const passed = words + _end;
    std::fill_n(passed, kWindowWords, uint64_t{0});
    for (size_t i = 0; i < count; ++i) {
      const size_t row = offset + sel->get_index(i);
      passed[row / 64] |= uint64_t{1} << (row % 64);
    }
  }
}

const uint64_t* PinnedHashRuns::Of(HashRunBlock& block) {
  if (_block != &block) {
    _pin = _buffers.Pin(block.handle);
    _block = &block;
  }
  return reinterpret_cast<const uint64_t*>(_pin.Ptr());
}

Winners::Winners(std::span<const RankedKey> keys)
  : _first_slots{std::make_unique_for_overwrite<uint32_t[]>(HashRun::kBins)} {
  _keys.reserve(keys.size() + 1);
  for (const auto& key : keys) {
    _keys.push_back(key.key);
  }
  absl::c_sort(_keys);
  _keys.push_back(std::numeric_limits<uint64_t>::max());
  for (size_t slot = Count(); slot-- != 0;) {
    const size_t bin = HashRun::BinOf(_keys[slot]);
    _bins.Add(bin);
    _first_slots[bin] = static_cast<uint32_t>(slot);
  }
}

WinnerKeys::WinnerKeys(duckdb::Allocator& allocator,
                       std::span<const duckdb::LogicalType> types, size_t slots)
  : _has(slots), _mixed(slots) {
  _keys.Initialize(allocator, types, slots);
  for (auto& column : _keys.data) {
    duckdb::FlatVector::ValidityMutable(column).SetAllInvalid(slots);
  }
  _keys.SetChildCardinality(slots);
}

void WinnerKeys::Add(const duckdb::DataChunk& keys, size_t row, size_t slot) {
  _has[slot] = true;
  ++_count;
  for (size_t c = 0; c < keys.ColumnCount(); ++c) {
    duckdb::VectorOperations::Copy(keys.data[c], _keys.data[c], row + 1, row,
                                   slot);
  }
}

void WinnerKeys::AddOthers(const WinnerKeys& other) {
  duckdb::SelectionVector both{STANDARD_VECTOR_SIZE};
  duckdb::SelectionVector equal{STANDARD_VECTOR_SIZE};
  duckdb::SelectionVector different{STANDARD_VECTOR_SIZE};
  for (size_t begin = 0; begin < _has.size(); begin += STANDARD_VECTOR_SIZE) {
    const size_t end = std::min(begin + STANDARD_VECTOR_SIZE, _has.size());
    size_t count = 0;
    for (size_t slot = begin; slot < end; ++slot) {
      if (other._has[slot] && _has[slot]) {
        both.set_index(count++, slot);
      } else if (other._has[slot]) {
        Add(other._keys, slot, slot);
      }
    }
    for (size_t c = 0; count != 0 && c < _keys.ColumnCount(); ++c) {
      const duckdb::Vector mine{_keys.data[c], both, count};
      const duckdb::Vector others{other._keys.data[c], both, count};
      const size_t left = duckdb::VectorOperations::NotDistinctFrom(
        mine, others, &both, count, &equal, &different);
      for (size_t i = 0; i < count - left; ++i) {
        _mixed[different.get_index(i)] = true;
      }
      std::swap(both, equal);
      count = left;
    }
  }
}

size_t WinnerKeys::CountMixed() const { return absl::c_count(_mixed, true); }

WinnerReader::WinnerReader(duckdb::ClientContext& context,
                           const GroupKeys& keys,
                           std::span<const HashRunWindow> windows,
                           const Winners& winners)
  : _windows{windows},
    _winners{winners},
    _keys{context, keys},
    _runs{context},
    _winner_keys{duckdb::BufferAllocator::Get(context), keys.types,
                 winners.Count()} {}

size_t WinnerReader::Select(size_t window_index, size_t offset, size_t rows,
                            duckdb::SelectionVector& sel) {
  const auto& window = _windows[window_index];
  if (window.runs == 0) {
    return 0;
  }
  const auto* const words = _runs.Of(*window.block);
  const HashRuns runs{words + window.begin, window.runs};
  auto* const selected = sel.data();
  size_t count = 0;
  const auto take = [&](size_t at, size_t slot) IRS_FORCE_INLINE {
    if (!_winner_keys.Has(slot)) {
      _new_winners.emplace_back(count, slot);
    }
    selected[count++] = at;
  };
  if (window.runs == window.rows) {
    _winners.ForEachIn(runs, take);
  } else {
    size_t next = 0;
    size_t at = 0;
    _winners.ForEachIn(runs, [&](size_t i, size_t slot) IRS_FORCE_INLINE {
      for (; next < i; ++next) {
        at += HashRun::LengthOf(runs[next]);
      }
      for (const size_t end = at + HashRun::LengthOf(runs[next++]); at < end;
           ++at) {
        take(at, slot);
      }
    });
  }
  if (count == 0) {
    return 0;
  }
  if (window.passed_rows != 0) {
    const auto* passed = words + window.passed_rows;
    uint64_t left = *passed;
    size_t before = 0;
    size_t first_row = 0;
    for (size_t i = 0; i < count; ++i) {
      const size_t at = selected[i];
      for (size_t more = std::popcount(left); before + more <= at;
           more = std::popcount(left)) {
        before += more;
        first_row += 64;
        left = *++passed;
      }
      for (; before < at; ++before) {
        left = PopBit(left);
      }
      selected[i] = first_row + std::countr_zero(left) - offset;
    }
  } else if (window.offset != offset) {
    for (size_t i = 0; i < count; ++i) {
      selected[i] += window.offset - offset;
    }
  }
  SDB_ASSERT(absl::c_all_of(std::span{selected, count},
                            [&](duckdb::sel_t row) { return row < rows; }));
  return count;
}

void WinnerReader::NoteKeys(duckdb::DataChunk& rows) {
  if (_new_winners.empty()) {
    return;
  }
  const auto& keys = _keys.Read(rows);
  for (const auto& winner : _new_winners) {
    if (!_winner_keys.Has(winner.slot)) {
      _winner_keys.Add(keys, winner.row, winner.slot);
    }
  }
  _new_winners.clear();
}

GroupCounts::GroupCounts(duckdb::ClientContext& context, const GroupKeys& keys,
                         size_t limit, size_t threads)
  : _context{context},
    _allocator{duckdb::BufferAllocator::Get(context)},
    _keys{keys},
    _limit{limit},
    _threads{threads},
    _held{
      threads *
      (duckdb::BufferManager::GetBufferManager(context).GetBlockAllocSize() +
       HashRun::kBins * sizeof(uint32_t))},
    _memory{duckdb::TemporaryMemoryManager::Get(context).Register(context)},
    _writers(threads),
    _readers(threads),
    _counters(threads) {
  _memory->SetMinimumReservation(_held);
  _memory->SetRemainingSizeAndUpdateReservation(context, _held);
}

HashRunWriter& GroupCounts::NewWriter() {
  auto& writer = _writers[_writing.fetch_add(1, std::memory_order_relaxed)];
  writer = std::make_unique<HashRunWriter>(_context, _keys, _windows);
  return *writer;
}

WinnerReader& GroupCounts::NewReader() {
  auto& reader = _readers[_reading.fetch_add(1, std::memory_order_relaxed)];
  reader = std::make_unique<WinnerReader>(_context, _keys, _windows, *_winners);
  return *reader;
}

bool GroupCounts::HasWinnersIn(size_t first_window, size_t windows) const {
  PinnedHashRuns pinned{_context};
  return absl::c_any_of(
    std::span{_windows}.subspan(first_window, windows),
    [&](const HashRunWindow& window) {
      bool has = false;
      if (window.runs != 0) {
        _winners->ForEachIn(
          {pinned.Of(*window.block) + window.begin, window.runs},
          [&](size_t, size_t) { has = true; });
      }
      return has;
    });
}

void GroupCounts::FindWinners() {
  CollectRuns();
  ParallelFor(_context, _searchers, [&](size_t thread) { Search(thread); });
}

void GroupCounts::CollectRuns() {
  _loads.assign(HashRun::kBins, 0);
  for (const auto& writer : std::span{_writers}.first(_writing)) {
    writer->Close();
    for (auto& block : writer->Blocks()) {
      _blocks.push_back(&block);
      _runs += block.runs;
    }
  }
  _searchers =
    std::clamp<size_t>(math::DivCeil64(_runs, kRunsPerPart), 1, _threads);
  static constexpr double kKeys = uint64_t{1} << 52;
  const auto runs = static_cast<double>(_runs);
  _places = _limit + std::lround(2 * runs * runs / kKeys);
  _top = std::make_unique<TopKeys>(_floor, _places);
}

void GroupCounts::Search(size_t thread) {
  _steps.Run(0, kLoadRanges, [&](size_t range) { SumLoads(range); });
  _steps.Run(1, 1, [&](size_t) { ChooseFirstBins(); });
  for (auto* pass = _first_pass.get(); pass; pass = pass->next.get()) {
    RunPass(*pass, thread);
  }
  _counters[thread].reset();
}

void GroupCounts::SumLoads(size_t range) {
  static constexpr size_t kBins = HashRun::kBins / kLoadRanges;
  const size_t first = range * kBins;
  for (const auto& writer : std::span{_writers}.first(_writing)) {
    for (const auto& written : writer->Loads()) {
      const auto* const loads =
        reinterpret_cast<const uint32_t*>(written.get());
      for (size_t bin = first; bin < first + kBins; ++bin) {
        _loads[bin] += loads[bin];
      }
    }
  }
}

void GroupCounts::ChooseFirstBins() {
  SDB_PARK_ONCE_ON_FAILURE("pause_in_search_of_winners");
  static constexpr size_t kSampledBins = 1024;
  static constexpr uint64_t kSpreadsToStandOut = 8;
  uint64_t most = 0;
  for (const uint64_t load : _loads) {
    _rows += load;
    most = std::max(most, load);
  }
  std::array<uint64_t, kSampledBins> sample;
  std::copy_n(_loads.data(), kSampledBins, sample.data());
  const auto quartile = [&](size_t n) {
    const size_t at = n * kSampledBins / 4;
    ordering::Select(sample.data(), kSampledBins, at, std::less{});
    return sample[at];
  };
  const uint64_t lower = quartile(1);
  const uint64_t typical = quartile(2);
  const uint64_t upper = quartile(3);
  const uint64_t spread = std::max(upper - typical, typical - lower);
  _usual_load = typical + kSpreadsToStandOut * spread;
  uint64_t taken = _rows;
  if (most > _usual_load) {
    _rounds.Start(_loads, _places, _usual_load,
                  typical + kSpreadsToStandOut / 2 * spread);
    taken = TakeBins();
    if (!_rounds.TakesAll() && taken > _rows / 2) {
      _rounds.TakeAll();
      taken = TakeBins();
    }
  }
  PlanPasses(taken);
  _first_pass = std::make_unique<Pass>(0, _parts, _searchers);
}

uint64_t GroupCounts::TakeBins() {
  static constexpr uint64_t kLeastJoinedShare = 8;
  const auto range = _rounds.Taken(KeyRank::CountOf(_floor));
  const uint64_t usual_load = _usual_load;
  uint64_t most_left_out = 0;
  uint64_t taken = 0;
  uint64_t joined = 0;
  size_t joined_bins = 0;
  for (size_t bin = 0; bin < HashRun::kBins; bin += BinSet::kBits) {
    uint64_t takes = 0;
    uint64_t joins = 0;
    for (size_t i = 0; i < BinSet::kBits; ++i) {
      const uint64_t load = _loads[bin + i];
      const uint64_t is_taken = load >= range.low && load < range.high;
      const uint64_t is_joined = is_taken & (load > usual_load);
      takes |= is_taken << i;
      joins |= is_joined << i;
      taken += is_taken * load;
      joined += is_joined * load;
      most_left_out = std::max(most_left_out, load < range.low ? load : 0);
    }
    _taken.SetWord(bin, takes);
    _joined.SetWord(bin, joins);
    joined_bins += std::popcount(joins);
  }
  if (joined < taken / kLeastJoinedShare) {
    joined_bins = 0;
    _joined = {};
  }
  _joined_bins = joined_bins;
  _most_left_out = most_left_out;
  return taken;
}

void GroupCounts::PlanPasses(uint64_t rows) {
  static constexpr size_t kUsualParts = size_t{1} << 10;
  static constexpr size_t kMostParts = size_t{1} << 14;
  static constexpr size_t kMostPasses = 8;
  const auto runs =
    static_cast<size_t>(static_cast<double>(_runs) * static_cast<double>(rows) /
                        static_cast<double>(std::max(_rows, uint64_t{1})));
  const size_t runs_per_part =
    std::clamp(runs / kUsualParts, kRunsPerPart, 4 * kRunsPerPart);
  _parts = std::min(std::bit_ceil(std::max(runs / runs_per_part, _searchers)),
                    kMostParts);
  const size_t bytes =
    HashRunDivider::BytesFor(runs, _parts, _joined_bins, _searchers);
  _memory->SetMinimumReservation(_held + bytes / kMostPasses);
  _memory->SetRemainingSizeAndUpdateReservation(_context, _held + bytes);
  const size_t room = _memory->GetReservation() - _held;
  _passes = std::min(
    {std::bit_ceil(math::DivCeil64(bytes, room)), kMostPasses, _parts});
  _parts /= _passes;
}

void GroupCounts::RunPass(Pass& pass, size_t thread) {
  pass.steps.Run(0, _blocks.size(), [&](size_t i) {
    _context.InterruptCheck();
    auto& divider = pass.dividers[thread];
    if (!divider) {
      divider = std::make_unique<HashRunDivider>(
        _allocator, pass.parts, pass.number, _passes, _joined_bins);
    }
    PinnedHashRuns pinned{_context};
    auto& block = *_blocks[i];
    const HashRuns runs{pinned.Of(block), block.runs};
    if (_rounds.TakesAll() && _joined_bins == 0) {
      divider->Divide(runs);
    } else {
      divider->Divide(runs, _taken, _joined);
    }
  });
  pass.steps.Run(1, _searchers, [&](size_t i) {
    if (pass.dividers[i]) {
      pass.dividers[i]->Finish();
    }
  });
  std::vector<HashRuns> chunks;
  pass.steps.Run(2, pass.parts, [&](size_t part) {
    _context.InterruptCheck();
    auto& counter = _counters[thread];
    if (!counter) {
      counter = std::make_unique<KeyCounter>(_floor, _places);
    }
    chunks.clear();
    for (const auto& divider : pass.dividers) {
      if (divider) {
        divider->AddChunksOf(part, chunks);
      }
    }
    counter->Count(pass.number * pass.parts + part,
                   std::countr_zero(_passes * pass.parts), chunks);
  });
  pass.dividers[thread].reset();
  pass.steps.Run(3, 1, [&](size_t) { EndPass(pass); });
}

void GroupCounts::EndPass(Pass& pass) {
  if (pass.number + 1 < _passes) {
    pass.next = std::make_unique<Pass>(pass.number + 1, _parts, _searchers);
  } else if (!Settle()) {
    pass.next = std::make_unique<Pass>(0, _parts, _searchers);
  }
}

bool GroupCounts::Settle() {
  for (const auto& counter : _counters) {
    if (counter) {
      _top->TakeFrom(counter->Top());
    }
  }
  _top->KeepBest();
  const uint64_t least = _top->IsFull() ? KeyRank::CountOf(_floor) : 0;
  if (least < _most_left_out) {
    _rounds.TakeRest();
    PlanPasses(TakeBins());
    return false;
  }
  _most_left_out = least;
  _winners = std::make_unique<Winners>(_top->Keys());
  _top.reset();
  _memory->SetZero();
  return true;
}

void GroupCounts::Free() {
  ParallelFor(_context, std::max<size_t>(_writing, _reading),
              [&](size_t thread) {
                _writers[thread].reset();
                _readers[thread].reset();
              });
}

bool GroupCounts::IsProven() const {
  if (_most_left_out == 0) {
    return true;
  }
  WinnerKeys keys{_allocator, _keys.types, _winners->Count()};
  size_t seen = 0;
  for (const auto& reader : std::span{_readers}.first(_reading)) {
    keys.AddOthers(reader->Keys());
    seen += reader->Keys().Count();
  }
  SDB_ASSERT(seen <= _groups);
  return _winners->Count() + seen >= _limit + keys.CountMixed() + _groups;
}

}  // namespace irs
