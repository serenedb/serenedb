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
#include <cstring>
#include <functional>
#include <iterator>
#include <utility>

#include "iresearch/io/buffer/memory_tag.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/sort/select.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace irs {
namespace {

constexpr size_t kWindowWords = STANDARD_VECTOR_SIZE / 64;
constexpr size_t kLoadRanges = 64;
constexpr size_t kRunsPerPart = size_t{1} << 16;
constexpr size_t kMostParts = size_t{1} << 14;

}  // namespace

HashRunWriter::HashRunWriter(duckdb::ClientContext& context,
                             const GroupKeys& keys,
                             std::span<HashRunWindow> windows)
  : _context{context}, _windows{windows}, _executor{context, keys.expressions} {
  _keys.Initialize(context, keys.types);
}

void HashRunWriter::AddLoadsTo(std::span<uint64_t> sums,
                               size_t first_bin) const {
  for (const auto& loads : _loads) {
    const auto* const from =
      reinterpret_cast<const uint32_t*>(loads.get()) + first_bin;
    for (size_t bin = 0; bin < sums.size(); ++bin) {
      sums[bin] += from[bin];
    }
  }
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
  _keys.Reset();
  _executor.Execute(rows, _keys);
  _runs.Hash(_keys, _hashes);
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
  const size_t count = rows.size();
  const bool is_constant =
    _hashes.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  const bool splits = !is_constant && 4 * _runs.count >= 3 * count;
  const size_t runs = is_constant ? 1 : splits ? count : _runs.count;
  auto& block = BlockFor(runs + (sel ? kWindowWords : 0));
  auto* const words = reinterpret_cast<uint64_t*>(_pin.GetDataMutable());
  auto* const out = words + block.runs;
  auto* const loads = LoadsFor(count);
  if (is_constant) {
    const auto hash = *duckdb::ConstantVector::GetData<duckdb::hash_t>(_hashes);
    out[0] = HashRun::Of(hash, count);
    loads[HashRun::BinOf(hash)] += static_cast<uint32_t>(count);
  } else {
    const auto* const hashes =
      duckdb::FlatVector::GetData<duckdb::hash_t>(_hashes);
    if (_runs.count == count) {
      for (size_t i = 0; i < count; ++i) {
        out[i] = HashRun::Of(hashes[i], 1);
      }
      for (size_t i = 0; i < count; ++i) {
        ++loads[HashRun::BinOf(hashes[i])];
      }
    } else {
      const auto* const starts = _runs.starts.data();
      for (size_t i = 0; i < _runs.count; ++i) {
        const uint32_t length = starts[i + 1] - starts[i];
        loads[HashRun::BinOf(hashes[i])] += length;
        if (splits) {
          std::fill_n(out + starts[i], length, HashRun::Of(hashes[i], 1));
        } else {
          out[i] = HashRun::Of(hashes[i], length);
        }
      }
    }
  }
  SDB_ASSERT(!_windows[window].block);
  auto& written = _windows[window];
  written = {
    .block = &block,
    .begin = static_cast<uint32_t>(block.runs),
    .runs = static_cast<uint16_t>(runs),
    .offset = static_cast<uint16_t>(offset),
    .has_single_rows = runs == count,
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

Winners::Winners(std::vector<KeyCount> keys)
  : _first_slots{std::make_unique_for_overwrite<uint32_t[]>(HashRun::kBins)},
    _slots{std::move(keys)} {
  absl::c_sort(
    _slots, [](const KeyCount& l, const KeyCount& r) { return l.key < r.key; });
  _slots.emplace_back(std::numeric_limits<uint64_t>::max(), 0);
  for (size_t slot = Count(); slot-- != 0;) {
    const size_t bin = HashRun::BinOf(_slots[slot].key);
    _bins.Set(bin, true);
    _first_slots[bin] = static_cast<uint32_t>(slot);
  }
}

bool Winners::HasAny(HashRuns runs) const {
  static constexpr size_t kPiece = 128;
  bool has = false;
  while (!has && !runs.empty()) {
    const auto piece = runs.first(std::min(kPiece, runs.size()));
    if (_bins.HasAny(piece)) {
      ForEachIn(piece, [&](size_t, size_t) { has = true; });
    }
    runs = runs.subspan(piece.size());
  }
  return has;
}

WinnerKeys::WinnerKeys(duckdb::Allocator& allocator,
                       std::span<const duckdb::LogicalType> types, size_t slots)
  : _has(slots) {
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

size_t WinnerKeys::AddOthers(const WinnerKeys& other) {
  duckdb::SelectionVector slots{STANDARD_VECTOR_SIZE};
  size_t count = 0;
  size_t different = 0;
  const auto compare = [&] {
    for (size_t c = 0; count != 0 && c < _keys.ColumnCount(); ++c) {
      const duckdb::Vector mine{_keys.data[c], slots, count};
      const duckdb::Vector others{other._keys.data[c], slots, count};
      different += duckdb::VectorOperations::DistinctFrom(
        mine, others, nullptr, count, nullptr, nullptr);
    }
    count = 0;
  };
  for (size_t slot = 0; slot < _has.size(); ++slot) {
    if (!other._has[slot]) {
      continue;
    }
    if (!_has[slot]) {
      Add(other._keys, slot, slot);
      continue;
    }
    slots.set_index(count++, slot);
    if (count == STANDARD_VECTOR_SIZE) {
      compare();
    }
  }
  compare();
  return different;
}

WinnerReader::WinnerReader(duckdb::ClientContext& context,
                           const GroupKeys& keys,
                           std::span<const HashRunWindow> windows,
                           const Winners& winners)
  : _windows{windows},
    _winners{winners},
    _executor{context, keys.expressions},
    _runs{duckdb::BufferManager::GetBufferManager(context)},
    _winner_keys{duckdb::BufferAllocator::Get(context), keys.types,
                 winners.Slots().size()} {
  _keys.Initialize(context, keys.types);
}

size_t WinnerReader::Select(size_t window_index, size_t offset, size_t rows,
                            duckdb::SelectionVector& sel) {
  const auto& window = _windows[window_index];
  if (window.runs == 0) {
    return 0;
  }
  const auto* const words = _runs.Of(*window.block);
  const HashRuns runs{words + window.begin, window.runs};
  const bool has_all = _winner_keys.Count() == _winners.Count();
  auto* const selected = sel.data();
  size_t count = 0;
  const auto take = [&](size_t at, size_t slot) IRS_FORCE_INLINE {
    if (!has_all && !_winner_keys.Has(slot)) {
      _new_winners.emplace_back(count, slot);
    }
    selected[count++] = at;
  };
  if (window.has_single_rows) {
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
  if (window.passed_rows != 0) {
    _passed_rows.SelectMask(words + window.passed_rows, STANDARD_VECTOR_SIZE);
    const auto* const passed = _passed_rows.data();
    for (size_t i = 0; i < count; ++i) {
      selected[i] = passed[selected[i]] - offset;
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
  _keys.Reset();
  _executor.Execute(rows, _keys);
  for (const auto& winner : _new_winners) {
    if (!_winner_keys.Has(winner.slot)) {
      _winner_keys.Add(_keys, winner.row, winner.slot);
    }
  }
  _new_winners.clear();
}

GroupCounts::GroupCounts(duckdb::ClientContext& context, const GroupKeys& keys,
                         size_t limit, size_t windows, size_t threads)
  : _context{context},
    _allocator{duckdb::BufferAllocator::Get(context)},
    _keys{keys},
    _limit{limit},
    _threads{threads},
    _memory{duckdb::TemporaryMemoryManager::Get(context).Register(context)},
    _windows(windows),
    _writers(threads),
    _readers(threads),
    _tops(threads),
    _live(windows / 64 + 1) {
  const auto block =
    duckdb::BufferManager::GetBufferManager(context).GetBlockAllocSize();
  _memory->SetMinimumReservation(threads *
                                 (block + HashRun::kBins * sizeof(uint32_t)));
  _memory->SetRemainingSizeAndUpdateReservation(
    context, _memory->GetMinimumReservation());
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

size_t GroupCounts::NextLive(size_t window) const {
  size_t word = window / 64;
  uint64_t bits = _live[word] & (~uint64_t{0} << (window % 64));
  while (bits == 0) {
    if (++word == _live.size()) {
      return _windows.size();
    }
    bits = _live[word];
  }
  return word * 64 + static_cast<size_t>(std::countr_zero(bits));
}

void GroupCounts::Search() {
  const size_t thread = _searching.fetch_add(1, std::memory_order_relaxed);
  _steps.Run(0, 1, [&](size_t) { CollectRuns(); });
  _steps.Run(1, kLoadRanges, [&](size_t range) { SumLoads(range); });
  _steps.Run(2, 1, [&](size_t) { GuessBins(); });
  for (auto* pass = _first_pass.get(); pass; pass = pass->next.get()) {
    RunPass(*pass, thread);
  }
  _steps.Run(3, _live.size(),
             [&](size_t i) { MarkLive(_live.size() - 1 - i); });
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
  static constexpr double kKeys = uint64_t{1} << 52;
  const auto runs = static_cast<double>(_runs);
  _most_winners = _limit + 16 + static_cast<size_t>(runs * runs / kKeys);
}

void GroupCounts::SumLoads(size_t range) {
  static constexpr size_t kBins = HashRun::kBins / kLoadRanges;
  const size_t first_bin = range * kBins;
  const auto sums = std::span{_loads}.subspan(first_bin, kBins);
  for (const auto& writer : std::span{_writers}.first(_writing)) {
    writer->AddLoadsTo(sums, first_bin);
  }
}

void GroupCounts::GuessBins() {
  SDB_PARK_ONCE_ON_FAILURE("pause_in_search_of_winners");
  static constexpr size_t kSampledBins = 1024;
  static constexpr uint64_t kWidestSpread = 8;
  std::array<uint64_t, kSampledBins> sample;
  std::copy_n(_loads.begin(), kSampledBins, sample.begin());
  const auto largest = [&](std::span<uint64_t> loads, size_t nth) {
    ordering::Select(loads.data(), loads.size(), nth, std::greater{});
    return loads[nth];
  };
  const uint64_t typical = largest(sample, kSampledBins / 2);
  const uint64_t spread = largest(sample, kSampledBins / 4) - typical;
  const uint64_t rest = typical + kWidestSpread * spread;
  _heavy_load = typical + rest;
  std::vector<uint64_t> heavy;
  absl::c_copy_if(_loads, std::back_inserter(heavy),
                  [&](uint64_t load) { return load > _heavy_load; });
  TakeBinsAbove(heavy.size() < _limit ? 0
                                      : largest(heavy, _limit - 1) - rest - 1);
  _first_pass = std::make_unique<Pass>(0, _parts, _threads);
}

void GroupCounts::TakeBinsAbove(uint64_t load) {
  _most_left_out = 0;
  _takes_all = load == 0;
  if (_takes_all) {
    _found.clear();
    _counted_above = std::numeric_limits<uint64_t>::max();
    _floor.Restart(1);
  }
  _joined_bins = 0;
  uint64_t rows = 0;
  uint64_t taken = 0;
  for (size_t bin = 0; bin < HashRun::kBins; ++bin) {
    const uint64_t rows_of_bin = _loads[bin];
    const bool takes = rows_of_bin > load && rows_of_bin <= _counted_above;
    const bool joins = _takes_all ? rows_of_bin > _heavy_load : takes;
    _joined.Set(bin, joins);
    _joined_bins += joins;
    rows += rows_of_bin;
    taken += takes ? rows_of_bin : 0;
    _most_left_out =
      std::max(_most_left_out, rows_of_bin > load ? 0 : rows_of_bin);
  }
  _counted_above = load;
  const auto runs = taken == rows
                      ? _runs
                      : static_cast<size_t>(static_cast<double>(_runs) *
                                            static_cast<double>(taken) /
                                            static_cast<double>(rows));
  _parts = std::min(std::bit_ceil(std::max(runs / kRunsPerPart, _threads)),
                    kMostParts);
  const size_t bytes =
    HashRunDivider::BytesFor(runs, _parts, _joined_bins, _threads);
  const size_t held = _memory->GetMinimumReservation();
  _memory->SetRemainingSizeAndUpdateReservation(_context, held + bytes);
  const size_t room = _memory->GetReservation() - held;
  _passes = room >= bytes / _parts
              ? std::min(std::bit_ceil(math::DivCeil64(bytes, room)), _parts)
              : _parts;
  _parts /= _passes;
}

void GroupCounts::RunPass(Pass& pass, size_t thread) {
  pass.steps.Run(0, _blocks.size(), [&](size_t block) {
    _context.InterruptCheck();
    auto& divider = pass.dividers[thread];
    if (!divider) {
      divider = std::make_unique<HashRunDivider>(
        _allocator, pass.parts, pass.number, _passes, _joined_bins);
    }
    Divide(*_blocks[block], *divider);
  });
  pass.steps.Run(1, _threads, [&](size_t i) {
    if (pass.dividers[i]) {
      pass.dividers[i]->Finish();
    }
  });
  pass.steps.Run(2, pass.parts, [&](size_t part) {
    _context.InterruptCheck();
    auto& top = _tops[thread];
    if (!top) {
      top = std::make_unique<TopKeys>(_limit, _most_winners, _floor);
    }
    top->Count([&](const auto& use) IRS_FORCE_INLINE {
      for (const auto& divider : pass.dividers) {
        if (divider) {
          divider->ForEachChunk(part, use);
        }
      }
    });
  });
  pass.steps.Run(3, 1, [&](size_t) { EndPass(pass); });
}

void GroupCounts::Divide(HashRunBlock& block, HashRunDivider& divider) const {
  const auto pin =
    duckdb::BufferManager::GetBufferManager(_context).Pin(block.handle);
  const HashRuns runs{reinterpret_cast<const uint64_t*>(pin.Ptr()), block.runs};
  if (_joined_bins == 0) {
    divider.Divide(runs);
  } else {
    divider.Divide(runs, _joined, _takes_all);
  }
}

void GroupCounts::EndPass(Pass& pass) {
  for (auto& divider : pass.dividers) {
    divider.reset();
  }
  if (pass.number + 1 < _passes) {
    pass.next = std::make_unique<Pass>(pass.number + 1, _parts, _threads);
  } else if (!Settle()) {
    pass.next = std::make_unique<Pass>(0, _parts, _threads);
  }
}

bool GroupCounts::Settle() {
  for (const auto& top : _tops) {
    if (top) {
      absl::c_move(top->Take(), std::back_inserter(_found));
    }
  }
  const auto proven = static_cast<uint64_t>(_floor.Proven());
  std::erase_if(_found,
                [&](const KeyCount& key) { return key.count < proven; });
  absl::c_sort(_found, [](const KeyCount& l, const KeyCount& r) {
    return l.count > r.count;
  });
  auto most_dropped = static_cast<uint64_t>(_floor.LeastKept() - 1);
  if (_found.size() > _most_winners) {
    most_dropped = std::max(most_dropped, _found[_most_winners].count);
    _found.resize(_most_winners);
  }
  _most_left_out = std::max(_most_left_out, most_dropped);
  if (const uint64_t kth =
        _found.size() < _limit ? 0 : _found[_limit - 1].count;
      kth < _most_left_out) {
    _floor.Raise(static_cast<int64_t>(kth), kth > 1 && most_dropped == kth);
    TakeBinsAbove(kth > 1 ? kth - 1 : 0);
    return false;
  }
  _winners = std::make_unique<Winners>(std::move(_found));
  _tops.clear();
  _memory->SetZero();
  return true;
}

void GroupCounts::MarkLive(size_t word) {
  PinnedHashRuns pinned{duckdb::BufferManager::GetBufferManager(_context)};
  const size_t end = std::min(_windows.size(), (word + 1) * 64);
  for (size_t i = word * 64; i < end; ++i) {
    const auto& window = _windows[i];
    if (window.runs == 0) {
      continue;
    }
    const HashRuns runs{pinned.Of(*window.block) + window.begin, window.runs};
    _live[word] |= static_cast<uint64_t>(_winners->HasAny(runs)) << (i % 64);
  }
}

bool GroupCounts::IsProven() const {
  if (_most_left_out == 0) {
    return true;
  }
  const auto slots = _winners->Slots();
  WinnerKeys keys{_allocator, _keys.types, slots.size()};
  size_t mixed = 0;
  size_t seen = 0;
  for (const auto& reader : std::span{_readers}.first(_reading)) {
    mixed += keys.AddOthers(reader->Keys());
    seen += reader->Keys().Count();
  }
  SDB_ASSERT(seen <= _groups);
  mixed += _groups - seen;
  const auto high_enough = absl::c_count_if(
    slots, [&](const KeyCount& slot) { return slot.count >= _most_left_out; });
  return static_cast<size_t>(high_enough) >= _limit + mixed;
}

}  // namespace irs
