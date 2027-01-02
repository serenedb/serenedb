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
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/io/buffer/block_handle.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/temporary_memory_manager.hpp"
#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/aggregate/hash_runs.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/group_runs.hpp"
#include "server/planner/expression/expression.hpp"

namespace irs {

struct GroupKeys {
  std::vector<duckdb::idx_t> columns;
  std::vector<std::unique_ptr<duckdb::Expression>> expressions;
  std::vector<duckdb::LogicalType> types;
  bool are_columns = false;
};

class KeyReader {
 public:
  KeyReader(duckdb::ClientContext& context, const GroupKeys& keys);

  duckdb::DataChunk& Read(duckdb::DataChunk& rows);

 private:
  const GroupKeys& _keys;
  std::optional<duckdb::ExpressionExecutor> _executor;
  duckdb::DataChunk _values;
};

class KeyRuns {
 public:
  size_t Find(duckdb::DataChunk& keys, size_t rows_to_come);
  size_t Write(uint64_t* out) const;

 private:
  duckdb::GroupRuns _runs;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH};
  size_t _rows = 0;
};

struct HashRunBlock {
  std::shared_ptr<duckdb::BlockHandle> handle;
  size_t runs = 0;
};

struct HashRunWindow {
  HashRunBlock* block = nullptr;
  uint32_t begin = 0;
  uint32_t passed_rows = 0;
  uint16_t rows = 0;
  uint16_t runs = 0;
  uint16_t offset = 0;
};

class HashRunWriter {
 public:
  HashRunWriter(duckdb::ClientContext& context, const GroupKeys& keys,
                std::span<HashRunWindow> windows)
    : _context{context}, _windows{windows}, _keys{context, keys} {}

  void Write(duckdb::DataChunk& rows, size_t window, size_t offset,
             const duckdb::SelectionVector* sel);
  void Close() { _pin.Destroy(); }

  std::deque<HashRunBlock>& Blocks() { return _blocks; }
  std::span<const duckdb::AllocatedData> Loads() const { return _loads; }

 private:
  HashRunBlock& BlockFor(size_t words);
  uint32_t* LoadsFor(size_t rows);

  duckdb::ClientContext& _context;
  const std::span<HashRunWindow> _windows;
  KeyReader _keys;
  KeyRuns _runs;
  std::vector<duckdb::AllocatedData> _loads;
  size_t _rows_in_loads = 0;
  std::deque<HashRunBlock> _blocks;
  duckdb::BufferHandle _pin;
  size_t _end = 0;
};

class PinnedHashRuns {
 public:
  explicit PinnedHashRuns(duckdb::ClientContext& context)
    : _buffers{duckdb::BufferManager::GetBufferManager(context)} {}

  const uint64_t* Of(HashRunBlock& block);

 private:
  duckdb::BufferManager& _buffers;
  const HashRunBlock* _block = nullptr;
  duckdb::BufferHandle _pin;
};

class Winners {
 public:
  explicit Winners(std::span<const RankedKey> keys);

  size_t Count() const { return _keys.size() - 1; }

  template<typename Use>
  IRS_FORCE_INLINE void ForEachIn(HashRuns runs, const Use& use) const {
    _bins.ForEachIn(runs, [&](size_t i) IRS_FORCE_INLINE {
      const uint64_t key = HashRun::KeyOf(runs[i]);
      size_t slot = _first_slots[HashRun::BinOf(key)];
      while (_keys[slot] < key) {
        ++slot;
      }
      if (_keys[slot] == key && slot != Count()) {
        use(i, slot);
      }
    });
  }

 private:
  BinSet _bins;
  std::unique_ptr<uint32_t[]> _first_slots;
  std::vector<uint64_t> _keys;
};

class WinnerKeys {
 public:
  WinnerKeys(duckdb::Allocator& allocator,
             std::span<const duckdb::LogicalType> types, size_t slots);

  bool Has(size_t slot) const { return _has[slot]; }
  size_t Count() const { return _count; }
  size_t CountMixed() const;
  void Add(const duckdb::DataChunk& keys, size_t row, size_t slot);
  void AddOthers(const WinnerKeys& other);

 private:
  duckdb::DataChunk _keys;
  std::vector<bool> _has;
  std::vector<bool> _mixed;
  size_t _count = 0;
};

class WinnerReader {
 public:
  WinnerReader(duckdb::ClientContext& context, const GroupKeys& keys,
               std::span<const HashRunWindow> windows, const Winners& winners);

  size_t Select(size_t window, size_t offset, size_t rows,
                duckdb::SelectionVector& sel);
  size_t PassedRows(size_t window) const { return _windows[window].rows; }
  void NoteKeys(duckdb::DataChunk& rows);
  const WinnerKeys& Keys() const { return _winner_keys; }

 private:
  struct NewWinner {
    size_t row;
    size_t slot;
  };

  const std::span<const HashRunWindow> _windows;
  const Winners& _winners;
  KeyReader _keys;
  PinnedHashRuns _runs;
  WinnerKeys _winner_keys;
  std::vector<NewWinner> _new_winners;
};

class GroupCounts {
 public:
  GroupCounts(duckdb::ClientContext& context, const GroupKeys& keys,
              size_t limit, size_t threads);

  size_t Threads() const { return _threads; }
  void SetWindows(size_t windows) {
    SDB_ASSERT(!HasWinners() || _windows.size() == windows);
    _windows.resize(windows);
  }
  HashRunWriter& NewWriter();
  void FindWinners();
  bool HasWinners() const { return static_cast<bool>(_winners); }
  bool HasWinnersIn(size_t first_window, size_t windows) const;
  WinnerReader& NewReader();
  void AddGroups(size_t groups) {
    _groups.fetch_add(groups, std::memory_order_relaxed);
  }
  bool IsProven() const;
  void Free();

 private:
  struct Pass {
    Pass(size_t number, size_t parts, size_t threads)
      : number{number}, parts{parts}, dividers(threads) {}

    const size_t number;
    const size_t parts;
    duckdb::SharedSteps steps{4};
    std::vector<std::unique_ptr<HashRunDivider>> dividers;
    std::unique_ptr<Pass> next;
  };

  void CollectRuns();
  void Search(size_t thread);
  void SumLoads(size_t range);
  void ChooseFirstBins();
  uint64_t TakeBins();
  void PlanPasses(uint64_t rows);
  void RunPass(Pass& pass, size_t thread);
  void EndPass(Pass& pass);
  bool Settle();

  duckdb::ClientContext& _context;
  duckdb::Allocator& _allocator;
  const GroupKeys& _keys;
  const size_t _limit;
  const size_t _threads;
  const size_t _held;
  std::unique_ptr<duckdb::TemporaryMemoryState> _memory;
  std::vector<HashRunWindow> _windows;

  std::vector<std::unique_ptr<HashRunWriter>> _writers;
  std::vector<std::unique_ptr<WinnerReader>> _readers;
  std::atomic<size_t> _writing{0};
  std::atomic<size_t> _reading{0};

  duckdb::SharedSteps _steps{2};
  std::vector<HashRunBlock*> _blocks;
  size_t _runs = 0;
  size_t _searchers = 0;
  size_t _places = 0;
  std::vector<uint64_t> _loads;
  uint64_t _rows = 0;
  uint64_t _usual_load = 0;
  HeaviestFirst<uint64_t> _rounds;
  BinSet _taken;
  BinSet _joined;
  size_t _joined_bins = 0;
  uint64_t _most_left_out = 0;
  size_t _parts = 0;
  size_t _passes = 0;
  std::unique_ptr<Pass> _first_pass;
  std::atomic<uint64_t> _floor{KeyRank::LowestOf(1)};
  std::vector<std::unique_ptr<KeyCounter>> _counters;
  std::unique_ptr<TopKeys> _top;

  std::unique_ptr<Winners> _winners;
  std::atomic<size_t> _groups{0};
};

}  // namespace irs
