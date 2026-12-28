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

#include "server/execution/sort/parts_ahead.hpp"

#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <exception>
#include <utility>

#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/memory/allocator.hpp"

namespace irs {

PartsAhead::PartsAhead(duckdb::ClientContext& context,
                       duckdb::StateWithBlockableTasks& reader, RowMerge& merge,
                       const RowFormat& format, size_t window)
  : _context{context},
    _reader{reader},
    _merge{merge},
    _format{format},
    _merger{format},
    _slots(window),
    _executor{context} {}

duckdb::SourceResultType PartsAhead::Next(
  duckdb::DataChunk& to, const duckdb::InterruptState& interrupt) {
  while (_part != _merge.Parts()) {
    if (_own) {
      _own->Forget();
      if (_own->Next(_merger.gatherer, to) != 0) {
        return duckdb::SourceResultType::HAVE_MORE_OUTPUT;
      }
      _own->Finish();
      _own.reset();
      Advance();
      continue;
    }
    Slot& slot = SlotOf(_part);
    std::optional<size_t> part;
    {
      const absl::MutexLock lock{&_reader.lock};
      if (_error.HasError()) {
        _error.Throw();
      }
      if (!slot.is_filled) {
        _ahead = std::min(2 * _ahead, _slots.size());
        part = TakePart();
        StartHelpers();
        if (!part) {
          SDB_PARK_ONCE_ON_FAILURE("pause_waiting_reader");
          return _reader.BlockSource(interrupt);
        }
      }
    }
    if (part == _part) {
      _own.emplace(_merge, _part, _merger.buffers);
    } else if (part) {
      Fill(*part, _merger);
    } else if (_given != slot.size) {
      to.Reference(*slot.chunks[_given++]);
      return duckdb::SourceResultType::HAVE_MORE_OUTPUT;
    } else {
      Advance();
    }
  }
  return duckdb::SourceResultType::FINISHED;
}

std::optional<size_t> PartsAhead::TakePart() {
  if (_next == EndAhead() || _error.HasError()) {
    return std::nullopt;
  }
  if (!_free.empty()) {
    SlotOf(_next).chunks = std::move(_free.back());
    _free.pop_back();
  }
  return _next++;
}

void PartsAhead::StartHelpers() {
  const size_t wanted =
    std::min(EndAhead() - _next + _helpers, _slots.size() - 1);
  for (; _helpers < wanted; ++_helpers) {
    _executor.ScheduleTask([this] { Help(); }, "MergePartsAhead");
  }
}

void PartsAhead::Help() {
  try {
    std::unique_ptr<Merger> merger;
    while (true) {
      std::optional<size_t> part;
      {
        const absl::MutexLock lock{&_reader.lock};
        part = TakePart();
        if (!part) {
          if (merger) {
            _idle.push_back(std::move(merger));
          }
          --_helpers;
          return;
        }
        if (!merger && !_idle.empty()) {
          merger = std::move(_idle.back());
          _idle.pop_back();
        }
      }
      if (!merger) {
        merger = std::make_unique<Merger>(_format);
      }
      SDB_PARK_ONCE_ON_FAILURE("pause_part_ahead");
      Fill(*part, *merger);
    }
  } catch (const std::exception& error) {
    const absl::MutexLock lock{&_reader.lock};
    _error = duckdb::ErrorData{error};
    _reader.UnblockTasks();
  }
}

void PartsAhead::Fill(size_t part, Merger& merger) {
  Slot& slot = SlotOf(part);
  slot.scan.emplace(_merge, part, merger.buffers);
  slot.size = 0;
  while (true) {
    _context.InterruptCheck();
    if (_executor.IsCancelled()) {
      return;
    }
    if (slot.size == slot.chunks.size()) {
      slot.chunks.push_back(std::make_unique<duckdb::DataChunk>());
      slot.chunks.back()->Initialize(duckdb::BufferAllocator::Get(_context),
                                     _format.Columns().OutputTypes());
    }
    duckdb::DataChunk& chunk = *slot.chunks[slot.size];
    chunk.Reset();
    if (slot.scan->Next(merger.gatherer, chunk) == 0) {
      break;
    }
    ++slot.size;
  }
  const absl::MutexLock lock{&_reader.lock};
  slot.is_filled = true;
  if (part == _part) {
    _reader.UnblockTasks();
  }
}

void PartsAhead::Advance() {
  Slot& slot = SlotOf(_part);
  if (slot.scan) {
    slot.scan->Finish();
    slot.scan.reset();
  }
  _given = 0;
  const absl::MutexLock lock{&_reader.lock};
  slot.is_filled = false;
  if (!slot.chunks.empty()) {
    _free.push_back(std::exchange(slot.chunks, {}));
  }
  ++_part;
  StartHelpers();
}

}  // namespace irs
