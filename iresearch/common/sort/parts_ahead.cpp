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

#include "iresearch/common/sorting/parts_ahead.hpp"

#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <exception>

#include "iresearch/common/allocator.hpp"

namespace irs {

PartsAhead::PartsAhead(duckdb::ClientContext& context,
                       duckdb::StateWithBlockableTasks& reader,
                       const RowMerge& merge, const RowFormat& format,
                       size_t helpers, size_t window)
  : _context{context},
    _reader{reader},
    _merge{merge},
    _format{format},
    _most_helpers{helpers},
    _gatherer{format},
    _slots(window),
    _executor{context} {
  const absl::MutexLock lock{&_reader.lock};
  while (_helpers != std::min(_most_helpers, _merge.Parts() - 1)) {
    StartHelper();
  }
}

duckdb::SourceResultType PartsAhead::Next(
  duckdb::DataChunk& to, const duckdb::InterruptState& interrupt) {
  while (_part != _merge.Parts()) {
    if (_own) {
      _own->Forget();
      if (_own->Next(_gatherer, to) != 0) {
        return duckdb::SourceResultType::HAVE_MORE_OUTPUT;
      }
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
        part = TakePart();
        if (!part) {
          return _reader.BlockSource(interrupt);
        }
      }
    }
    if (part == _part) {
      _own.emplace(_merge, _part);
    } else if (part) {
      Fill(*part, _gatherer);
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
  if (_next == std::min(_part + _slots.size(), _merge.Parts()) ||
      _error.HasError()) {
    return std::nullopt;
  }
  return _next++;
}

void PartsAhead::StartHelper() {
  ++_helpers;
  _executor.ScheduleTask([this] { Help(); }, "MergePartsAhead");
}

void PartsAhead::Help() {
  try {
    RowGatherer gatherer{_format};
    while (true) {
      std::optional<size_t> part;
      {
        const absl::MutexLock lock{&_reader.lock};
        part = TakePart();
        if (!part) {
          --_helpers;
          return;
        }
      }
      Fill(*part, gatherer);
    }
  } catch (const std::exception& error) {
    const absl::MutexLock lock{&_reader.lock};
    _error = duckdb::ErrorData{error};
    _reader.UnblockTasks();
  }
}

void PartsAhead::Fill(size_t part, RowGatherer& gatherer) {
  Slot& slot = SlotOf(part);
  slot.scan.emplace(_merge, part);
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
    if (slot.scan->Next(gatherer, chunk) == 0) {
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
  slot.scan.reset();
  _given = 0;
  const absl::MutexLock lock{&_reader.lock};
  slot.is_filled = false;
  ++_part;
  if (_helpers != _most_helpers &&
      _next < std::min(_part + _slots.size(), _merge.Parts())) {
    StartHelper();
  }
}

}  // namespace irs
