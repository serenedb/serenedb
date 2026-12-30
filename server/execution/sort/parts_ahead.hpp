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

#include <absl/base/thread_annotations.h>

#include <algorithm>
#include <cstddef>
#include <memory>
#include <optional>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/sort/row_format.hpp"
#include "server/execution/sort/row_merge.hpp"

namespace irs {

class PartsAhead {
 public:
  PartsAhead(duckdb::ClientContext& context,
             duckdb::StateWithBlockableTasks& reader, RowMerge& merge,
             const RowFormat& format, size_t window)
    : _context{context},
      _reader{reader},
      _merge{merge},
      _format{format},
      _merger{format},
      _slots(window),
      _executor{context} {}

  PartsAhead(const PartsAhead&) = delete;
  PartsAhead& operator=(const PartsAhead&) = delete;

  duckdb::SourceResultType Next(duckdb::DataChunk& to,
                                const duckdb::InterruptState& interrupt);
  size_t Part() const { return _part; }

 private:
  using Chunks = TrackedVector<std::unique_ptr<duckdb::DataChunk>>;

  struct Merger {
    explicit Merger(const RowFormat& format) : gatherer{format} {}

    RowGatherer gatherer;
    RowMerge::Scan::Buffers buffers;
  };

  struct Slot {
    std::optional<RowMerge::Scan> scan;
    Chunks chunks;
    size_t size = 0;
    bool is_filled = false;
  };

  Slot& SlotOf(size_t part) { return _slots[part % _slots.size()]; }
  size_t EndAhead() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_reader.lock) {
    return std::min(_part + _ahead, _merge.Parts());
  }
  std::optional<size_t> TakePart() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_reader.lock);
  void StartHelpers() ABSL_EXCLUSIVE_LOCKS_REQUIRED(_reader.lock);
  void Help();
  void Fill(size_t part, Merger& merger);
  void Advance();

  duckdb::ClientContext& _context;
  duckdb::StateWithBlockableTasks& _reader;
  RowMerge& _merge;
  const RowFormat& _format;
  Merger _merger;
  std::optional<RowMerge::Scan> _own;
  size_t _part = 0;
  size_t _given = 0;
  std::vector<Slot> _slots;
  size_t _ahead ABSL_GUARDED_BY(_reader.lock) = 1;
  size_t _next ABSL_GUARDED_BY(_reader.lock) = 0;
  size_t _helpers ABSL_GUARDED_BY(_reader.lock) = 0;
  std::vector<Chunks> _free ABSL_GUARDED_BY(_reader.lock);
  std::vector<std::unique_ptr<Merger>> _idle ABSL_GUARDED_BY(_reader.lock);
  duckdb::ErrorData _error ABSL_GUARDED_BY(_reader.lock);
  duckdb::TaskExecutor _executor;
};

}  // namespace irs
