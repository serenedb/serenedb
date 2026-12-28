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

#include <algorithm>
#include <cstddef>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "server/execution/sort/keyed_rows.hpp"
#include "server/execution/sort/parts_ahead.hpp"
#include "server/execution/sort/row_format.hpp"
#include "server/execution/sort/row_merge.hpp"
#include "server/execution/sort/row_sorter.hpp"

namespace irs {

class ParallelSort {
 public:
  struct Key {
    size_t column;
    duckdb::OrderModifiers modifiers;
  };

  ParallelSort(duckdb::ClientContext& context,
               std::span<const duckdb::LogicalType> types,
               std::vector<Key> keys, std::span<const duckdb::idx_t> output,
               size_t rows, RowSorter::Reader reader);

  ParallelSort(const ParallelSort&) = delete;
  ParallelSort& operator=(const ParallelSort&) = delete;

  template<typename Fill>
  void Append(size_t tasks, const Fill& fill) {
    ParallelFor(_context, tasks, [&](size_t task) {
      RowSorter::Local local{_sorter};
      duckdb::DataChunk keys;
      keys.InitializeEmpty(_columns.OrderTypes());
      duckdb::DataChunk rows;
      _columns.Initialize(duckdb::BufferAllocator::Get(_context), rows);
      fill(task, [&](const duckdb::DataChunk& input) {
        _context.InterruptCheck();
        for (size_t i = 0; i < _keys.size(); ++i) {
          keys.data[i].Reference(input.data[_keys[i].column]);
        }
        _columns.Fill(input, keys, rows);
        _sorter.Append(local, rows);
      });
      _sorter.Finish(local);
    });
  }

  template<typename Use>
  void ReadRows(const Use& use) {
    const auto merging = _sorter.StartMerge(STANDARD_VECTOR_SIZE, {});
    Scan(merging, [&](size_t, RowMerge::Scan& scan, const auto& visit) {
      size_t row = scan.First();
      visit([&](duckdb::DataChunk& rows) {
        use(row, rows);
        row += rows.size();
      });
    });
  }

  template<typename Use>
  void ReadInOrder(const Use& use) {
    auto merging = _sorter.StartMerge(0, {});
    const size_t held_parts = merging.SplitForOneReader(_context);
    duckdb::StateWithBlockableTasks reader;
    PartsAhead ahead{_context, reader, *merging.merge, _format,
                     std::max<size_t>(held_parts, 1)};
    const auto filled = std::make_shared<duckdb::InterruptDoneSignalState>();
    const duckdb::InterruptState interrupt{std::weak_ptr{filled}};
    duckdb::DataChunk rows;
    rows.Initialize(duckdb::BufferAllocator::Get(_context),
                    _columns.OutputTypes());
    for (auto result = duckdb::SourceResultType::HAVE_MORE_OUTPUT;
         result != duckdb::SourceResultType::FINISHED;) {
      _context.InterruptCheck();
      rows.Reset();
      result = ahead.Next(rows, interrupt);
      if (result == duckdb::SourceResultType::BLOCKED) {
        filled->Await();
      } else if (result == duckdb::SourceResultType::HAVE_MORE_OUTPUT) {
        use(rows);
      }
    }
  }

  template<typename Start, typename ReadPart>
  void ReadParts(const Start& start, const ReadPart& read_part) {
    const auto merging = _sorter.StartMerge(0, {});
    start(merging.merge->Parts());
    Scan(merging, [&](size_t part, RowMerge::Scan&, const auto& visit) {
      read_part(part, visit);
    });
  }

 private:
  template<typename ReadPart>
  void Scan(const RowSorter::Merging& merging, const ReadPart& read_part) {
    Workers workers = QueryWorkers(_context);
    workers.width = std::min(workers.width, merging.threads);
    ParallelFor(workers, merging.merge->Parts(), [&](size_t part) {
      RowGatherer gatherer{_format};
      duckdb::DataChunk rows;
      rows.Initialize(duckdb::BufferAllocator::Get(_context),
                      _columns.OutputTypes());
      RowMerge::Scan::Buffers buffers;
      RowMerge::Scan scan{*merging.merge, part, buffers};
      read_part(part, scan, [&](const auto& use) {
        while (scan.Next(gatherer, rows) != 0) {
          _context.InterruptCheck();
          use(rows);
          rows.Reset();
          scan.Forget();
        }
      });
      scan.Finish();
    });
  }

  duckdb::ClientContext& _context;
  const std::vector<Key> _keys;
  const KeyedRows _columns;
  const RowFormat _format;
  RowSorter _sorter;
};

}  // namespace irs
