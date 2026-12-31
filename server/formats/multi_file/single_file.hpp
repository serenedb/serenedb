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

#include <absl/synchronization/mutex.h>

#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/context.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

template<typename T>
class OpenedAtBind {
 public:
  OpenedAtBind() = default;
  OpenedAtBind(const OpenedAtBind&) {}
  OpenedAtBind& operator=(const OpenedAtBind&) = delete;

  void Set(T opened_p) { opened = std::move(opened_p); }

  T Take() const {
    absl::MutexLock guard(lock);
    return std::move(opened);
  }

 private:
  mutable absl::Mutex lock;
  mutable T opened;
};

class ScanProjection {
 public:
  ScanProjection() = default;
  ScanProjection(const TableFunctionInitInput& input,
                 std::span<const LogicalType> file_types)
    : columns(input.projection_ids) {
    types.reserve(input.column_indexes.size());
    for (const auto& column_index : input.column_indexes) {
      const auto column = column_index.GetPrimaryIndex();
      if (column == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
        types.emplace_back(LogicalType::BIGINT);
      } else if (IsVirtualColumn(column)) {
        types.emplace_back(LogicalType::BOOLEAN);
      } else {
        types.push_back(file_types[column]);
      }
    }
  }

  void InitializeScanned(ClientContext& context, DataChunk& scanned) const {
    if (!columns.empty()) {
      scanned.Initialize(BufferAllocator::Get(context), types);
    }
  }

  DataChunk& Target(DataChunk& scanned, DataChunk& output) const {
    if (columns.empty()) {
      return output;
    }
    scanned.Reset();
    return scanned;
  }

  void Emit(const DataChunk& scanned, DataChunk& output) const {
    if (!columns.empty()) {
      output.ReferenceColumns(scanned, columns);
    }
  }

 private:
  std::vector<column_t> columns;
  std::vector<LogicalType> types;
};

template<typename SCAN, typename GLOBAL>
struct RowScanFunctions {
  struct GlobalState final : public GlobalTableFunctionState {
    idx_t MaxThreads() const final { return global->MaxThreads(); }

    std::unique_ptr<GLOBAL> global;
    ScanProjection projection;
  };

  struct LocalState final : public LocalTableFunctionState {
    LocalState(ClientContext& context, const GlobalState& gstate)
      : scan(*gstate.global) {
      gstate.projection.InitializeScanned(context, scanned);
    }

    SCAN scan;
    DataChunk scanned;
    bool claimed_externally = false;
  };

  static std::unique_ptr<LocalTableFunctionState> InitLocal(
    ExecutionContext& context, TableFunctionInitInput&,
    GlobalTableFunctionState* global_state) {
    return std::make_unique<LocalState>(context.client,
                                        downCast<GlobalState>(*global_state));
  }

  static bool ClaimBatch(ClientContext&, TableFunctionInput& input) {
    auto& lstate = downCast<LocalState>(*input.local_state);
    lstate.claimed_externally = true;
    return lstate.scan.Claim();
  }

  static void FinishBatch(ClientContext&, TableFunctionInput& input) {
    downCast<LocalState>(*input.local_state).scan.Release();
  }

  static void Scan(ClientContext&, TableFunctionInput& input,
                   DataChunk& output) {
    const auto& projection =
      downCast<GlobalState>(*input.global_state).projection;
    auto& lstate = downCast<LocalState>(*input.local_state);
    auto& scan = lstate.scan;
    auto& target = projection.Target(lstate.scanned, output);
    while (true) {
      if (!scan.Claimed() && (lstate.claimed_externally || !scan.Claim())) {
        return;
      }
      if (scan.Park(input)) {
        return;
      }
      scan.UseFilterOrder(input.filter_order);
      if (scan.Scan(target, input) != 0) {
        projection.Emit(target, output);
        return;
      }
      if (input.async_result.GetResultType() == AsyncResultType::BLOCKED) {
        return;
      }
      scan.Release();
    }
  }

  static void Lookup(ClientContext&, TableFunctionInput& input,
                     DataChunk& output) {
    auto& scan = downCast<LocalState>(*input.local_state).scan;
    D_ASSERT(input.pk_lookups.size() <= STANDARD_VECTOR_SIZE);
    scan.UseFilterOrder(input.filter_order);
    scan.Lookup(input.pk_lookups, input.pk_survivors, output);
  }

  static double Progress(ClientContext&, const FunctionData*,
                         const GlobalTableFunctionState* global_state) {
    return global_state
             ? 100.0 * downCast<GlobalState>(*global_state).global->Progress()
             : 0.0;
  }
};

}  // namespace duckdb
