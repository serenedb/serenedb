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

#include <absl/algorithm/container.h>

#include <optional>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/iceberg/core/metadata/snapshot/iceberg_snapshot.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/function/iceberg_listing.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

using Snapshot = const IcebergSnapshot*;

Value Unsigned(std::optional<int64_t> number) {
  return number ? Value::UBIGINT(static_cast<uint64_t>(*number))
                : Value{LogicalType::UBIGINT};
}

constexpr std::tuple kColumns{
  Col{"sequence_number",
      [](Snapshot row) { return Unsigned(row->sequence_number); },
      kListedUnsigned},
  Col{"snapshot_id", [](Snapshot row) { return Unsigned(row->snapshot_id); },
      kListedUnsigned},
  Col{"timestamp_ms",
      [](Snapshot row) { return Value::TIMESTAMPMS(row->timestamp_ms); },
      [] { return LogicalType{LogicalTypeId::TIMESTAMP_MS}; }},
  Col{"manifest_list",
      [](Snapshot row) { return NonEmptyText(row->manifest_list); }},
  Col{"operation",
      [](Snapshot row) { return IcebergOperationName(row->operation); }},
};

ListedRows<Snapshot> List(ClientContext&, TableFunctionInitInput& input) {
  const auto& snapshots =
    downCast<ListedScan>(*input.bind_data).scan->metadata.snapshots;
  std::vector<Snapshot> rows;
  rows.reserve(snapshots.size());
  for (const auto& [id, snapshot] : snapshots) {
    rows.push_back(&snapshot);
  }
  absl::c_sort(rows, [](Snapshot left, Snapshot right) {
    return std::pair{left->sequence_number, left->timestamp_ms.value} <
           std::pair{right->sequence_number, right->timestamp_ms.value};
  });
  return rows;
}

}  // namespace

void AddIcebergSnapshots(BuiltinFunctions& loader) {
  loader.AddFunction(ListingFunction<kColumns, List, BindListedTable>(
    "iceberg_snapshots", ListedTableSignature(false)));
}

}  // namespace duckdb
