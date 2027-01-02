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

#include "server/planner/relation/sequence_scan.hpp"

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/catalog/sequence.hpp"
#include "server/function/table_function.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {
namespace {

struct SequenceScanData final : duckdb::TableFunctionData {
  explicit SequenceScanData(const catalog::LocalRelation& relation) noexcept
    : sequence{relation.object->header.oid},
      of_directory{relation.directory
                     ? std::static_pointer_cast<const catalog::Counter>(
                         relation.object->running)
                     : nullptr} {}

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<SequenceScanData>(*this);
  }
  bool Equals(const duckdb::FunctionData& other) const final {
    return sequence == irs::utils::downCast<SequenceScanData>(other).sequence;
  }

  const catalog::Oid sequence;
  const std::shared_ptr<const catalog::Counter> of_directory;
};

struct SequenceScanState final : duckdb::GlobalTableFunctionState {
  bool done = false;
};

void ReadSequence(duckdb::ClientContext& context,
                  duckdb::TableFunctionInput& input,
                  duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<SequenceScanState>(*input.global_state);
  if (std::exchange(state.done, true)) {
    return;
  }
  const auto& view = ConnectionContext::Get(context).View();
  const auto& data = irs::utils::downCast<SequenceScanData>(*input.bind_data);
  const auto value = data.of_directory ? data.of_directory->Value()
                                       : view.NewestOf(view.Get(data.sequence))
                                           .RunningAs<catalog::Counter>()
                                           .Value();
  const auto write = [&](size_t column, auto written) {
    duckdb::FlatVector::Writer<decltype(written)>(output.data[column], 1)
      .WriteValue(written);
  };
  write(0, value.last);
  write(1, int64_t{0});
  write(2, value.called);
  output.SetCardinalityUnsafe(1);
}

std::unique_ptr<duckdb::GlobalTableFunctionState> StartReading(
  duckdb::ClientContext&, duckdb::TableFunctionInitInput&) {
  return std::make_unique<SequenceScanState>();
}

std::unique_ptr<duckdb::NodeStatistics> OneRow(duckdb::ClientContext&,
                                               const duckdb::FunctionData*) {
  return std::make_unique<duckdb::NodeStatistics>(1, 1);
}

}  // namespace

std::unique_ptr<duckdb::LogicalGet> ScanSequence(
  const catalog::LocalRelation& sequence, duckdb::TableIndex index) {
  using duckdb::Identifier;
  using duckdb::LogicalType;
  duckdb::TableFunction function{
    "sequence_scan", {}, ReadSequence, nullptr, StartReading};
  function.cardinality = OneRow;
  auto scan = std::make_unique<duckdb::LogicalGet>(
    index, duckdb::BoundTableFunction{std::move(function)},
    std::make_unique<SequenceScanData>(sequence),
    std::vector<LogicalType>{LogicalType::BIGINT, LogicalType::BIGINT,
                             LogicalType::BOOLEAN},
    std::vector{Identifier{"last_value"}, Identifier{"log_cnt"},
                Identifier{"is_called"}});
  for (size_t i = 0; i != scan->names.size(); ++i) {
    scan->AddColumnId(i);
  }
  return scan;
}

}  // namespace sdb::connector
