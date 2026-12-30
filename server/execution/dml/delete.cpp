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

#include "server/execution/dml/delete.hpp"

#include <absl/algorithm/container.h>

#include <magic_enum/magic_enum.hpp>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/view.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {
namespace {

struct SearchDeleteGlobalState final : TableWriteState {
  std::shared_ptr<search::Store> store;
  const search::StoreVersion* version = nullptr;
  RemovedRows removed;
};

struct SearchDeleteLocalState final : duckdb::LocalSinkState {
  irs::DocRemovalBuilder positions;
  WrittenRows written;
};

duckdb::idx_t InputOf(const duckdb::Expression& expression) {
  return irs::utils::downCast<duckdb::BoundReferenceExpression>(expression)
    .Index();
}

duckdb::Vector PlacesOf(const search::StoreVersion& version,
                        const duckdb::Vector& addresses) {
  const auto rows = addresses.Values<int64_t>();
  duckdb::Vector places{duckdb::LogicalType::ROW_TYPE, rows.size()};
  duckdb::FlatVector::SetSize(places, rows.size());
  auto* out = duckdb::FlatVector::GetDataMutable<int64_t>(places);
  search::RowPlaces place{version};
  for (duckdb::idx_t i = 0; i != rows.size(); ++i) {
    const auto address = static_cast<uint64_t>(rows.GetValueUnsafe(i));
    out[i] = static_cast<int64_t>(place.Of(address));
  }
  return places;
}

}  // namespace

SereneDBSearchDelete::SereneDBSearchDelete(duckdb::PhysicalPlan& plan,
                                           const catalog::Object& table,
                                           duckdb::LogicalDelete& del,
                                           duckdb::PhysicalOperator& child)
  : TableWrite{plan, table.header.oid, std::move(del.types),
               del.estimated_cardinality, del.return_chunk},
    _row_id_handling{del.row_id_handling},
    _name{table.header.name},
    _row_id{InputOf(*del.expressions.front())} {
  if (_return_chunk) {
    _returned.reserve(GetTypes().size());
    const auto columns = del.return_columns.size();
    const auto add = [&](duckdb::idx_t column) {
      if (column < columns) {
        _returned.push_back(
          InputOf(*del.expressions[del.return_columns[column]]));
        return;
      }
      if (del.returning_virtual_columns[column - columns] ==
          kColumnIdentifierRowId) {
        _returned_row_id = _returned.size();
        _returned.push_back(_row_id);
        return;
      }
      SDB_ASSERT(del.returning_virtual_columns[column - columns] ==
                 kColumnIdentifierTableOid);
      _returned.push_back(duckdb::DConstants::INVALID_INDEX);
    };
    if (del.returned.empty()) {
      for (duckdb::idx_t column = 0; column != GetTypes().size(); ++column) {
        add(column);
      }
    } else {
      absl::c_for_each(del.returned, add);
    }
    SDB_ASSERT(_returned.size() == GetTypes().size());
  }
  children.emplace_back(child);
}

duckdb::InsertionOrderPreservingMap<std::string>
SereneDBSearchDelete::ParamsToString() const {
  duckdb::InsertionOrderPreservingMap<std::string> result;
  result["Table"] = _name;
  result["Row Ids"] = magic_enum::enum_name(_row_id_handling);
  return result;
}

std::unique_ptr<duckdb::GlobalSinkState>
SereneDBSearchDelete::GetGlobalSinkState(duckdb::ClientContext& context) const {
  const auto& table = ConnectionContext::Get(context).View().Get(_table);
  auto state = std::make_unique<SearchDeleteGlobalState>();
  state->store = std::static_pointer_cast<search::Store>(table.running);
  auto& writes = ConnectionContext::Get(context).Transaction().Writes();
  writes.RegisterWriter(state->store, table, false);
  if (_return_chunk) {
    state->version = &writes.PinnedVersion(context, *state->store);
  }
  state->removed.Start(context, *state->store, _row_id_handling);
  Start(context, state->written);
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> SereneDBSearchDelete::GetLocalSinkState(
  duckdb::ExecutionContext& context) const {
  auto lstate = std::make_unique<SearchDeleteLocalState>();
  Start(context.client, lstate->written);
  return lstate;
}

duckdb::SinkResultType SereneDBSearchDelete::Sink(
  duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
  duckdb::OperatorSinkInput& input) const {
  auto& gstate =
    irs::utils::downCast<SearchDeleteGlobalState>(input.global_state);
  auto& lstate =
    irs::utils::downCast<SearchDeleteLocalState>(input.local_state);
  if (!gstate.removed.Register(chunk, _row_id)) {
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  gstate.removed.Add(chunk.data[_row_id], lstate.positions);
  ReportProgress(context.client, chunk);

  if (!_return_chunk) {
    lstate.written.count += chunk.size();
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  duckdb::DataChunk row;
  row.InitializeEmpty(GetTypes());
  for (duckdb::idx_t i = 0; i < row.ColumnCount(); ++i) {
    const auto from = _returned[i];
    if (from == duckdb::DConstants::INVALID_INDEX) {
      row.data[i].Reference(duckdb::Value::BIGINT(static_cast<int64_t>(_table)),
                            duckdb::count_t(chunk.size()));
    } else if (i == _returned_row_id && gstate.version->insertion_order) {
      row.data[i].Reference(PlacesOf(*gstate.version, chunk.data[from]));
    } else {
      row.data[i].Reference(chunk.data[from]);
    }
  }
  row.SetCardinalityUnsafe(chunk.size());
  lstate.written.Add(row);
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType SereneDBSearchDelete::Combine(
  duckdb::ExecutionContext&, duckdb::OperatorSinkCombineInput& input) const {
  auto& gstate =
    irs::utils::downCast<SearchDeleteGlobalState>(input.global_state);
  auto& lstate =
    irs::utils::downCast<SearchDeleteLocalState>(input.local_state);
  absl::MutexLock lock{&gstate.mutex};
  gstate.removed.Take(lstate.positions);
  gstate.written.Take(lstate.written);
  return duckdb::SinkCombineResultType::FINISHED;
}

duckdb::SinkFinalizeType SereneDBSearchDelete::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  auto& gstate =
    irs::utils::downCast<SearchDeleteGlobalState>(input.global_state);
  gstate.removed.Remove(context, gstate.store);
  ConnectionContext::Get(context).Transaction().Writes().CheckKeys(
    context, *gstate.store, search::KeyConflict::Unique);
  return duckdb::SinkFinalizeType::READY;
}

}  // namespace sdb::connector
