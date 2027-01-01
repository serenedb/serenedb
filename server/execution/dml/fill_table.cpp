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

#include "server/execution/dml/fill_table.hpp"

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>

#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/statement/change.hpp"
#include "server/catalog/statement/create.hpp"
#include "server/catalog/transaction.hpp"
#include "server/execution/dml/table_write.hpp"
#include "server/execution/index/sink_rows.hpp"
#include "server/remote/plan.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/store.hpp"

namespace sdb::connector {
namespace {

struct FillState final : TableWriteState {
  std::optional<catalog::Change> replacing;
  std::optional<SearchSinkTable> table;
};

struct FillPart final : duckdb::LocalSinkState {
  SearchSinkRows rows;
  WrittenRows written;
};

class FillTable final : public TableWrite {
 public:
  FillTable(duckdb::PhysicalPlan& plan, catalog::NewObject created,
            std::shared_ptr<const catalog::RunScope> scope,
            duckdb::PhysicalOperator& rows, InsertOrder order)
    : TableWrite{plan,
                 created.object.header.oid,
                 {duckdb::LogicalType::BIGINT},
                 rows.estimated_cardinality,
                 false,
                 order},
      _created{std::move(created)},
      _scope{std::move(scope)} {
    children.emplace_back(rows);
  }

  std::string GetName() const final { return "CREATE_TABLE_AS"; }

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final {
    auto state = std::make_unique<FillState>();
    if (_created.before) {
      Replace(context, *state);
      return state;
    }
    catalog::Change change{context, _scope.get()};
    const auto* made = Create(change, _created);
    const auto oid = made ? made->header.oid : 0;
    std::move(change).Apply();
    if (oid != 0) {
      state->table.emplace(context,
                           ConnectionContext::Get(context).View().Get(oid));
    }
    return state;
  }

  std::unique_ptr<duckdb::LocalSinkState> GetLocalSinkState(
    duckdb::ExecutionContext&) const final {
    return std::make_unique<FillPart>();
  }

  duckdb::SinkResultType Sink(duckdb::ExecutionContext& context,
                              duckdb::DataChunk& chunk,
                              duckdb::OperatorSinkInput& input) const final {
    auto& table = irs::utils::downCast<FillState>(input.global_state).table;
    if (!table) {
      return duckdb::SinkResultType::FINISHED;
    }
    auto& part = irs::utils::downCast<FillPart>(input.local_state);
    ReportProgress(context.client, chunk);
    part.rows.Append(context.client, *table, chunk,
                     part.partition_info.batch_index);
    part.written.Add(chunk);
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }

  duckdb::SinkCombineResultType Combine(
    duckdb::ExecutionContext& context,
    duckdb::OperatorSinkCombineInput& input) const final {
    auto& state = irs::utils::downCast<FillState>(input.global_state);
    auto& part = irs::utils::downCast<FillPart>(input.local_state);
    if (state.table) {
      part.rows.Combine(context.client, *state.table);
    }
    absl::MutexLock lock{&state.mutex};
    state.written.Take(part.written);
    return duckdb::SinkCombineResultType::FINISHED;
  }

  duckdb::SinkFinalizeType Finalize(
    duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
    duckdb::OperatorSinkFinalizeInput& input) const final {
    auto& state = irs::utils::downCast<FillState>(input.global_state);
    if (state.replacing) {
      std::move(*state.replacing).Apply();
    }
    if (state.table) {
      FinishSearchSink(context, *state.table);
    }
    return duckdb::SinkFinalizeType::READY;
  }

 private:
  void Replace(duckdb::ClientContext& context, FillState& state) const {
    const auto oid = _created.object.header.oid;
    const auto& old = ConnectionContext::Get(context).View().Find(oid);
    if (!old || old->definition != _created.before) {
      catalog::ThrowConcurrentUpdate(_created.object.header.name);
    }
    ConnectionContext::Get(context).Transaction().ClaimLayout(*old, {});
    auto& change = state.replacing.emplace(context, _scope.get());
    const auto& made = *Create(change, _created);
    const auto& after = change.After();
    state.table.emplace(std::static_pointer_cast<search::Store>(made.running),
                        made.As<catalog::TableDefinition>(),
                        search::MakeLayout(after.VersionOf(oid), made));
  }

  catalog::NewObject _created;
  std::shared_ptr<const catalog::RunScope> _scope;
};

}  // namespace

duckdb::PhysicalOperator& PlanFillTable(duckdb::ClientContext& context,
                                        duckdb::PhysicalPlanGenerator& planner,
                                        duckdb::LogicalFillTable& fill,
                                        duckdb::PhysicalOperator& rows) {
  if (auto* remote = std::get_if<duckdb::NewRemoteTable>(&fill.table)) {
    return catalog::CreateRemote(
      context, planner,
      ConnectionContext::Get(context).View().Get(remote->server),
      std::move(remote->statement), std::move(remote->path), rows);
  }
  auto& created = std::get<catalog::NewObject>(fill.table);
  const auto order = PlanInsertOrder(
    context, rows, created.object.As<catalog::TableDefinition>());
  return planner.Make<FillTable>(std::move(created), std::move(fill.scope),
                                 rows, order);
}

}  // namespace sdb::connector
