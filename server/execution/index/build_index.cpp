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

#include "server/execution/index/build_index.hpp"

#include <absl/strings/str_cat.h>

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>

#include "iresearch/index/segment/session.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/catalog/transaction.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/index/sink_writer.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/layout.hpp"
#include "server/storage/store.hpp"
#include "server/storage/writes.hpp"

namespace sdb::connector {
namespace {

struct BuildState final : duckdb::GlobalSinkState {
  std::string name;
  std::shared_ptr<search::Store> store;
  search::LayoutPtr layout;
  pg::ProgressMetrics* progress = nullptr;
};

struct BuildPart final : duckdb::LocalSinkState {
  std::unique_ptr<irs::SegmentSession> trx;
  std::optional<SearchSinkInsertBaseImpl> sink;
  std::optional<duckdb::Vector> key;
};

class BuildIndex final : public duckdb::PhysicalOperator {
 public:
  BuildIndex(duckdb::PhysicalPlan& plan, duckdb::LogicalBuildIndex& build,
             duckdb::PhysicalOperator& rows)
    : PhysicalOperator{plan,
                       duckdb::PhysicalOperatorType::BUILD_INDEX,
                       {duckdb::LogicalType::BOOLEAN},
                       rows.estimated_cardinality},
      _name{build.GetName()},
      _index{build.index},
      _input{std::move(build.input)},
      _command{std::move(build.command)} {
    children.emplace_back(rows);
  }

  std::string GetName() const final { return _name; }
  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return true; }
  bool IsSource() const final { return true; }

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final {
    if (_command) {
      _command->Begin(context);
    }
    auto state = std::make_unique<BuildState>();
    const auto& made = ConnectionContext::Get(context).View().Find(_index);
    if (!made) {
      return state;
    }
    const auto& index = *made;
    state->name = index.header.name;
    state->store = std::static_pointer_cast<search::Store>(index.running);
    auto& writes = ConnectionContext::Get(context).Transaction().Writes();
    writes.RegisterWriter(state->store, index);
    state->layout = writes.LayoutToWrite(*state->store);
    state->progress = &ConnectionContext::Get(context).Progress();
    if (estimated_cardinality > 0) {
      pg::ProgressMetrics::Set(state->progress->tuples_total,
                               static_cast<int64_t>(estimated_cardinality));
    }
    return state;
  }

  std::unique_ptr<duckdb::LocalSinkState> GetLocalSinkState(
    duckdb::ExecutionContext& context) const final {
    const auto& state = irs::utils::downCast<BuildState>(*sink_state);
    auto part = std::make_unique<BuildPart>();
    if (!state.store) {
      return part;
    }
    const auto& config = *state.layout->Config();
    part->trx = std::make_unique<irs::SegmentSession>(
      state.store->Session(*state.layout));
    part->sink.emplace(
      *part->trx,
      [&config, &client = context.client](irs::field_id field) {
        return config.Acquire(client, field);
      },
      MakeEntryInfoProvider(config), config.pk);
    return part;
  }

  duckdb::SinkResultType Sink(duckdb::ExecutionContext&,
                              duckdb::DataChunk& chunk,
                              duckdb::OperatorSinkInput& input) const final {
    auto& part = irs::utils::downCast<BuildPart>(input.local_state);
    if (!part.trx) {
      return duckdb::SinkResultType::FINISHED;
    }
    const auto rows = chunk.size();
    const std::span values{chunk.data};
    const auto keys = values.subspan(_input.columns.size(), _input.key_parts);
    const auto computed = values.subspan(_input.columns.size() + keys.size());
    SDB_ASSERT(computed.size() == _input.expressions.size());
    auto& sink = *part.sink;
    sink.InitImpl(rows, KeyOf(part, keys));
    for (size_t i = 0; i != _input.columns.size(); ++i) {
      sink.SwitchFieldImpl(_input.columns[i], values[i].GetType(), values[i],
                           rows);
    }
    for (size_t i = 0; i != computed.size(); ++i) {
      sink.SwitchExpressionImpl(_input.expressions[i], computed[i].GetType(),
                                computed[i], rows);
    }
    sink.FinishImpl();
    irs::utils::downCast<BuildState>(input.global_state)
      .progress->AddTuples(static_cast<int64_t>(rows));
    SDB_WAIT_ON_FAILURE("pause_create_index_mid_build");
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }

  duckdb::SinkCombineResultType Combine(
    duckdb::ExecutionContext& context,
    duckdb::OperatorSinkCombineInput& input) const final {
    const auto& state = irs::utils::downCast<BuildState>(input.global_state);
    auto& part = irs::utils::downCast<BuildPart>(input.local_state);
    if (!part.trx) {
      return duckdb::SinkCombineResultType::FINISHED;
    }
    part.sink.reset();
    std::span<const irs::WrittenSegment> flushed;
    try {
      flushed = part.trx->Flush(true);
    } catch (const std::exception& e) {
      part.trx.reset();
      irs::pg::ThrowWithContext(
        absl::StrCat("failed to flush index '", state.name, "'"), e);
    }
    ConnectionContext::Get(context.client)
      .Transaction()
      .Writes()
      .AddOwnSegments(context.client, state.store, std::move(part.trx), flushed,
                      state.layout->Holds(), false);
    return duckdb::SinkCombineResultType::FINISHED;
  }

  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext& context, duckdb::DataChunk&,
    duckdb::OperatorSourceInput&) const final {
    if (_command) {
      _command->Run(context.client, nullptr);
    }
    return duckdb::SourceResultType::FINISHED;
  }

 private:
  const duckdb::Vector* KeyOf(BuildPart& part,
                              std::span<duckdb::Vector> parts) const {
    if (_input.key_struct.id() == duckdb::LogicalTypeId::INVALID) {
      return parts.empty() ? nullptr : &parts.front();
    }
    if (!part.key) {
      part.key.emplace(_input.key_struct);
    }
    auto& fields = duckdb::StructVector::GetEntries(*part.key);
    SDB_ASSERT(fields.size() == parts.size());
    for (size_t i = 0; i != parts.size(); ++i) {
      fields[i].Reference(parts[i]);
    }
    return &*part.key;
  }

  std::string _name;
  catalog::Oid _index;
  duckdb::IndexInput _input;
  std::unique_ptr<const duckdb::Command> _command;
};

}  // namespace

duckdb::PhysicalOperator& PlanBuildIndex(duckdb::PhysicalPlanGenerator& planner,
                                         duckdb::LogicalBuildIndex& build,
                                         duckdb::PhysicalOperator& rows) {
  return planner.Make<BuildIndex>(build, rows);
}

}  // namespace sdb::connector
