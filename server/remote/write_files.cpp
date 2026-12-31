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

#include "server/remote/write_files.hpp"

#include <absl/algorithm/container.h>

#include <functional>
#include <utility>

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/order/order.hpp"
#include "server/execution/projection/projection.hpp"
#include "server/planner/expression/reference.hpp"

namespace sdb::catalog {
namespace {

struct SinkState final : duckdb::GlobalSinkState {
  std::unique_ptr<RemoteSink> own;
  RemoteSink* sink = nullptr;
  uint64_t done = 0;
};

struct ThreadSinkState final : duckdb::LocalSinkState {
  std::unique_ptr<RemoteSink> sink;
  duckdb::DataChunk rows;
};

bool IsWhole(const std::vector<std::unique_ptr<duckdb::Expression>>& columns,
             size_t width) {
  if (columns.size() != width) {
    return false;
  }
  duckdb::idx_t next = 0;
  return absl::c_all_of(columns, [&](const auto& column) {
    return column->GetExpressionType() == duckdb::ExpressionType::BOUND_REF &&
           irs::utils::downCast<duckdb::BoundReferenceExpression>(*column)
               .Index() == next++;
  });
}

duckdb::PhysicalOperator& Order(duckdb::ClientContext& context,
                                duckdb::PhysicalPlanGenerator& planner,
                                duckdb::PhysicalOperator& child,
                                std::vector<duckdb::BoundOrderByNode> keys) {
  const auto& types = child.GetTypes();
  std::vector<duckdb::idx_t> columns(types.size());
  absl::c_iota(columns, duckdb::idx_t{0});
  auto& order = planner.Make<duckdb::PhysicalOrder>(
    context, types, types, std::move(keys), std::move(columns), std::nullopt,
    child.estimated_cardinality);
  order.children.push_back(child);
  return order;
}

}  // namespace

CopyToFiles::CopyToFiles(duckdb::PhysicalPlan& plan,
                         duckdb::CopyFunction function, duckdb::idx_t rows)
  : PhysicalCopyToFile{plan,
                       duckdb::GetCopyFunctionReturnLogicalTypes(
                         duckdb::CopyFunctionReturnType::WRITTEN_FILES),
                       std::move(function), nullptr, rows} {
  temp_file = duckdb::CopyTempFile::Never;
  per_thread_output = false;
  parallel = true;
  overwrite_mode = duckdb::CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
  return_type = duckdb::CopyFunctionReturnType::WRITTEN_FILES;
  filename_pattern.SetFilenamePattern("{uuidv7}");
}

std::unique_ptr<duckdb::GlobalSinkState> CopyToFiles::GetGlobalSinkState(
  duckdb::ClientContext& context) const {
  if (!duckdb::FileSystem::IsRemoteFile(file_path)) {
    duckdb::FileSystem::GetFileSystem(context).CreateDirectoriesRecursive(
      file_path);
  }
  return PhysicalCopyToFile::GetGlobalSinkState(context);
}

void CopyToFiles::Set(FileLayout& layout) {
  bind_data = std::move(layout.bind_data);
  file_path = std::move(layout.directory);
  file_extension = std::move(layout.extension);
  names = std::move(layout.names);
  expected_types = std::move(layout.types);
  partition_output = !layout.partition_columns.empty();
  partition_columns = std::move(layout.partition_columns);
  write_empty_file = partition_output;
  write_partition_columns = layout.writes_partition_columns;
  hive_file_pattern = layout.partition_directories;
  file_size_bytes = layout.file_bytes;
  batch_size = layout.group_rows;
  batch_size_bytes = layout.group_bytes;
  if (partition_output) {
    order_columns = std::move(layout.order);
  }
}

std::unique_ptr<duckdb::GlobalSinkState> WriteSink::GetGlobalSinkState(
  duckdb::ClientContext& context) const {
  auto state = std::make_unique<SinkState>();
  if (!takes_files) {
    state->sink = &Open(context, state->own);
  }
  return state;
}

std::unique_ptr<duckdb::LocalSinkState> WriteSink::GetLocalSinkState(
  duckdb::ExecutionContext&) const {
  return std::make_unique<ThreadSinkState>();
}

duckdb::SinkResultType WriteSink::Sink(duckdb::ExecutionContext& context,
                                       duckdb::DataChunk& chunk,
                                       duckdb::OperatorSinkInput& input) const {
  auto& state = irs::utils::downCast<SinkState>(input.global_state);
  if (takes_files) {
    if (!state.sink) {
      state.sink = &Open(context.client, state.own);
    }
    const auto files =
      irs::utils::downCast<CopyToFiles>(children[0].get()).WrittenFiles();
    const auto first = duckdb::FlatVector::GetData<uint64_t>(chunk.data[0])[0];
    state.sink->Written(files.subspan(first, chunk.size()));
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }
  auto& local = irs::utils::downCast<ThreadSinkState>(input.local_state);
  if (parallel && !local.sink) {
    local.sink = state.sink->Another();
  }
  auto& sink = local.sink ? *local.sink : *state.sink;
  if (columns.empty()) {
    sink.Write(chunk);
  } else {
    Pick(chunk, columns, local.rows);
    sink.Write(local.rows);
  }
  return duckdb::SinkResultType::NEED_MORE_INPUT;
}

duckdb::SinkCombineResultType WriteSink::Combine(
  duckdb::ExecutionContext&, duckdb::OperatorSinkCombineInput& input) const {
  if (auto& sink =
        irs::utils::downCast<ThreadSinkState>(input.local_state).sink) {
    sink->Finish();
  }
  return duckdb::SinkCombineResultType::FINISHED;
}

duckdb::SinkFinalizeType WriteSink::Finalize(
  duckdb::Pipeline&, duckdb::Event&, duckdb::ClientContext& context,
  duckdb::OperatorSinkFinalizeInput& input) const {
  auto& state = irs::utils::downCast<SinkState>(input.global_state);
  if (!state.sink) {
    state.sink = &Open(context, state.own);
  }
  state.done = state.sink->Finish();
  return duckdb::SinkFinalizeType::READY;
}

duckdb::SourceResultType WriteSink::GetDataInternal(
  duckdb::ExecutionContext&, duckdb::DataChunk& chunk,
  duckdb::OperatorSourceInput&) const {
  Answer(chunk,
         sink_state ? irs::utils::downCast<SinkState>(*sink_state).done : 0);
  chunk.SetChildCardinality(1);
  return duckdb::SourceResultType::FINISHED;
}

void Pick(duckdb::DataChunk& from, const std::vector<duckdb::idx_t>& columns,
          duckdb::DataChunk& to) {
  if (to.ColumnCount() == 0) {
    std::vector<duckdb::LogicalType> types;
    types.reserve(columns.size());
    for (const auto column : columns) {
      types.push_back(from.data[column].GetType());
    }
    to.InitializeEmpty(types);
  }
  for (duckdb::idx_t i = 0; i != columns.size(); ++i) {
    to.data[i].Reference(from.data[columns[i]]);
  }
  to.SetChildCardinality(from.size());
}

duckdb::PhysicalOperator& Project(
  duckdb::PhysicalPlanGenerator& planner, duckdb::PhysicalOperator& child,
  std::vector<std::unique_ptr<duckdb::Expression>> expressions) {
  if (IsWhole(expressions, child.GetTypes().size())) {
    return child;
  }
  std::vector<duckdb::LogicalType> types;
  types.reserve(expressions.size());
  for (const auto& expression : expressions) {
    types.push_back(expression->GetReturnType());
  }
  auto& projection = planner.Make<duckdb::PhysicalProjection>(
    std::move(types), std::move(expressions), child.estimated_cardinality);
  projection.children.push_back(child);
  return projection;
}

void PlanFiles(duckdb::ClientContext& context,
               duckdb::PhysicalPlanGenerator& planner, WriteSink& sink,
               CopyToFiles& copy, FileLayout& layout,
               duckdb::PhysicalOperator& child) {
  std::reference_wrapper<duckdb::PhysicalOperator> rows = child;
  if (layout.partition_columns.empty() && !layout.order.empty()) {
    rows = Order(context, planner, rows, std::move(layout.order));
  }
  rows = Project(planner, rows, std::move(layout.projection));
  copy.Set(layout);
  copy.children.push_back(rows);
  sink.takes_files = true;
  sink.children.push_back(copy);
}

}  // namespace sdb::catalog
