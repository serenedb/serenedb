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

#include "server/remote/iceberg/execution/files_job.hpp"

#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/operator/iceberg_files.hpp"

namespace sdb::remote {
namespace {

using Job = std::shared_ptr<const IcebergFilesJob>;

class JobFiles final : public catalog::CopyToFiles {
 public:
  JobFiles(duckdb::PhysicalPlan& plan, Job job, duckdb::CopyFunction function,
           duckdb::idx_t rows)
    : CopyToFiles{plan, std::move(function), rows}, _job{std::move(job)} {}

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final {
    _job->Start(context);
    return CopyToFiles::GetGlobalSinkState(context);
  }

 private:
  const Job _job;
};

class JobSink final : public catalog::WriteSink {
 public:
  JobSink(duckdb::PhysicalPlan& plan, Job job,
          std::vector<duckdb::LogicalType> types)
    : WriteSink{plan, std::move(types)}, _job{std::move(job)} {}

  std::string GetName() const final { return std::string{_job->Name()}; }
  duckdb::InsertionOrderPreservingMap<std::string> ParamsToString()
    const final {
    return _job->Shown();
  }

 private:
  catalog::RemoteSink& Open(
    duckdb::ClientContext& context,
    std::unique_ptr<catalog::RemoteSink>& own) const final {
    own = _job->Open(context);
    return *own;
  }
  void Answer(duckdb::DataChunk& chunk, uint64_t done) const final {
    const auto numbers = _job->Answer(done);
    for (size_t i = 0; i != numbers.size(); ++i) {
      chunk.data[i].Append(duckdb::Value::BIGINT(numbers[i]));
    }
  }

  const Job _job;
};

}  // namespace

std::unique_ptr<duckdb::LogicalOperator> PlanIcebergFiles(
  duckdb::ClientContext& context, duckdb::TableIndex index,
  std::shared_ptr<const IcebergFilesJob> job, duckdb::BoundStatement rows,
  const duckdb::IcebergTableSchema& schema) {
  auto plan =
    std::make_unique<duckdb::LogicalIcebergFiles>(index, std::move(job));
  const auto bindings = rows.plan->GetColumnBindings();
  SDB_ASSERT(bindings.size() == schema.columns.size());
  plan->expressions.reserve(bindings.size());
  for (size_t i = 0; i != bindings.size(); ++i) {
    plan->expressions.push_back(duckdb::BoundCastExpression::AddCastToType(
      context,
      std::make_unique<duckdb::BoundColumnRefExpression>(
        rows.names[i], rows.types[i], bindings[i]),
      schema.columns[i]->type));
  }
  plan->children.push_back(std::move(rows.plan));
  return plan;
}

}  // namespace sdb::remote
namespace duckdb {

std::string LogicalIcebergFiles::GetName() const {
  return std::string{job->Name()};
}

std::vector<ColumnBinding> LogicalIcebergFiles::GetColumnBindings() {
  return GenerateColumnBindings(table_index, job->Answer(0).size());
}

void LogicalIcebergFiles::ResolveTypes() {
  types.assign(job->Answer(0).size(), LogicalType::BIGINT);
}

PhysicalOperator& PhysicalPlanGenerator::CreatePlan(LogicalIcebergFiles& op) {
  auto& sink = downCast<sdb::remote::JobSink>(
    Make<sdb::remote::JobSink>(op.job, std::move(op.types)));
  if (op.children.empty()) {
    return sink;
  }
  auto& rows = sdb::catalog::Project(*this, CreatePlan(*op.children.front()),
                                     std::move(op.expressions));
  const auto layout = op.job->Layout(context);
  auto& files = downCast<sdb::remote::JobFiles>(Make<sdb::remote::JobFiles>(
    op.job, std::move(layout->function), rows.estimated_cardinality));
  sdb::catalog::PlanFiles(context, *this, sink, files, *layout, rows);
  return sink;
}

}  // namespace duckdb
