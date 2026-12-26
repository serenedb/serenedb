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

#include "iresearch/iceberg/execution/iceberg_files_job.hpp"

#include <iresearch/common/types.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/operator/logical_extension_operator.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <utility>

namespace sdb::remote {
namespace {

using Job = std::shared_ptr<const IcebergFilesJob>;

std::vector<duckdb::LogicalType> TypesOf(const IcebergFilesJob& job) {
  return std::vector<duckdb::LogicalType>(job.Answer(0).size(),
                                          duckdb::LogicalType::BIGINT);
}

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
  JobSink(duckdb::PhysicalPlan& plan, Job job)
    : WriteSink{plan, TypesOf(*job)}, _job{std::move(job)} {}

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

class LogicalJob final : public duckdb::LogicalExtensionOperator {
 public:
  LogicalJob(duckdb::TableIndex index, Job job)
    : _index{index}, _job{std::move(job)} {}

  std::string GetName() const final { return std::string{_job->Name()}; }
  std::vector<duckdb::ColumnBinding> GetColumnBindings() final {
    return GenerateColumnBindings(_index, TypesOf(*_job).size());
  }
  std::vector<duckdb::TableIndex> GetTableIndex() const final {
    return {_index};
  }
  duckdb::idx_t EstimateCardinality(duckdb::ClientContext&) final { return 1; }
  bool SupportSerialization() const final { return false; }

  duckdb::PhysicalOperator& CreatePlan(
    duckdb::ClientContext& context,
    duckdb::PhysicalPlanGenerator& planner) final {
    auto& sink = irs::utils::downCast<JobSink>(planner.Make<JobSink>(_job));
    if (children.empty()) {
      return sink;
    }
    auto& rows = catalog::Project(
      planner, planner.CreatePlan(*children.front()), std::move(expressions));
    const auto layout = _job->Layout(context);
    auto& files = irs::utils::downCast<JobFiles>(planner
                    .Make<JobFiles>(_job, std::move(layout->function),
                                    rows.estimated_cardinality));
    catalog::PlanFiles(context, planner, sink, files, *layout, rows);
    return sink;
  }

 private:
  void ResolveTypes() final { types = TypesOf(*_job); }

  const duckdb::TableIndex _index;
  const Job _job;
};

}  // namespace

std::unique_ptr<duckdb::LogicalOperator> PlanIcebergFiles(
  duckdb::TableIndex index, std::shared_ptr<const IcebergFilesJob> job) {
  return std::make_unique<LogicalJob>(index, std::move(job));
}

std::unique_ptr<duckdb::LogicalOperator> PlanIcebergFiles(
  duckdb::ClientContext& context, duckdb::TableIndex index,
  std::shared_ptr<const IcebergFilesJob> job, duckdb::BoundStatement rows,
  const duckdb::IcebergTableSchema& schema) {
  auto plan = PlanIcebergFiles(index, std::move(job));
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
