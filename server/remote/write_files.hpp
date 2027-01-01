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

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/copy/copy_to_file.hpp"
#include "server/execution/operator.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/function/copy_function.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/result_modifier.hpp"
#include "server/remote/source.hpp"

namespace sdb::catalog {

struct FileLayout {
  std::string directory;
  std::string extension;
  duckdb::CopyFunction function;
  std::unique_ptr<duckdb::FunctionData> bind_data;
  std::vector<duckdb::Identifier> names;
  std::vector<duckdb::LogicalType> types;
  std::vector<std::unique_ptr<duckdb::Expression>> projection;
  std::vector<duckdb::idx_t> partition_columns;
  std::vector<duckdb::BoundOrderByNode> order;
  duckdb::optional_idx file_bytes;
  duckdb::optional_idx group_rows;
  duckdb::optional_idx group_bytes;
  bool writes_partition_columns = true;
  bool partition_directories = true;
};

class CopyToFiles : public duckdb::PhysicalCopyToFile {
 public:
  CopyToFiles(duckdb::PhysicalPlan& plan, duckdb::CopyFunction function,
              duckdb::idx_t rows);

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const override;

  void Set(FileLayout& layout);
};

class WriteSink : public duckdb::PhysicalOperator {
 public:
  WriteSink(duckdb::PhysicalPlan& plan, std::vector<duckdb::LogicalType> types)
    : PhysicalOperator{plan, duckdb::PhysicalOperatorType::REMOTE_WRITE,
                       std::move(types), 1} {}

  bool IsSink() const final { return !children.empty(); }
  bool ParallelSink() const final { return parallel; }
  bool IsSource() const final { return true; }

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final;
  std::unique_ptr<duckdb::LocalSinkState> GetLocalSinkState(
    duckdb::ExecutionContext& context) const final;
  duckdb::SinkResultType Sink(duckdb::ExecutionContext& context,
                              duckdb::DataChunk& chunk,
                              duckdb::OperatorSinkInput& input) const final;
  duckdb::SinkCombineResultType Combine(
    duckdb::ExecutionContext& context,
    duckdb::OperatorSinkCombineInput& input) const final;
  duckdb::SinkFinalizeType Finalize(
    duckdb::Pipeline& pipeline, duckdb::Event& event,
    duckdb::ClientContext& context,
    duckdb::OperatorSinkFinalizeInput& input) const final;
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
    duckdb::OperatorSourceInput& input) const final;

  std::vector<duckdb::idx_t> columns;
  bool takes_files = false;
  bool parallel = false;

 private:
  virtual RemoteSink& Open(duckdb::ClientContext& context,
                           std::unique_ptr<RemoteSink>& own) const = 0;
  virtual void Answer(duckdb::DataChunk& chunk, uint64_t done) const {
    chunk.data[0].Append(duckdb::Value::BIGINT(static_cast<int64_t>(done)));
  }
};

void Pick(duckdb::DataChunk& from, const std::vector<duckdb::idx_t>& columns,
          duckdb::DataChunk& to);
duckdb::PhysicalOperator& Project(
  duckdb::PhysicalPlanGenerator& planner, duckdb::PhysicalOperator& child,
  std::vector<std::unique_ptr<duckdb::Expression>> expressions);
void PlanFiles(duckdb::ClientContext& context,
               duckdb::PhysicalPlanGenerator& planner, WriteSink& sink,
               CopyToFiles& copy, FileLayout& layout,
               duckdb::PhysicalOperator& child);

}  // namespace sdb::catalog
