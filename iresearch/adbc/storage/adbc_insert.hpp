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

#include <memory>
#include <string>
#include <vector>

#include "iresearch/adbc/adbc_driver.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

// The rows a driver's bulk ingestion writes into one table.
struct AdbcIngestTarget {
  std::shared_ptr<AdbcPool> pool;
  std::string schema;
  std::string table;
  std::vector<std::string> names;
  std::vector<LogicalType> types;
  // The schema to record the table in once a CREATE TABLE AS made it.
  SchemaCatalogEntry* created_in = nullptr;
};

// Sends the rows of batch, which may be none, to the target. create makes
// the table from the batch's columns first.
void AdbcIngest(ClientContext& context, AdbcSession& session,
                const AdbcIngestTarget& target, bool create, ArrowArray batch);

class AdbcInsert final : public PhysicalOperator {
 public:
  AdbcInsert(PhysicalPlan& physical_plan, LogicalOperator& op,
             AdbcIngestTarget target, bool create);

  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const final;
  bool IsSource() const final { return true; }
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const final;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const final;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const final;
  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return false; }
  std::string GetName() const final;
  InsertionOrderPreservingMap<std::string> ParamsToString() const final;

 private:
  AdbcIngestTarget _target;
  bool _create;
};

}  // namespace duckdb
