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

#include <iresearch/catalog/catalog.hpp>
#include <iresearch/execution/physical_operator.hpp>
#include <iresearch/parser/parsed_data/alter_info.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/logical_operator.hpp>
#include <string>

#include "catalog/entry/search_table.h"

namespace sdb::connector {

duckdb::unique_ptr<duckdb::LogicalOperator> BindConstraintAlter(
  duckdb::Binder& binder, const catalog::SearchTableEntry& table,
  duckdb::unique_ptr<duckdb::AlterTableInfo> info);

class SereneDBSearchAlter final : public duckdb::PhysicalOperator {
 public:
  SereneDBSearchAlter(duckdb::PhysicalPlan& plan, duckdb::Catalog& catalog,
                      duckdb::unique_ptr<duckdb::AlterInfo> info,
                      duckdb::idx_t estimated_cardinality);

  std::string GetName() const final { return "ALTER"; }

  // Source interface
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext& context, duckdb::DataChunk& chunk,
    duckdb::OperatorSourceInput& input) const final;

  bool IsSource() const final { return true; }

  // Sink interface
  duckdb::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const final;
  duckdb::SinkResultType Sink(duckdb::ExecutionContext& context,
                              duckdb::DataChunk& chunk,
                              duckdb::OperatorSinkInput& input) const final;
  duckdb::SinkFinalizeType Finalize(
    duckdb::Pipeline& pipeline, duckdb::Event& event,
    duckdb::ClientContext& context,
    duckdb::OperatorSinkFinalizeInput& input) const final;

  bool IsSink() const final { return true; }
  bool ParallelSink() const final { return true; }

 private:
  duckdb::Catalog& _catalog;
  duckdb::unique_ptr<duckdb::AlterInfo> _info;
};

}  // namespace sdb::connector
