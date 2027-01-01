////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/execution/explain/output_type.hpp"
#include "server/parser/statement/explain.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class LogicalExplain : public LogicalOperator {
 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_EXPLAIN;

 public:
  LogicalExplain(std::unique_ptr<LogicalOperator> plan,
                 ExplainType explain_type, const ProfilerPrintFormat& format,
                 ExplainFormatShape output_shape);

  ExplainType explain_type;
  ExplainFormatShape output_shape = ExplainFormatShape::CLI;
  bool allow_unsupported_sql = false;
  ProfilerPrintFormat format;
  std::string physical_plan;
  std::string logical_plan_unopt;
  std::string logical_plan_opt;
  std::vector<Identifier> sql_output_names;

 public:
  std::unique_ptr<LogicalOperator> CreateSQLResult(ClientContext& context,
                                                   TableIndex table_index);

  idx_t EstimateCardinality(ClientContext& context) override { return 3; }
  bool SupportSerialization() const final { return false; }

 protected:
  void ResolveTypes() override;
  std::vector<ColumnBinding> GetColumnBindings() override;
};

}  // namespace duckdb
