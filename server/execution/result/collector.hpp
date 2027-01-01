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

#include "server/execution/operator.hpp"
#include "server/parser/statement_type.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {

class PreparedStatementData;

//! PhysicalResultCollector is an abstract class that is used to generate the
//! final result of a query
class PhysicalResultCollector : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::RESULT_COLLECTOR;

 public:
  PhysicalResultCollector(PhysicalPlan& physical_plan,
                          PreparedStatementData& data);

  StatementType statement_type;
  StatementProperties properties;
  PhysicalPlan& plan;
  std::vector<Identifier> names;

 public:
  static std::unique_ptr<PhysicalOperator> GetResultCollector(
    ClientContext& context, PreparedStatementData& data);

 public:
  //! The final method used to fetch the query result from this operator
  virtual std::unique_ptr<QueryResult> GetResult(
    GlobalSinkState& state) const = 0;

  bool IsSink() const override { return true; }

 public:
  std::vector<std::reference_wrapper<const PhysicalOperator>> GetChildren()
    const override;
  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override;
  void ClearStates() override;

  bool IsSource() const override { return true; }

 public:
  //! Whether this collector produces a result that must stay open after the
  //! fetch. Custom collectors override this to keep the query alive for their
  //! stream
  virtual bool IsStreaming() const { return false; }
  //! Whether this collector builds its own result object, rather than serving
  //! it through a result buffer
  virtual bool BuildsOwnResult() const { return true; }
};

}  // namespace duckdb
