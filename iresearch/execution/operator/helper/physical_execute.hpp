////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/main/prepared_statement_data.hpp"

namespace duckdb {

class PhysicalExecute : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::EXECUTE;

 public:
  PhysicalExecute(PhysicalPlan& physical_plan, PhysicalOperator& plan,
                  std::shared_ptr<PreparedStatementData> prepared,
                  PreparedStatementEntry& statement, bool custom_plan);

  PhysicalOperator& plan;
  //! The prepared statement we are executing - kept alive here because it can
  //! own the plan we refer to
  std::shared_ptr<PreparedStatementData> prepared;
  PreparedStatementEntry& statement;
  bool custom_plan;

 public:
  void CountExecution() const;
  std::vector<std::reference_wrapper<const PhysicalOperator>> GetChildren()
    const override;

 public:
  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override;
  void ClearStates() override;
};

}  // namespace duckdb
