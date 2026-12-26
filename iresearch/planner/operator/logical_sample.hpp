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

#include "iresearch/parser/parsed_data/sample_options.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

//! LogicalSample represents a SAMPLE clause
class LogicalSample : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_SAMPLE;

 public:
  LogicalSample(std::unique_ptr<SampleOptions> sample_options_p,
                std::unique_ptr<LogicalOperator> child);

  //! The sample options
  std::unique_ptr<SampleOptions> sample_options;

 public:
  std::vector<ColumnBinding> GetColumnBindings() override;
  idx_t EstimateCardinality(ClientContext& context) override;

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

 protected:
  void ResolveTypes() override;
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[0].get();
  }

 private:
  LogicalSample();
};

}  // namespace duckdb
