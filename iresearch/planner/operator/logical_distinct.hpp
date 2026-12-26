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

#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/group_limit.hpp"
#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

//! LogicalDistinct filters duplicate entries from its child operator
class LogicalDistinct : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_DISTINCT;

 public:
  explicit LogicalDistinct(std::vector<std::unique_ptr<Expression>> targets,
                           DistinctType distinct_type);

  //! Whether or not this is a DISTINCT or DISTINCT ON
  DistinctType distinct_type;
  //! The set of distinct targets
  std::vector<std::unique_ptr<Expression>> distinct_targets;
  //! The order by modifier (optional, only for distinct on)
  std::unique_ptr<BoundOrderModifier> order_by;
  GroupLimit group_limit;

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

 protected:
  void ResolveTypes() override;
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[0].get();
  }
};

}  // namespace duckdb
