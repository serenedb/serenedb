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

#include "server/execution/plan/generator.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class ColumnBindingResolver;

struct LogicalExtensionOperator : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR;

 public:
  LogicalExtensionOperator()
    : LogicalOperator(LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR) {}
  explicit LogicalExtensionOperator(
    std::vector<std::unique_ptr<Expression>> expressions)
    : LogicalOperator(LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR,
                      std::move(expressions)) {}

  void Serialize(Serializer& serializer) const override;

  virtual PhysicalOperator& CreatePlan(ClientContext& context,
                                       PhysicalPlanGenerator& planner) = 0;

  //! Return a non-empty stable identity to opt into standard traversal and
  //! exact output binding/type verification
  optional_ptr<const std::string> GetTypeBindingVerificationIdentifier()
    const noexcept {
    return nullptr;
  }

  virtual void ResolveColumnBindings(ColumnBindingResolver& res,
                                     std::vector<ColumnBinding>& bindings);
  virtual std::string GetExtensionName() const { return GetName(); }
};

}  // namespace duckdb
