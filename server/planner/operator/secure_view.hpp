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

#include "iresearch/types/value.hpp"
#include "server/parser/qualified_name.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

class BoundAtClause;

//! LogicalSecureView wraps the expanded plan of a secure view. It does not
//! alter the result of its child - it only acts as an optimization barrier that
//! prevents the optimizer from pushing anything into the view.
class LogicalSecureView : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_SECURE_VIEW;

 public:
  LogicalSecureView(std::string view_name,
                    std::unique_ptr<LogicalOperator> child);
  LogicalSecureView(std::string view_name, QualifiedName source_name,
                    std::vector<LogicalType> source_types,
                    const BoundAtClause* at_clause,
                    std::unique_ptr<LogicalOperator> child);
  //! Whether the statistics of the columns the view emits may escape the
  //! boundary. Set by AnalyzeStatistics
  bool propagate_statistics = false;
  //! Qualified source identity and the original positional schema used by SQL
  //! export
  bool has_source = false;
  bool has_at_clause = false;
  //! The name of the view - used for printing the plan
  std::string view_name;
  //! The filters that the optimizer pushed into the view - these are the
  //! caller's own expressions, and they are reported as part of the boundary
  //! node because the operators inside the view are never shown
  std::vector<std::string> pushed_filters;
  QualifiedName source_name;
  std::vector<LogicalType> source_types;
  Identifier at_unit;
  Value at_value;
  //! Current child bindings and their expressions over the original positional
  //! schema
  std::vector<ColumnBinding> output_bindings;
  std::vector<std::unique_ptr<Expression>> output_expressions;
  //! Caller predicates expressed over the original positional view schema
  std::vector<std::unique_ptr<Expression>> source_filters;

 public:
  //! Determine for every secure view in the plan whether the statistics of the
  //! columns it emits may escape it. This must run before anything is pushed
  //! into the views - the filters that the optimizer pushes into a view are the
  //! caller's own, and must not be mistaken for the view restricting the rows
  //! it emits
  static void AnalyzeStatistics(LogicalOperator& plan);

  std::vector<ColumnBinding> GetColumnBindings() override {
    return GetDerivedColumnBindings();
  }
  idx_t EstimateCardinality(ClientContext& context) override;
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

 protected:
  void ResolveTypes() override { types = children[0]->types; }
  optional_ptr<LogicalOperator> GetBindingChild() override {
    return children[0].get();
  }

 private:
  LogicalSecureView()
    : LogicalOperator(LogicalOperatorType::LOGICAL_SECURE_VIEW) {}
};

}  // namespace duckdb
