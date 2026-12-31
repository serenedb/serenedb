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

#include <algorithm>
#include <functional>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/execution/explain/value.hpp"
#include "server/parser/tree_delete.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/type.hpp"
#include "server/planner/operator/visitor.hpp"
#include "server/session/profiler/print_format.hpp"

namespace duckdb {

class LogicalPlanVerifier;
struct LogicalPlanSQLExportRelation;
struct LogicalPlanVerificationPath;
template<typename T>
class LogicalPlanVerificationResult;
class LogicalPlanSQLExportContext;
using LogicalPlanSQLExportResult =
  LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>;

//! LogicalOperator is the base class of the logical operators present in the
//! logical query tree
class LogicalOperator {
  friend class LogicalPlanVerifier;

 public:
  explicit LogicalOperator(LogicalOperatorType type)
    : type(type), has_estimated_cardinality(false), estimated_cardinality(0) {}
  LogicalOperator(LogicalOperatorType type,
                  std::vector<std::unique_ptr<Expression>> expressions)
    : type(type),
      has_estimated_cardinality(false),
      expressions(std::move(expressions)),
      estimated_cardinality(0) {}
  virtual ~LogicalOperator() = default;

  //! The type of the logical operator
  LogicalOperatorType type;
  bool has_estimated_cardinality;
  //! The set of children of the operator
  std::vector<std::unique_ptr<LogicalOperator>> children;
  //! The set of expressions contained within the operator, if any
  std::vector<std::unique_ptr<Expression>> expressions;
  //! The types returned by this logical operator. Set by calling
  //! LogicalOperator::ResolveTypes.
  std::vector<LogicalType> types;
  //! Estimated Cardinality
  idx_t estimated_cardinality;

 public:
  virtual LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path);
  virtual std::vector<ColumnBinding> GetColumnBindings();
  virtual TableIndex GetRootIndex();
  static std::string ColumnBindingsToString(
    const std::vector<ColumnBinding>& bindings);
  static std::vector<ColumnBinding> GenerateColumnBindings(TableIndex table_idx,
                                                           idx_t column_count);
  static std::vector<LogicalType> MapTypes(
    const std::vector<LogicalType>& types,
    const std::vector<ProjectionIndex>& projection_map);
  void AppendTypesOf(std::span<const std::unique_ptr<Expression>> values);
  static std::vector<ColumnBinding> MapBindings(
    const std::vector<ColumnBinding>& types,
    const std::vector<ProjectionIndex>& projection_map);
  //! Adds columns of the child to a projection map. An empty map keeps all
  //! columns already, so it isn't passed here.
  static void KeepBindings(std::vector<ProjectionIndex>& projection_map,
                           LogicalOperator& child,
                           std::span<const ColumnBinding> bindings);

  //! Resolve the types of the logical operator and its children
  void ResolveOperatorTypes();
  void ResolveOwnTypes();

  //! Returns true if this operator or any of its descendants has side effects
  //! Used to prevent inlining or elimination of side-effecting CTEs.
  bool HasSideEffects() const;
  bool HasOwnSideEffects() const;
  bool HasOwnVolatileExpressions() const;
  bool IsDML() const;
  //! Returns true if this operator or any of its descendants contains a
  //! volatile expression
  bool HasVolatileExpressions() const;
  bool ReturnsOneRow(const std::vector<TableIndex>& one_row_ctes = {}) const;

  virtual std::string GetName() const {
    return std::string(LogicalOperatorToString(type));
  }
  virtual InsertionOrderPreservingMap<std::string> ParamsToString() const;
  //! Structured operator info: defaults to wrapping ParamsToString (see
  //! PhysicalOperator::ParamsToValue)
  virtual InsertionOrderPreservingMap<ExplainValue> ParamsToValue() const;
  virtual std::string ToString(
    optional_ptr<ClientContext> context = nullptr,
    const ProfilerPrintFormat& format = ProfilerPrintFormat::Default()) const;
  //! Debug method: verify that the integrity of expressions & child nodes are
  //! maintained
  virtual void Verify(ClientContext& context);

  void AddChild(std::unique_ptr<LogicalOperator> child);
  virtual idx_t EstimateCardinality(ClientContext& context);
  void SetEstimatedCardinality(idx_t _estimated_cardinality);
  void CopyEstimateFrom(const LogicalOperator& other);
  void PutOnTopOf(std::unique_ptr<LogicalOperator> child);
  void SetParamsEstimatedCardinality(
    InsertionOrderPreservingMap<std::string>& result) const;
  void SetParamsEstimatedCardinality(
    InsertionOrderPreservingMap<ExplainValue>& result) const;

  virtual void Serialize(Serializer& serializer) const;

  virtual std::unique_ptr<LogicalOperator> Copy() const { return nullptr; }

  virtual bool RequireOptimizer() const { return true; }

  //! Allows LogicalOperators to opt out of serialization
  virtual bool SupportSerialization() const { return true; }

  virtual bool HasProjectionMap() const { return false; }

  //! Returns the set of table indexes of this operator
  virtual std::vector<TableIndex> GetTableIndex() const;

 protected:
  //! Resolve types for this specific operator
  virtual void ResolveTypes() = 0;
  virtual optional_ptr<LogicalOperator> GetBindingChild() { return nullptr; }
  virtual void DeriveColumnBindings(std::vector<ColumnBinding>& bindings) {}
  std::vector<ColumnBinding> GetDerivedColumnBindings();
  std::unique_ptr<LogicalOperator> WithChildren(
    std::unique_ptr<LogicalOperator> copy) const;

 public:
  template<typename T>
  bool AllowsDownCast() const {
    return T::TYPE == LogicalOperatorType::LOGICAL_INVALID || type == T::TYPE;
  }
};

}  // namespace duckdb
