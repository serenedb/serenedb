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

#include <optional>
#include <span>

#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/table_filter.hpp"

namespace duckdb {

class ExpressionExecutor;
struct DynamicFilterData;
struct TableFilterState;

class BoundFunctionExpression;
class ClientContext;
struct FunctionData;

class ExpressionFilter : public TableFilter {
 public:
  static constexpr const TableFilterType TYPE =
    TableFilterType::EXPRESSION_FILTER;

 public:
  explicit ExpressionFilter(std::unique_ptr<Expression> expr);
  ExpressionFilter(std::unique_ptr<Expression> expr,
                   std::vector<ProjectionIndex> column_indexes);

  //! The expression to evaluate
  std::unique_ptr<Expression> expr;
  //! For multi-column filters, maps BoundReferenceExpression indexes to scan
  //! projection indexes
  std::vector<ProjectionIndex> column_indexes;

 public:
  bool EvaluateWithConstant(ClientContext& context, const Value& val) const;
  bool EvaluateWithConstant(ExpressionExecutor& executor,
                            const Value& val) const;

  static const ExpressionFilter& GetExpressionFilter(const TableFilter& filter,
                                                     const char* context);
  static ExpressionFilter& GetExpressionFilter(TableFilter& filter,
                                               const char* context);
  //! The shared runtime bound of an optional-wrapped dynamic filter expression,
  //! null when the expression is not one.
  static std::shared_ptr<DynamicFilterData> GetOptionalDynamicFilterData(
    const Expression& expr);
  //! Build a COMPARE_IN expression over a single-column filter subject.
  static std::unique_ptr<Expression> CreateInExpression(
    std::unique_ptr<Expression> column, std::vector<Value> values);
  //! Build an IS NULL/IS NOT NULL expression over a single-column filter
  //! subject.
  static std::unique_ptr<Expression> CreateNullCheckExpression(
    std::unique_ptr<Expression> column, ExpressionType expression_type);
  //! Build a single-column filter comparing against a constant.
  static std::unique_ptr<ExpressionFilter> CreateComparisonFilter(
    ExpressionType comparison_type, Value constant);
  struct ColumnFunction {
    enum class Kind : uint8_t {
      BYTE_LENGTH,
      CHAR_LENGTH,
      SUBSTRING,
    };
    Kind kind;
    optional_ptr<const Expression> input;
    int64_t first = 1;
    int64_t count = 0;

    bool Computes(const ColumnFunction& other) const {
      return kind == other.kind && first == other.first && count == other.count;
    }
  };
  static std::optional<ColumnFunction> GetColumnFunction(
    const Expression& expr);
  struct LengthComparison {
    ColumnFunction function;
    ExpressionType comparison;
    int64_t constant;

    bool IsEmptiness() const {
      return constant == 0 &&
             (comparison == ExpressionType::COMPARE_EQUAL ||
              comparison == ExpressionType::COMPARE_GREATERTHAN);
    }
  };
  static std::optional<LengthComparison> GetLengthComparison(
    const Expression& expr);
  static bool IsSimpleFilterColumnRef(const Expression& expr);
  //! Flips comparison_type for a constant on the left
  static optional_ptr<const BoundConstantExpression>
  TryGetColumnConstantComparison(const BoundFunctionExpression& comparison,
                                 ExpressionType& comparison_type);

  //! Enhanced CheckStatistics that recognizes standard expression patterns
  static FilterPropagateResult CheckExpressionStatistics(
    const Expression& expr, const BaseStatistics& stats);
  static FilterPropagateResult CheckExpressionStatistics(
    optional_ptr<ClientContext> context_p, const Expression& expr,
    const BaseStatistics& stats);
  static FilterPropagateResult CheckExpressionStatistics(
    optional_ptr<ClientContext> context_p, const Expression& expr,
    std::span<const BaseStatistics> input_stats);
  //! Whether statistics can be propagated through this filter expression
  static bool CanPropagateExpressionStatistics(const Expression& expr);
  //! Derive statistics for an expression over one or more input columns
  static std::unique_ptr<BaseStatistics> TryGetExpressionStatistics(
    ClientContext& context, const Expression& expr,
    std::span<const BaseStatistics> input_stats);
  //! Check if an expression tree contains an internal function with the given
  //! name
  static bool ContainsInternalFunction(const Expression& expr,
                                       const std::string& func_name);
  //! Check if an expression tree is entirely optional filter semantics
  static bool IsOptionalExpression(const Expression& expr);
  //! Check if the root of an expression tree is an optional filter wrapper
  static bool IsRootOptionalExpression(const Expression& expr);
  //! Child of a root optional filter wrapper
  static optional_ptr<const Expression> GetOptionalFilterChild(
    const Expression& expr);
  //! Check if a table filter tree is entirely optional filter semantics
  static bool IsOptionalFilter(const TableFilter& filter);
  //! Check if the root of a table filter tree is an optional filter wrapper
  static bool IsRootOptionalFilter(const TableFilter& filter);
  //! Check if the root of a table filter tree is a non-selectivity optional
  //! filter wrapper
  static bool IsRootNonSelectivityOptionalFilter(const TableFilter& filter);
  //! Dynamic filter data under optional wrappers or ANDs
  static std::shared_ptr<DynamicFilterData> GetOptionalDynamicFilterData(
    const TableFilter& filter);

  //! Plan-time statistics checks: walk the expression (used once per filter by
  //! the optimizer)
  FilterPropagateResult CheckStatistics(const BaseStatistics& stats) const;
  FilterPropagateResult CheckStatistics(ClientContext& context,
                                        const BaseStatistics& stats) const;
  //! Scan-time statistics check through the state's compiled ZonemapChecker
  //! (see ExpressionFilterState); this is the hot path for
  //! per-row-group/segment/group probes
  FilterPropagateResult CheckStatistics(const BaseStatistics& stats,
                                        TableFilterState& state) const;
  bool HoldsForAllButNull(const BaseStatistics& stats,
                          TableFilterState& state) const;

  std::string ToString(const std::string& column_name) const;
  bool Equals(const ExpressionFilter& other) const;
  std::unique_ptr<ExpressionFilter> Copy() const;
  std::unique_ptr<Expression> ToExpression(
    const Expression& column) const override;
  void Serialize(Serializer& serializer) const override;
  static void ReplaceExpressionRecursive(
    std::unique_ptr<Expression>& expr, const Expression& column,
    ExpressionType replace_type = ExpressionType::BOUND_REF);
  //! Produce human-readable ToString for internal tablefilter functions
  static std::string InternalFunctionToString(
    const std::string& func_name, optional_ptr<FunctionData> bind_data,
    const std::string& column_name);

 private:
  //! Recursively convert expression to friendly string, handling internal
  //! functions
  static std::string ExpressionToFriendlyString(const Expression& expression,
                                                const std::string& column_name);
};

}  // namespace duckdb
