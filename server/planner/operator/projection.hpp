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

#include <absl/container/inlined_vector.h>

#include <span>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/subquery_value.hpp"
#include "server/planner/operator/operator.hpp"

namespace duckdb {

struct BoundOrderByNode;

//! LogicalProjection represents the projection list in a SELECT clause
class LogicalProjection : public LogicalOperator {
 public:
  LogicalPlanSQLExportResult ToSQL(
    LogicalPlanSQLExportContext& context,
    const LogicalPlanVerificationPath& path) override;

  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_PROJECTION;

 public:
  LogicalProjection(TableIndex table_index,
                    std::vector<std::unique_ptr<Expression>> select_list)
    : LogicalOperator(LogicalOperatorType::LOGICAL_PROJECTION,
                      std::move(select_list)),
      table_index(table_index) {}
  LogicalProjection(TableIndex table_index,
                    std::vector<std::unique_ptr<Expression>> select_list,
                    std::unique_ptr<LogicalOperator> child);

  TableIndex table_index;

 public:
  //! Projects every column of the child unchanged
  static std::unique_ptr<LogicalProjection> CreateIdentity(
    TableIndex table_index, std::unique_ptr<LogicalOperator> child);
  static std::unique_ptr<LogicalProjection> CreateResolvedIdentity(
    TableIndex table_index, std::unique_ptr<LogicalOperator> child);

  bool RebindToInput(Expression& expression) const;
  bool RebindToInput(ColumnBinding& column) const;
  bool RebindToInput(std::span<ColumnBinding> columns) const;

  std::vector<ColumnBinding> GetColumnBindings() override {
    return GenerateColumnBindings(table_index, expressions.size());
  }
  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;

  std::vector<TableIndex> GetTableIndex() const final { return {table_index}; }

  const Expression& GetExpression(ColumnBinding binding) const;
  const Expression& GetExpression(ProjectionIndex proj_index) const {
    return GetExpression(ColumnBinding(table_index, proj_index));
  }
  bool ReachesCastPushdown() const;
  bool TryLiftAboveSort(std::vector<BoundOrderByNode>& orders) const;

  static optional_ptr<LogicalProjection> Writable(
    optional_ptr<LogicalOperator> op);
  template<typename F>
  static bool TryInline(optional_ptr<LogicalOperator> op,
                        std::span<std::unique_ptr<Expression>> inputs,
                        F&& input_of);
  static bool TryInline(optional_ptr<LogicalOperator> op,
                        std::span<std::unique_ptr<Expression>> inputs,
                        TableIndex table);
  static bool TryInlineChild(LogicalOperator& op);
  static bool TryInlineChild(
    LogicalOperator& op,
    const irs::containers::FlatHashSet<TableIndex>& children);

 protected:
  void ResolveTypes() override;
  static bool IsComputed(const Expression& expression);
};

template<typename F>
bool LogicalProjection::TryInline(optional_ptr<LogicalOperator> op,
                                  std::span<std::unique_ptr<Expression>> inputs,
                                  F&& input_of) {
  auto projection = Writable(op);
  if (!projection) {
    return false;
  }
  absl::InlinedVector<idx_t, 16> uses(inputs.size(), 0);
  bool captures_errors = false;
  for (auto& expr : projection->expressions) {
    captures_errors =
      captures_errors || ExpressionIterator::CapturesErrors(*expr);
    ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
      *expr, [&](const BoundColumnRefExpression& ref) {
        const optional_idx input = input_of(ref);
        if (input.IsValid()) {
          D_ASSERT(input.GetIndex() < inputs.size());
          uses[input.GetIndex()]++;
        }
      });
  }
  for (idx_t i = 0; i < inputs.size(); i++) {
    if (inputs[i] && IsComputed(*inputs[i]) &&
        (uses[i] > 1 || inputs[i]->IsVolatile() ||
         (captures_errors && SubqueryValue::CanThrow(*inputs[i])))) {
      return false;
    }
  }
  for (auto& expr : projection->expressions) {
    ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
      expr,
      [&](BoundColumnRefExpression& ref, std::unique_ptr<Expression>& slot) {
        const optional_idx input = input_of(ref);
        if (!input.IsValid() || !inputs[input.GetIndex()]) {
          return;
        }
        auto& source = inputs[input.GetIndex()];
        auto replacement =
          --uses[input.GetIndex()] == 0 ? std::move(source) : source->Copy();
        if (!ref.GetAlias().empty() && !IsComputed(*replacement)) {
          replacement->SetAlias(ref.GetAlias());
        }
        slot = std::move(replacement);
      });
  }
  return true;
}

}  // namespace duckdb
