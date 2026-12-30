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

#include "server/planner/operator/set_operation.hpp"

#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/optimizer/filter_pushdown.hpp"
#include "server/optimizer/optimizer.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/empty_result.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

using Filter = FilterPushdown::Filter;

static void ReplaceSetOpBindings(std::vector<ColumnBinding>& bindings,
                                 Filter& filter,
                                 std::unique_ptr<Expression>& root_expr,
                                 LogicalSetOperation& setop) {
  ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
    root_expr,
    [&](BoundColumnRefExpression& colref, std::unique_ptr<Expression>& expr) {
      D_ASSERT(colref.Binding().table_index == setop.table_index);
      D_ASSERT(colref.Depth() == 0);

      // rewrite the binding by looking into the bound_tables list of the
      // subquery
      colref.BindingMutable() = bindings[colref.Binding().column_index];
      filter.bindings.insert(colref.Binding().table_index);
    });
}

static bool ComparesArguments(const Expression& expr) {
  switch (expr.GetExpressionType()) {
    case ExpressionType::COMPARE_BETWEEN:
    case ExpressionType::COMPARE_IN:
    case ExpressionType::OPERATOR_IS_NULL:
    case ExpressionType::OPERATOR_IS_NOT_NULL:
      return true;
    default:
      return BoundComparisonExpression::IsComparison(expr);
  }
}

bool FilterPushdown::AgreesOnEqualValues(const Expression& expr) {
  const bool compares = ComparesArguments(expr);
  return ExpressionIterator::AllChild(expr, [&](const Expression& child) {
    if (child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
      return compares ||
             !TypeVisitor::EqualValuesCanDiffer(child.GetReturnType());
    }
    return AgreesOnEqualValues(child);
  });
}

std::unique_ptr<LogicalOperator> FilterPushdown::PushdownSetOperation(
  std::unique_ptr<LogicalOperator> op) {
  D_ASSERT(op->type == LogicalOperatorType::LOGICAL_UNION ||
           op->type == LogicalOperatorType::LOGICAL_EXCEPT ||
           op->type == LogicalOperatorType::LOGICAL_INTERSECT);
  const bool compares_sides = op->type != LogicalOperatorType::LOGICAL_UNION;
  if (compares_sides) {
    auto throwing_filters = ExtractFilters([](const Filter& f) {
      return BoundCastExpression::CanThrowBesidesAnnotations(*f.filter);
    });
    if (!throwing_filters.empty()) {
      return AddLogicalFilter(PushdownSetOperation(std::move(op)),
                              std::move(throwing_filters));
    }
  }
  auto& setop = downCast<LogicalSetOperation>(*op);

  for (auto& child : op->children) {
    const bool only_compared = compares_sides && &child != op->children.data();
    auto child_bindings = child->GetColumnBindings();

    FilterPushdown child_pushdown(optimizer, options);
    for (auto& original_filter : filters) {
      if (only_compared && !AgreesOnEqualValues(*original_filter->filter)) {
        continue;
      }
      // first create a copy of the filter
      auto filter = std::make_unique<Filter>();
      filter->filter = original_filter->filter->Copy();

      //  rewrite references to the result of the union into references to the
      //  child index
      ReplaceSetOpBindings(child_bindings, *filter, filter->filter, setop);

      // extract bindings again
      filter->ExtractBindings();

      // move the filters into the child pushdown nodes
      child_pushdown.filters.push_back(std::move(filter));
    }

    // pushdown into the child
    child = child_pushdown.Rewrite(std::move(child));
  }
  bool all_empty = true;
  for (auto& child : op->children) {
    if (child->type != LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
      all_empty = false;
    }
  }
  if (all_empty) {
    // all sides are empty: the result must be empty
    return std::make_unique<LogicalEmptyResult>(std::move(op));
  }
  if (op->type == LogicalOperatorType::LOGICAL_UNION) {
    // for UNION (ALL) - delete all empty children and return
    for (idx_t i = 0; i < op->children.size(); i++) {
      if (op->children[i]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
        op->children.erase(op->children.begin() + static_cast<int64_t>(i));
        i--;
      }
    }
    return op;
  }
  bool left_empty =
    op->children[0]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT;
  bool right_empty =
    op->children[1]->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT;
  if (left_empty && setop.setop_all) {
    // left child is empty result
    switch (op->type) {
      case LogicalOperatorType::LOGICAL_EXCEPT:
        // except: if left child is empty, return empty result
      case LogicalOperatorType::LOGICAL_INTERSECT:
        // intersect: if any child is empty, return empty result itself
        return std::make_unique<LogicalEmptyResult>(std::move(op));
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unsupported set operation"));
    }
  } else if (right_empty && setop.setop_all) {
    // right child is empty result
    switch (op->type) {
      case LogicalOperatorType::LOGICAL_EXCEPT:
        if (op->children[0]->type == LogicalOperatorType::LOGICAL_PROJECTION) {
          // union or except with empty right child: return left child
          auto& projection = downCast<LogicalProjection>(*op->children[0]);
          projection.table_index = setop.table_index;
          return std::move(op->children[0]);
        }
        break;
      case LogicalOperatorType::LOGICAL_INTERSECT:
        // intersect: if any child is empty, return empty result itself
        return std::make_unique<LogicalEmptyResult>(std::move(op));
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unsupported set operation"));
    }
  }
  return op;
}

}  // namespace duckdb
