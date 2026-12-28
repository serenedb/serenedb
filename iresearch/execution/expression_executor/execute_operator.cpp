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

#include "iresearch/common/exception.hpp"
#include "iresearch/common/string_map_set.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/constant_in_list.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/error_mapping.hpp"

namespace duckdb {
namespace {

constexpr idx_t IN_SET_THRESHOLD = 16;

bool InSetSupportsType(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::UUID:
    case LogicalTypeId::ENUM:
      return true;
    default:
      return false;
  }
}

struct InState : public ExpressionState {
  static inline const OrderModifiers KEY_ORDER;

  InState(const BoundOperatorExpression& expr, ExpressionExecutorState& root)
    : ExpressionState(expr, root),
      constants(ConstantInList::TryCreate(expr)),
      undecided(expr) {
    auto& children = expr.GetChildren();
    if (constants) {
      AddChild(*children[0]);
      return;
    }
    for (auto& child : children) {
      AddChild(*child);
    }
    for (idx_t i = 0; i < 3; i++) {
      types.push_back(LogicalType::BOOLEAN);
      initialize.push_back(true);
    }
  }

  void Initialize(const BoundOperatorExpression& expr) {
    initialized = true;
    auto& children = expr.GetChildren();
    auto& type = children[0]->GetReturnType();
    if (children.size() - 1 < IN_SET_THRESHOLD || !InSetSupportsType(type) ||
        !HasContext()) {
      return;
    }
    for (idx_t i = 1; i < children.size(); i++) {
      if (!children[i]->IsFoldable() || children[i]->GetReturnType() != type) {
        return;
      }
    }
    Vector values(type, children.size() - 1);
    for (idx_t i = 1; i < children.size(); i++) {
      auto value =
        ExpressionExecutor::EvaluateScalar(GetContext(), *children[i]);
      list_has_null = list_has_null || value.IsNull();
      values.Append(value, VectorAppendMode::ALLOW_RESIZE);
    }
    keys = std::make_unique<Vector>(LogicalType::BLOB, values.size());
    CreateSortKeyHelpers::CreateSortKey(values, KEY_ORDER, *keys);
    auto list_keys = keys->Values<string_t>();
    auto validity = values.Validity();
    for (idx_t i = 0; i < values.size(); i++) {
      if (validity.IsValid(i)) {
        set.insert(list_keys[i].GetValue());
      }
    }
    use_set = true;
  }

  const std::unique_ptr<ConstantInList> constants;
  UndecidedRows undecided;
  bool initialized = false;
  bool use_set = false;
  bool list_has_null = false;
  std::unique_ptr<Vector> keys;
  irs::containers::FlatHashSet<string_t, StringHash> set;
};

}  // namespace

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundOperatorExpression& expr, ExpressionExecutorState& root) {
  std::unique_ptr<ExpressionState> result;
  switch (expr.GetExpressionType()) {
    case ExpressionType::OPERATOR_COALESCE:
      return InitializeCoalesce(expr, root);
    case ExpressionType::COMPARE_IN:
    case ExpressionType::COMPARE_NOT_IN:
      result = std::make_unique<InState>(expr, root);
      break;
    default:
      result = std::make_unique<ExpressionState>(expr, root);
      for (auto& child : expr.GetChildren()) {
        result->AddChild(*child);
      }
      break;
  }
  result->Finalize();
  return result;
}

void ExpressionExecutor::Execute(const BoundOperatorExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  // special handling for special snowflake 'IN'
  // IN has n children
  auto expression_type = expr.GetExpressionType();
  if (expression_type == ExpressionType::COMPARE_IN ||
      expression_type == ExpressionType::COMPARE_NOT_IN) {
    auto& children = expr.GetChildren();
    if (children.size() < 2) {
      throw InvalidInputException("IN needs at least two children");
    }
    auto& in_state = downCast<InState>(*state);
    auto& chunk = state->intermediate_chunk;
    chunk.Reset();
    auto& left = chunk.data[0];
    // eval left side
    Execute(*children[0], state->child_states[0].get(), sel, count, left);
    if (in_state.constants) {
      in_state.constants->Execute(left, count, result);
      return;
    }

    if (!in_state.initialized) {
      in_state.Initialize(expr);
    }
    if (in_state.use_set &&
        left.GetVectorType() != VectorType::CONSTANT_VECTOR) {
      Vector left_keys(LogicalType::BLOB, count);
      CreateSortKeyHelpers::CreateSortKey(left, InState::KEY_ORDER, left_keys);
      auto keys = left_keys.Values<string_t>();
      auto validity = left.Validity();
      const bool in = expression_type == ExpressionType::COMPARE_IN;
      auto writer = FlatVector::Writer<bool>(result, count);
      for (idx_t i = 0; i < count; i++) {
        if (!validity.IsValid(i)) {
          writer.WriteNull();
        } else if (in_state.set.contains(keys[i].GetValue())) {
          writer.WriteValue(in);
        } else if (in_state.list_has_null) {
          writer.WriteNull();
        } else {
          writer.WriteValue(!in);
        }
      }
      return;
    }

    const auto comp_index = children.size();
    auto& comp_res = chunk.data[comp_index];
    Vector intermediate(LogicalType::BOOLEAN, 0);

    // for every child, OR the result of the comparison with the left
    // to get the overall result.
    for (idx_t child = 1; child < children.size(); child++) {
      auto& vector_to_check = chunk.data[child];

      if (child == 1) {
        Execute(*children[child], state->child_states[child].get(), sel, count,
                vector_to_check);
      } else if (!ExecuteUndecided(*state, child, in_state.undecided,
                                   intermediate, sel, count)) {
        break;
      }
      const auto accumulator_index = comp_index + 1 + child % 2;
      chunk.ResetColumn(accumulator_index);
      auto& accumulator = chunk.data[accumulator_index];
      if (child == 1) {
        // first child: move to result
        VectorOperations::Equals(left, vector_to_check, accumulator);
      } else {
        // otherwise OR together
        chunk.ResetColumn(comp_index);
        VectorOperations::Equals(left, vector_to_check, comp_res);
        VectorOperations::Or(intermediate, comp_res, accumulator);
      }
      intermediate.Reference(accumulator);
    }
    if (expression_type == ExpressionType::COMPARE_NOT_IN) {
      // NOT IN: invert result
      VectorOperations::Not(intermediate, result);
    } else {
      // directly use the result
      result.Reference(intermediate);
    }
  } else if (expression_type == ExpressionType::OPERATOR_COALESCE) {
    ExecuteCoalesce(*state, sel, count, result);
  } else if (expression_type == ExpressionType::OPERATOR_TRY) {
    auto& child_state = *state->child_states[0];
    Vector try_result(result.GetType());
    try {
      Execute(*expr.GetChildren()[0], &child_state, sel, count, try_result);
      result.Reference(try_result);
      return;
    } catch (const std::exception& ex) {
      if (!irs::pg::IsCausedByValue(ex)) {
        throw;
      }
    }

    // On error, evaluate per row
    SelectionVector selvec(1);
    DataChunk intermediate;
    intermediate.Initialize(GetAllocator(), {result.GetType()});
    for (idx_t i = 0; i < count; i++) {
      intermediate.Reset();
      intermediate.SetChildCardinality(1);

      selvec.set_index(0, sel ? sel->get_index(i) : i);
      Value val(result.GetType());
      try {
        Execute(*expr.GetChildren()[0], &child_state, &selvec, 1,
                intermediate.data[0]);
        val = intermediate.GetValue(0, 0);
      } catch (const std::exception& ex) {
        if (!irs::pg::IsCausedByValue(ex)) {
          throw;
        }
      }
      result.SetValue(i, val);
    }
    if (count == 1) {
      result.SetVectorType(VectorType::CONSTANT_VECTOR);
    }
  } else if (expr.GetChildren().size() == 1) {
    state->intermediate_chunk.Reset();
    auto& child = state->intermediate_chunk.data[0];

    Execute(*expr.GetChildren()[0], state->child_states[0].get(), sel, count,
            child);
    switch (expr.GetExpressionType()) {
      case ExpressionType::OPERATOR_NOT: {
        VectorOperations::Not(child, result);
        break;
      }
      case ExpressionType::OPERATOR_IS_NULL: {
        VectorOperations::IsNull(child, result);
        break;
      }
      case ExpressionType::OPERATOR_IS_NOT_NULL: {
        VectorOperations::IsNotNull(child, result);
        break;
      }
      default:
        throw NotImplementedException(
          "Unsupported operator type with 1 child!");
    }
  } else {
    throw NotImplementedException("operator");
  }
}

}  // namespace duckdb
