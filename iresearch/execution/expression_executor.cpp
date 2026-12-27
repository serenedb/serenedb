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

#include "iresearch/execution/expression_executor.hpp"

#include <absl/cleanup/cleanup.h>

#include "iresearch/common/stack_depth.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/execution_context.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/function/scalar/struct_utils.hpp"
#include "iresearch/function/variant/variant_shredding.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

ExpressionExecutor::ExpressionExecutor(ClientContext& context)
  : context(&context) {
  debug_vector_verification = ArmedDebugVectorVerification();
}

ExpressionExecutor::ExpressionExecutor(ClientContext& context,
                                       const Expression* expression)
  : ExpressionExecutor(context) {
  D_ASSERT(expression);
  AddExpression(*expression);
}

ExpressionExecutor::ExpressionExecutor(ClientContext& context,
                                       const Expression& expression)
  : ExpressionExecutor(context) {
  AddExpression(expression);
}

ExpressionExecutor::ExpressionExecutor(
  ClientContext& context, const std::vector<std::unique_ptr<Expression>>& exprs)
  : ExpressionExecutor(context) {
  D_ASSERT(exprs.size() > 0);
  for (auto& expr : exprs) {
    AddExpression(*expr);
  }
}

ExpressionExecutor::ExpressionExecutor(ExpressionState& parent_p)
  : parent(parent_p.root.executor),
    debug_vector_verification(parent->debug_vector_verification) {}

ExpressionExecutor::ExpressionExecutor(ExpressionState& parent_p,
                                       const Expression& expression)
  : ExpressionExecutor(parent_p) {
  AddExpression(expression);
}

ExpressionExecutor::ExpressionExecutor(
  const std::vector<std::unique_ptr<Expression>>& exprs)
  : context(nullptr) {
  D_ASSERT(exprs.size() > 0);
  for (auto& expr : exprs) {
    AddExpression(*expr);
  }
}

bool ExpressionExecutor::HasContext() { return GetContextPtr(); }

ClientContext& ExpressionExecutor::GetContext() {
  auto result = GetContextPtr();
  if (!result) {
    throw InternalException(
      "Calling ExpressionExecutor::GetContext on an expression executor "
      "without a context");
  }
  return *result;
}

optional_ptr<ClientContext> ExpressionExecutor::GetContextPtr() {
  return context || !parent ? context : parent->GetContextPtr();
}

Allocator& ExpressionExecutor::GetAllocator() {
  auto client = GetContextPtr();
  return client ? Allocator::Get(*client) : Allocator::DefaultAllocator();
}

void ExpressionExecutor::AddExpression(const Expression& expr) {
  expressions.push_back(&expr);
  states.push_back(std::make_unique<ExpressionExecutorState>());
  if (HasContext()) {
    RootState(states.size() - 1);
  }
}

ExpressionState* ExpressionExecutor::RootState(idx_t expr_idx) {
  auto& state = *states[expr_idx];
  if (!state.root_state) {
    Initialize(*expressions[expr_idx], state);
    state.Verify();
  }
  state.run++;
  return state.root_state.get();
}

void ExpressionExecutor::ClearExpressions() {
  states.clear();
  expressions.clear();
}

void ExpressionExecutor::Initialize(const Expression& expression,
                                    ExpressionExecutorState& state) {
  state.executor = this;
  state.root_state = InitializeState(expression, state);
}

void ExpressionExecutor::Execute(DataChunk* input, DataChunk& result) {
  SetChunk(input);
  D_ASSERT(expressions.size() == result.ColumnCount());
  D_ASSERT(!expressions.empty());

  for (idx_t i = 0; i < expressions.size(); i++) {
    ExecuteExpression(i, result.data[i]);
  }
  result.SetChildCardinality(input ? input->size() : 1);
  result.Verify();
}

void ExpressionExecutor::ExecuteExpression(DataChunk& input, Vector& result) {
  SetChunk(&input);
  ExecuteExpression(result);
}

void ExpressionExecutor::ExecuteExpression(DataChunk& input, Vector& result,
                                           const SelectionVector& sel,
                                           idx_t count) {
  SetChunk(&input);
  ExecuteExpression(0, result, &sel, count);
}

RowMask ExpressionExecutor::MatchExpression(DataChunk& input) {
  return MatchExpression(input, nullptr, input.size());
}

RowMask ExpressionExecutor::MatchExpression(
  DataChunk& input, optional_ptr<const SelectionVector> sel, idx_t count) {
  D_ASSERT(expressions.size() == 1);
  D_ASSERT(count <= input.size());
  SetChunk(&input);
  return Match(*expressions[0], *RootState(0), sel.get(), count);
}

idx_t ExpressionExecutor::SelectExpression(DataChunk& input,
                                           SelectionVector& sel) {
  return SelectExpression(input, sel, nullptr, input.size());
}

idx_t ExpressionExecutor::SelectExpression(
  DataChunk& input, SelectionVector& result_sel,
  optional_ptr<SelectionVector> current_sel, idx_t current_count) {
  return SelectExpression(input, result_sel, nullptr, current_sel,
                          current_count);
}

idx_t ExpressionExecutor::SelectExpression(
  DataChunk& input, optional_ptr<SelectionVector> true_sel,
  optional_ptr<SelectionVector> false_sel,
  optional_ptr<SelectionVector> current_sel, idx_t current_count) {
  return MatchExpression(input, current_sel.get(), current_count)
    .Select(current_sel.get(), true_sel, false_sel);
}

void ExpressionExecutor::ExecuteExpression(Vector& result) {
  D_ASSERT(expressions.size() == 1);
  ExecuteExpression(0, result);
}

void ExpressionExecutor::ExecuteExpression(idx_t expr_idx, Vector& result) {
  ExecuteExpression(expr_idx, result, nullptr, chunk ? chunk->size() : 1);
}

void ExpressionExecutor::ExecuteExpression(idx_t expr_idx, Vector& result,
                                           const SelectionVector* sel,
                                           idx_t count) {
  D_ASSERT(expr_idx < expressions.size());
  D_ASSERT(result.GetType().id() ==
           expressions[expr_idx]->GetReturnType().id());
  Execute(*expressions[expr_idx], RootState(expr_idx), sel, count, result);
}

static bool TryFoldNestedValue(ClientContext& context, const Expression& expr,
                               Value& result) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& function = downCast<BoundFunctionExpression>(expr);
  auto& name = function.Function().GetName();
  const bool is_constructor = name == "list_value" || name == "struct_pack";
  if (!is_constructor && name != "list_extract" && name != "array_extract" &&
      name != "struct_extract") {
    return false;
  }
  auto& children = function.GetChildren();
  std::vector<Value> values;
  values.reserve(children.size());
  for (auto& child : children) {
    if (child->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
      values.push_back(downCast<BoundConstantExpression>(*child).GetValue());
      continue;
    }
    Value value;
    if (child->GetReturnType().IsNested() || !child->IsFoldable() ||
        !ExpressionExecutor::TryEvaluateFoldable(context, *child, value)) {
      return false;
    }
    values.push_back(std::move(value));
  }
  auto& return_type = expr.GetReturnType();
  if (name == "list_value" && return_type.id() == LogicalTypeId::LIST) {
    auto& child_type = ListType::GetChildType(return_type);
    for (auto& value : values) {
      if (value.type() != child_type) {
        return false;
      }
    }
    result = Value::LIST(child_type, std::move(values)).WithType(return_type);
    return true;
  }
  if (name == "struct_pack" && return_type.id() == LogicalTypeId::STRUCT) {
    auto& child_types = StructType::GetChildTypes(return_type);
    if (child_types.size() != values.size()) {
      return false;
    }
    for (idx_t i = 0; i < values.size(); i++) {
      if (values[i].type() != child_types[i].second) {
        return false;
      }
    }
    result = Value::STRUCT(return_type, std::move(values));
    return true;
  }
  if (is_constructor || values.size() != 2) {
    return false;
  }
  auto& input = values[0];
  if (input.type().id() == LogicalTypeId::LIST) {
    auto& index = values[1];
    if (name == "struct_extract" ||
        index.type().id() != LogicalTypeId::BIGINT ||
        ListType::GetChildType(input.type()) != return_type) {
      return false;
    }
    if (input.IsNull() || index.IsNull()) {
      result = Value(return_type);
      return true;
    }
    auto& elements = ListValue::GetChildren(input);
    const auto offset = BigIntValue::Get(index);
    const auto length = static_cast<int64_t>(elements.size());
    if (offset > 0 && offset <= length) {
      result = elements[static_cast<idx_t>(offset - 1)].WithType(return_type);
    } else if (offset < 0 && offset >= -length) {
      result =
        elements[static_cast<idx_t>(length + offset)].WithType(return_type);
    } else {
      result = Value(return_type);
    }
    return true;
  }
  if (input.type().id() == LogicalTypeId::STRUCT && name != "list_extract" &&
      function.BindInfo()) {
    auto index = downCast<StructExtractBindData>(*function.BindInfo()).index;
    auto& child_types = StructType::GetChildTypes(input.type());
    if (index >= child_types.size() ||
        child_types[index].second != return_type) {
      return false;
    }
    result = input.IsNull()
               ? Value(return_type)
               : StructValue::GetChildren(input)[index].WithType(return_type);
    return true;
  }
  return false;
}

static bool TryTakeConstant(const Expression& expr, Value& result) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
      expr.GetReturnType().IsNested()) {
    return false;
  }
  auto& value = downCast<BoundConstantExpression>(expr).GetValue();
  D_ASSERT(value.type().InternalType() == expr.GetReturnType().InternalType());
  result = value.WithType(expr.GetReturnType());
  return true;
}

Value ExpressionExecutor::EvaluateScalar(ClientContext& context,
                                         const Expression& expr,
                                         bool allow_unfoldable) {
  D_ASSERT(allow_unfoldable || expr.IsFoldable());
  D_ASSERT(expr.IsScalar());
  Value nested;
  if (TryTakeConstant(expr, nested) ||
      TryFoldNestedValue(context, expr, nested)) {
    return nested;
  }
  // use an ExpressionExecutor to execute the expression
  ExpressionExecutor executor(context, expr);

  Vector result(expr.GetReturnType());
  executor.ExecuteExpression(result);

  D_ASSERT(allow_unfoldable ||
           result.GetVectorType() == VectorType::CONSTANT_VECTOR);
  auto result_value = result.GetValue(0);
  D_ASSERT(result_value.type().InternalType() ==
           expr.GetReturnType().InternalType());
  return result_value.WithType(expr.GetReturnType());
}

static idx_t FoldedValueSize(const Vector& vector, idx_t count,
                             idx_t max_size) {
  idx_t size = count * sizeof(Value);
  if (size > max_size) {
    return size;
  }
  auto& type = vector.GetType();
  switch (type.InternalType()) {
    case PhysicalType::LIST:
      return size + FoldedValueSize(ListVector::GetChild(vector),
                                    ListVector::GetListSize(vector), max_size);
    case PhysicalType::ARRAY:
      return size + FoldedValueSize(ArrayVector::GetChild(vector),
                                    count * ArrayType::GetSize(type), max_size);
    case PhysicalType::STRUCT:
      for (auto& child : StructVector::GetEntries(vector)) {
        size += FoldedValueSize(child, count, max_size);
        if (size > max_size) {
          break;
        }
      }
      return size;
    default:
      return size;
  }
}

ExpressionExecutor::FoldResult ExpressionExecutor::EvaluateFoldable(
  ClientContext& context, const Expression& expr, Value& result,
  idx_t max_size) {
  D_ASSERT(expr.IsFoldable());
  D_ASSERT(expr.IsScalar());
  if (TryTakeConstant(expr, result)) {
    return FoldResult::FOLDED;
  }
  if (TryFoldNestedValue(context, expr, result)) {
    return FoldResult::FOLDED;
  }
  try {
    ExpressionExecutor executor(context, expr);
    Vector vector(expr.GetReturnType());
    executor.ExecuteExpression(vector);
    D_ASSERT(vector.GetVectorType() == VectorType::CONSTANT_VECTOR);
    if (FoldedValueSize(vector, 1, max_size) > max_size) {
      return FoldResult::TOO_LARGE;
    }
    result = vector.GetValue(0).WithType(expr.GetReturnType());
    return FoldResult::FOLDED;
  } catch (InternalException& ex) {
    throw;
  } catch (InterruptException& ex) {
    throw;
  } catch (...) {
    return FoldResult::THROWS;
  }
}

void ExpressionExecutor::Verify(const Expression& expr, Vector& vector,
                                idx_t count) {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  D_ASSERT(expr.GetReturnType().id() == vector.GetType().id());
  vector.Verify();
  if (expr.GetVerificationStats()) {
    expr.GetVerificationStats()->Verify(vector, count);
  }
  if (debug_vector_verification ==
      DebugVectorVerification::DICTIONARY_EXPRESSION) {
    Vector::DebugTransformToDictionary(vector);
  }
  if (debug_vector_verification == DebugVectorVerification::VARIANT_VECTOR) {
    // LAMBDA is not a value - its slot only holds a placeholder, so there is
    // nothing to round-trip
    if (TypeVisitor::Contains(vector.GetType(), [](const LogicalType& type) {
          if (type.IsJSONType() || type.id() == LogicalTypeId::VARIANT ||
              type.id() == LogicalTypeId::UNION ||
              type.id() == LogicalTypeId::ENUM ||
              type.id() == LogicalTypeId::TYPE ||
              type.id() == LogicalTypeId::TUPLE ||
              type.id() == LogicalTypeId::LAMBDA) {
            return true;
          }
          return false;
        })) {
      return;
    }

    // preserve the input vector type if it was constant - the cast roundtrip
    // below would otherwise flatten it, breaking callers that rely on
    // constant-value defaults staying constant (e.g. remap_struct)
    const bool input_is_constant =
      vector.GetVectorType() == VectorType::CONSTANT_VECTOR;
    const idx_t cast_count = input_is_constant ? 1 : count;

    Vector intermediate(LogicalType::VARIANT(), cast_count);

    //! First cast to VARIANT
    if (HasContext()) {
      VectorOperations::Cast(GetContext(), vector, intermediate, cast_count,
                             true);
    } else {
      VectorOperations::DefaultCast(vector, intermediate, cast_count, true);
    }
    intermediate.Verify();
    //! FIXME: this is probably also where we want to test 'variant_normalize'

    Vector result(vector.GetType(), cast_count);
    //! Then cast back into the original type
    if (HasContext()) {
      VectorOperations::Cast(GetContext(), intermediate, result, cast_count,
                             true);
    } else {
      VectorOperations::DefaultCast(intermediate, result, cast_count, true);
    }
    if (input_is_constant) {
      result.SetVectorType(VectorType::CONSTANT_VECTOR);
      FlatVector::SetSize(result, count_t(count));
    }
    vector.Reference(result);
    vector.Verify();
  }
  if (debug_vector_verification == DebugVectorVerification::SHREDDED_VECTOR) {
    //! Shred (top-level) VARIANT vectors based on the schema of their first
    //! value, so downstream operators are exercised against shredded (and
    //! partially-shredded) variant vectors. A SHREDDED_VECTOR is never a
    //! constant vector - skip constant vectors so we don't break callers that
    //! require a constant result (e.g. scalar expression folding in
    //! EvaluateScalar).
    if (vector.GetType().id() == LogicalTypeId::VARIANT &&
        vector.GetVectorType() != VectorType::CONSTANT_VECTOR) {
      VariantShredding::DebugShred(vector, count);
      vector.Verify();
    }
  }
#endif
}

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const Expression& expr, ExpressionExecutorState& state) {
  StackDepth::Check();
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_REF:
      return InitializeState(downCast<BoundReferenceExpression>(expr), state);
    case ExpressionClass::BOUND_CASE:
      return InitializeState(downCast<BoundCaseExpression>(expr), state);
    case ExpressionClass::BOUND_CONJUNCTION:
      return InitializeState(downCast<BoundConjunctionExpression>(expr), state);
    case ExpressionClass::BOUND_CONSTANT:
      return InitializeState(downCast<BoundConstantExpression>(expr), state);
    case ExpressionClass::BOUND_FUNCTION:
      return InitializeState(downCast<BoundFunctionExpression>(expr), state);
    case ExpressionClass::BOUND_LAMBDA:
      return InitializeState(downCast<BoundLambdaExpression>(expr), state);
    case ExpressionClass::BOUND_OPERATOR:
      return InitializeState(downCast<BoundOperatorExpression>(expr), state);
    case ExpressionClass::BOUND_PARAMETER:
      return InitializeState(downCast<BoundParameterExpression>(expr), state);
    default:
      throw InternalException(
        "Attempting to initialize state of expression of unknown type!");
  }
}

void ExpressionExecutor::Execute(const Expression& expr, ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  StackDepth::Check();
#ifdef DEBUG
  // The result vector must be used for the first time, or must be reset.
  // Otherwise, the validity mask can contain previous (now incorrect) data.
  // We do not initialize vector caches for these expressions.
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_REF &&
      expr.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT &&
      expr.GetExpressionClass() != ExpressionClass::BOUND_PARAMETER &&
      result.GetVectorType() == VectorType::FLAT_VECTOR) {
    D_ASSERT(FlatVector::ValidityMutable(result).CheckAllValid(count));
  }
#endif

  if (count == 0) {
    return;
  }
  if (result.GetType().id() != expr.GetReturnType().id()) {
    throw InternalException(
      "ExpressionExecutor::Execute called with a result vector of type %s that "
      "does not match expression type %s",
      result.GetType(), expr.GetReturnType());
  }
  if (const auto column = DictionaryColumn(expr, *state);
      column &&
      TryExecuteOnDictionary(expr, *state, *column, sel, count, result)) {
    Verify(expr, result, count);
    return;
  }
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_REF:
      Execute(downCast<BoundReferenceExpression>(expr), state, sel, count,
              result);
      break;
    case ExpressionClass::BOUND_CASE:
      Execute(downCast<BoundCaseExpression>(expr), state, sel, count, result);
      break;
    case ExpressionClass::BOUND_CONJUNCTION:
      Execute(downCast<BoundConjunctionExpression>(expr), state, sel, count,
              result);
      break;
    case ExpressionClass::BOUND_CONSTANT:
      Execute(downCast<BoundConstantExpression>(expr), state, sel, count,
              result);
      break;
    case ExpressionClass::BOUND_FUNCTION:
      Execute(downCast<BoundFunctionExpression>(expr), state, sel, count,
              result);
      break;
    case ExpressionClass::BOUND_LAMBDA:
      Execute(downCast<BoundLambdaExpression>(expr), state, sel, count, result);
      break;
    case ExpressionClass::BOUND_OPERATOR:
      Execute(downCast<BoundOperatorExpression>(expr), state, sel, count,
              result);
      break;
    case ExpressionClass::BOUND_PARAMETER:
      Execute(downCast<BoundParameterExpression>(expr), state, sel, count,
              result);
      break;
    default:
      throw InternalException(
        "Attempting to execute expression of unknown type!");
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_REF &&
      result.size() != count_t(count)) {
    // BoundReferenceExpression shares buffer with its source - we cannot resize
    // it all other expressions produce a fresh result vector that we own
    FlatVector::SetSize(result, count_t(count));
  }
  Verify(expr, result, count);
}

RowMask ExpressionExecutor::Match(const Expression& expr,
                                  ExpressionState& state,
                                  const SelectionVector* sel, idx_t count) {
  D_ASSERT(expr.GetReturnType().id() == LogicalTypeId::BOOLEAN);
  if (count == 0) {
    return RowMask(count, false);
  }
  if (const auto column = DictionaryColumn(expr, state)) {
    Vector result(LogicalType::BOOLEAN, 0);
    if (TryExecuteOnDictionary(expr, state, *column, sel, count, result)) {
      return RowMask::OfTrue(result, count);
    }
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
    return Match(downCast<BoundConjunctionExpression>(expr), state, sel,
                 RowMask(count, true));
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
      downCast<BoundFunctionExpression>(expr).Function().HasMatchCallback()) {
    return Match(downCast<BoundFunctionExpression>(expr), state, sel, count);
  }
  bool booleans[STANDARD_VECTOR_SIZE];
  Vector result(LogicalType::BOOLEAN, data_ptr_cast(booleans),
                STANDARD_VECTOR_SIZE);
  Execute(expr, &state, sel, count, result);
  return RowMask::OfTrue(result, count);
}

RowMask ExpressionExecutor::MatchOperand(OperandState& state, idx_t operand,
                                         const SelectionVector* sel,
                                         const RowMask& among) {
  auto& operand_state = *state.child_states[operand];
  const auto& expr = operand_state.expr;
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
    return Match(downCast<BoundConjunctionExpression>(expr), operand_state, sel,
                 among);
  }
  const auto count = among.size();
  const auto needed = among.Count();
  if (!RunsOnAllRows(state, operand, needed, count)) {
    const auto& rows = state.Locate(among, sel);
    return Match(expr, operand_state, &rows, needed).Spread(among);
  }
  auto matches = Match(expr, operand_state, sel, count);
  matches &= among;
  return matches;
}

bool ExpressionExecutor::RunsOnAllRows(const OperandState& state, idx_t operand,
                                       idx_t needed_rows,
                                       idx_t row_count) const {
  return needed_rows == row_count ||
         (!lazy_columns &&
          state.IsCheapOnAllRows(operand, needed_rows, row_count));
}

optional_ptr<const Vector> ExpressionExecutor::DictionaryColumn(
  const Expression& expr, ExpressionState& state) const {
  if (state.depends_on_more || !state.only_column.IsValid() || !chunk ||
      lazy_columns || expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    return nullptr;
  }
  const auto& column = chunk->data[state.only_column.GetIndex()];
  if (column.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
    return nullptr;
  }
  const auto entry_count = DictionaryVector::DictionarySize(column);
  if (!entry_count.IsValid() ||
      DictionaryVector::DictionaryId(column).empty()) {
    return nullptr;
  }
  const auto return_type = expr.GetReturnType().InternalType();
  if (!state.dictionary_result) {
    if (expr.IsVolatile() || return_type == PhysicalType::STRUCT ||
        column.GetType().InternalType() == PhysicalType::STRUCT) {
      state.depends_on_more = true;
      return nullptr;
    }
    state.dictionary_result = std::make_unique<DictionaryResult>();
  }
  const bool copies_texts =
    return_type == PhysicalType::VARCHAR &&
    expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION;
  if (copies_texts && entry_count.GetIndex() > STANDARD_VECTOR_SIZE) {
    return nullptr;
  }
  return &column;
}

bool ExpressionExecutor::TryExecuteOnDictionary(const Expression& expr,
                                                ExpressionState& state,
                                                const Vector& column,
                                                const SelectionVector* sel,
                                                idx_t count, Vector& result) {
  const auto values = sel ? Vector(column, *sel, count) : Vector::Ref(column);
  return state.dictionary_result->TryEvaluate(
    values, count, result,
    [&](const Vector& entries, idx_t entry_count, Vector& output) {
      DataChunk entry_chunk;
      entry_chunk.InitializeEmpty(chunk->GetTypes());
      entry_chunk.data[state.only_column.GetIndex()].Reference(entries);
      entry_chunk.SetCardinalityUnsafe(entry_count);
      auto* const rows = std::exchange(chunk, &entry_chunk);
      const absl::Cleanup restore_chunk = [&] { chunk = rows; };
      Execute(expr, &state, nullptr, entry_count, output);
    });
}

std::vector<std::unique_ptr<ExpressionExecutorState>>&
ExpressionExecutor::GetStates() {
  return states;
}

}  // namespace duckdb
