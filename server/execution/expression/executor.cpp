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

#include "server/execution/expression/executor.hpp"

#include <absl/cleanup/cleanup.h>

#include <utility>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/variant/shredding.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/execution/context.hpp"
#include "server/function/scalar/struct/utils.hpp"
#include "server/planner/body_error.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {
namespace {

template<typename Run>
decltype(auto) WithRunning(ExpressionState& root, Run&& run) {
  try {
    return std::forward<Run>(run)();
  } catch (const irs::SqlError& error) {
    const auto* failed = std::exchange(root.root.running, nullptr);
    if (!failed || !failed->HasQueryLocation()) {
      throw;
    }
    ThrowAt(error, failed->GetQueryLocation());
  }
}

}  // namespace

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
  ClientContext& context, std::span<const std::unique_ptr<Expression>> exprs)
  : ExpressionExecutor(context) {
  D_ASSERT(!exprs.empty());
  for (auto& expr : exprs) {
    AddExpression(*expr);
  }
}

ExpressionExecutor::ExpressionExecutor(ExpressionState& parent_p,
                                       const Expression& expression)
  : ExpressionExecutor(parent_p) {
  AddExpression(expression);
}

ClientContext& ExpressionExecutor::GetContext() {
  auto result = GetContextPtr();
  if (!result) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Calling ExpressionExecutor::GetContext on an "
                            "expression executor without a context"));
  }
  return *result;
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
  D_ASSERT(!expressions.empty());
  auto& expression = expressions[0];
  D_ASSERT(result.GetType().id() == expression->GetReturnType().id());
  auto* root = RootState(0);
  WithRunning(*root, [&] { Execute(*expression, root, &sel, count, result); });
}

idx_t ExpressionExecutor::SelectExpression(
  DataChunk& input, SelectionVector& result_sel,
  optional_ptr<SelectionVector> current_sel, idx_t current_count) {
  return SelectExpression(input, result_sel, nullptr, current_sel,
                          current_count);
}

idx_t ExpressionExecutor::SelectExpression(
  DataChunk& input, SelectionVector& true_sel,
  optional_ptr<SelectionVector> false_sel,
  optional_ptr<SelectionVector> current_sel, idx_t current_count) {
  D_ASSERT(expressions.size() == 1);
  D_ASSERT(current_count <= input.size());
  SetChunk(&input);
  auto* root = RootState(0);
  return WithRunning(*root, [&] {
    return Select(*expressions[0], root, current_sel.get(), current_count,
                  &true_sel, false_sel.get());
  });
}

void ExpressionExecutor::ExecuteExpression(Vector& result) {
  D_ASSERT(expressions.size() == 1);
  ExecuteExpression(0, result);
}

void ExpressionExecutor::ExecuteExpression(idx_t expr_idx, Vector& result) {
  D_ASSERT(expr_idx < expressions.size());
  D_ASSERT(result.GetType().id() ==
           expressions[expr_idx]->GetReturnType().id());
  auto* root = RootState(expr_idx);
  WithRunning(*root, [&] {
    Execute(*expressions[expr_idx], root, nullptr, chunk ? chunk->size() : 1,
            result);
  });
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
        irs::pg::IsCatalogVector(input.type()) ||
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
  } catch (const irs::QueryCanceled&) {
    throw;
  } catch (...) {
    return FoldResult::THROWS;
  }
}

void ExpressionExecutor::Verify(const Expression& expr, Vector& vector,
                                idx_t count) {
#ifdef DEBUG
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Attempting to initialize state of expression of unknown type!"));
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
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG(
        "ExpressionExecutor::Execute called with a result vector of type ",
        result.GetType().ToString(), " that does not match expression type ",
        expr.GetReturnType().ToString()));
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
    case ExpressionClass::BOUND_FUNCTION: {
      const auto* caller = std::exchange(state->root.running, &expr);
      Execute(downCast<BoundFunctionExpression>(expr), state, sel, count,
              result);
      state->root.running = caller;
      break;
    }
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
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Attempting to execute expression of unknown type!"));
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_REF &&
      result.size() != count_t(count)) {
    // BoundReferenceExpression shares buffer with its source - we cannot resize
    // it all other expressions produce a fresh result vector that we own
    FlatVector::SetSize(result, count_t(count));
  }
  Verify(expr, result, count);
}

idx_t ExpressionExecutor::Select(const Expression& expr, ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 SelectionVector* true_sel,
                                 SelectionVector* false_sel) {
  if (count == 0) {
    return 0;
  }
  D_ASSERT(true_sel);
  D_ASSERT(expr.GetReturnType().id() == LogicalTypeId::BOOLEAN);
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_CONJUNCTION:
      return Select(downCast<BoundConjunctionExpression>(expr), state, sel,
                    count, true_sel, false_sel);
    case ExpressionClass::BOUND_FUNCTION: {
      const auto* caller = std::exchange(state->root.running, &expr);
      const auto selected = Select(downCast<BoundFunctionExpression>(expr),
                                   state, sel, count, true_sel, false_sel);
      state->root.running = caller;
      return selected;
    }
    default:
      return DefaultSelect(expr, state, sel, count, true_sel, false_sel);
  }
}

template<bool MAPPED, bool NO_NULL, bool HAS_FALSE_SEL>
static inline idx_t DefaultSelectLoop(const SelectionVector* bsel,
                                      const uint8_t* IRS_RESTRICT bdata,
                                      ValidityMask& mask,
                                      const SelectionVector* sel, idx_t count,
                                      SelectionVector* true_sel,
                                      SelectionVector* false_sel) {
  D_ASSERT(count <= true_sel->Capacity());
  D_ASSERT(!HAS_FALSE_SEL || count <= false_sel->Capacity());
  auto* const accepted = true_sel->data();
  auto* const rejected = HAS_FALSE_SEL ? false_sel->data() : nullptr;
  idx_t true_count = 0, false_count = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto result_idx = UnsafeNumericCast<sel_t>(sel->get_index(i));
    const auto bidx = bsel->get_index(MAPPED ? result_idx : i);
    if ((NO_NULL || mask.RowIsValid(bidx)) && bdata[bidx] > 0) {
      accepted[true_count++] = result_idx;
    } else {
      if constexpr (HAS_FALSE_SEL) {
        rejected[false_count++] = result_idx;
      }
    }
  }
  return true_count;
}

template<bool MAPPED, bool NO_NULL>
static inline idx_t DefaultSelectSwitch(UnifiedVectorFormat& idata,
                                        const SelectionVector* sel, idx_t count,
                                        SelectionVector* true_sel,
                                        SelectionVector* false_sel) {
  if (false_sel) {
    return DefaultSelectLoop<MAPPED, NO_NULL, true>(
      idata.sel, UnifiedVectorFormat::GetData<uint8_t>(idata), idata.validity,
      sel, count, true_sel, false_sel);
  }
  return DefaultSelectLoop<MAPPED, NO_NULL, false>(
    idata.sel, UnifiedVectorFormat::GetData<uint8_t>(idata), idata.validity,
    sel, count, true_sel, false_sel);
}

template<bool MAPPED>
static idx_t SelectBooleanRows(const Vector& intermediate,
                               const SelectionVector* sel, idx_t count,
                               SelectionVector* true_sel,
                               SelectionVector* false_sel) {
  if (!sel) {
    sel = FlatVector::IncrementalSelectionVector();
  }
  if (intermediate.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    const bool selected = !ConstantVector::IsNull(intermediate) &&
                          *ConstantVector::GetData<bool>(intermediate);
    if (auto* target = selected ? true_sel : false_sel) {
      for (idx_t i = 0; i < count; i++) {
        target->set_index(i, sel->get_index(i));
      }
    }
    return selected ? count : 0;
  }

  UnifiedVectorFormat idata;
  intermediate.ToUnifiedFormat(idata);

  if (idata.validity.CanHaveNull()) {
    return DefaultSelectSwitch<MAPPED, false>(idata, sel, count, true_sel,
                                              false_sel);
  } else {
    return DefaultSelectSwitch<MAPPED, true>(idata, sel, count, true_sel,
                                             false_sel);
  }
}

idx_t ExpressionExecutor::DefaultSelect(const Expression& expr,
                                        ExpressionState* state,
                                        const SelectionVector* sel, idx_t count,
                                        SelectionVector* true_sel,
                                        SelectionVector* false_sel) {
  static const LogicalType kBoolean{LogicalTypeId::BOOLEAN};
  const bool reference =
    expr.GetExpressionClass() == ExpressionClass::BOUND_REF;
  if (reference && sel && !lazy_columns) {
    Vector column{kBoolean, nullptr};
    Execute(expr, state, nullptr, chunk->size(), column);
    return SelectBooleanRows<true>(column, sel, count, true_sel, false_sel);
  }

  bool values[STANDARD_VECTOR_SIZE];
  Vector intermediate{kBoolean, reference ? nullptr : data_ptr_cast(values),
                      STANDARD_VECTOR_SIZE};
  Execute(expr, state, sel, count, intermediate);
  return SelectBooleanRows<false>(intermediate, sel, count, true_sel,
                                  false_sel);
}

}  // namespace duckdb
