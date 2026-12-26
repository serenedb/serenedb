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

#include <absl/algorithm/container.h>

#include "iresearch/common/enums/debug_verification_mode.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/lambda_functions.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

ExecuteFunctionState::ExecuteFunctionState(const Expression& expr,
                                           ExpressionExecutorState& root)
  : ExpressionState(expr, root) {}

ExecuteFunctionState::~ExecuteFunctionState() = default;

void ExecuteFunctionState::ResolveDictionaryInput() {
  dictionary_input_resolved = true;
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
      expr.GetReturnType().InternalType() == PhysicalType::STRUCT) {
    return;  // FIXME: get this working for STRUCT
  }
  auto& bound_function = downCast<BoundFunctionExpression>(expr);
  auto& function = bound_function.Function();
  if (function.GetStability() != FunctionStability::CONSISTENT) {
    return;
  }
  if (function.HasBindLambdaCallback()) {
    auto lambda_expr = downCast<LambdaFunctionData>(*bound_function.BindInfo())
                         .GetLambdaExpression();
    if (lambda_expr &&
        (!lambda_expr->IsConsistent() || lambda_expr->IsVolatile())) {
      return;
    }
  }

  // Set input_col_idx accordingly, marking the expression as eligible for
  // dictionary optimization
  auto& children = bound_function.GetChildren();
  for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
    auto& child = *children[child_idx];
    if (child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT ||
        child.GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
      continue;
    }
    if (input_col_idx.IsValid()) {
      input_col_idx.SetInvalid();  // Found more than 1 non-constant
      break;
    }
    if (child.GetReturnType().InternalType() == PhysicalType::STRUCT) {
      break;  // FIXME
    }
    input_col_idx = child_idx;
  }
}

bool ExecuteFunctionState::MayExecuteDictionaryExpression(
  const DataChunk& args) {
  if (!dictionary_input_resolved) {
    if (absl::c_none_of(args.data, [](const Vector& arg) {
          return arg.GetVectorType() == VectorType::DICTIONARY_VECTOR;
        })) {
      return false;
    }
    ResolveDictionaryInput();
  }
  return input_col_idx.IsValid() &&
         args.data[input_col_idx.GetIndex()].GetVectorType() ==
           VectorType::DICTIONARY_VECTOR;
}

static bool IsSystemError(const std::exception& ex) {
  switch (ErrorData(ex).Type()) {
    case ExceptionType::INTERRUPT:
    case ExceptionType::FATAL:
    case ExceptionType::OUT_OF_MEMORY:
      return true;
    default:
      return false;
  }
}

bool ExecuteFunctionState::TryExecuteDictionaryExpression(
  const BoundFunctionExpression& expr, DataChunk& args, ExpressionState& state,
  Vector& result) {
  static constexpr idx_t MAX_DICTIONARY_SIZE_THRESHOLD = 200000;
  static constexpr double CHUNK_FILL_RATIO_THRESHOLD = 0.5;

  D_ASSERT(dictionary_input_resolved && input_col_idx.IsValid());
  // Figure out if we can do the optimization
  const auto& unary_input = args.data[input_col_idx.GetIndex()];
  D_ASSERT(unary_input.GetVectorType() == VectorType::DICTIONARY_VECTOR);

  const auto input_dictionary_size_opt =
    DictionaryVector::DictionarySize(unary_input);
  const auto& input_dictionary_id = DictionaryVector::DictionaryId(unary_input);
  if (!input_dictionary_size_opt.IsValid() || input_dictionary_id.empty()) {
    return false;  // Not a dictionary that comes from storage
  }

  const auto input_dictionary_size = input_dictionary_size_opt.GetIndex();
  if (input_dictionary_size >= MAX_DICTIONARY_SIZE_THRESHOLD) {
    return false;  // Dictionary is too large, bail
  }

  if (current_input_dictionary_id != input_dictionary_id) {
    current_input_dictionary_id = input_dictionary_id;
    output_dictionary.reset();
    previous_dictionary_rows = std::exchange(dictionary_rows, 0);
  }
  dictionary_rows += args.size();
  if (!output_dictionary) {
    if (failed_input_dictionary_id == input_dictionary_id) {
      return false;
    }
    // We haven't executed the expression on this dictionary before
    const auto chunk_fill_ratio =
      static_cast<double>(args.size()) / STANDARD_VECTOR_SIZE;
    if (input_dictionary_size > STANDARD_VECTOR_SIZE &&
        chunk_fill_ratio <= CHUNK_FILL_RATIO_THRESHOLD &&
        std::max(dictionary_rows, previous_dictionary_rows) <
          input_dictionary_size) {
      // If the dictionary size is <= STANDARD_VECTOR_SIZE, we always do the
      // optimization. If it's greater, we only do it if the chunk is more than
      // 50% full, or if this dictionary or the one before it had at least as
      // many rows as this one has entries. This protects against selective
      // filters.
      return false;
    }

    // We can do dictionary optimization! Re-initialize
    // We only store the new dictionary in the state after it has been fully
    // computed, so that a function that throws halfway through does not leave a
    // partially initialized dictionary behind
    auto new_dictionary = DictionaryVector::CreateReusableDictionary(
      result.GetType(), input_dictionary_size);

    // Set up the input chunk
    DataChunk input_chunk;
    input_chunk.InitializeEmpty(args.GetTypes());
    for (idx_t col_idx = 0; col_idx < args.ColumnCount(); col_idx++) {
      if (col_idx != input_col_idx.GetIndex()) {
        input_chunk.data[col_idx].Reference(args.data[col_idx]);
      }
    }

    // Loop over the dictionary, executing at most STANDARD_VECTOR_SIZE at a
    // time
    try {
      for (idx_t offset = 0; offset < input_dictionary_size;
           offset += STANDARD_VECTOR_SIZE) {
        const auto count =
          std::min<idx_t>(input_dictionary_size - offset, STANDARD_VECTOR_SIZE);

        // Offset the input dictionary
        Vector offset_input(DictionaryVector::Child(unary_input), offset,
                            offset + count);
        input_chunk.data[input_col_idx.GetIndex()].Reference(offset_input);
        input_chunk.SetChildCardinality(count);

        // Execute, storing the result in an intermediate vector, and copying it
        // to the output dictionary
        Vector output_intermediate(result.GetType());
        expr.Function().Execute(input_chunk, state, output_intermediate);
        VectorOperations::Copy(output_intermediate, new_dictionary->data, count,
                               0, offset);
      }
    } catch (std::exception& ex) {
      args.SetChildCardinality(args.size());
      if (IsSystemError(ex)) {
        throw;
      }
      failed_input_dictionary_id = input_dictionary_id;
      return false;
    }
    args.SetChildCardinality(args.size());

    output_dictionary = std::move(new_dictionary);
  }

  // Result references the dictionary
  result.Dictionary(output_dictionary, DictionaryVector::SelVector(unary_input),
                    args.size());

  return true;
}

void ExecuteFunctionState::ResetDictionaryStates() {
  // Clear the cached dictionary information
  current_input_dictionary_id.clear();
  failed_input_dictionary_id.clear();
  output_dictionary.reset();
  dictionary_rows = 0;
  previous_dictionary_rows = 0;

  for (const auto& child_state : child_states) {
    child_state->ResetDictionaryStates();
  }
}

std::unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(
  const BoundFunctionExpression& expr, ExpressionExecutorState& root) {
  auto result = std::make_unique<ExecuteFunctionState>(expr, root);
  for (auto& child : expr.GetChildren()) {
    result->AddChild(*child);
  }

  result->Finalize();
  if (expr.Function().HasInitStateCallback()) {
    result->local_state = expr.Function().GetInitStateCallback()(
      *result, expr, expr.BindInfo().get());
  }
  return std::move(result);
}

static void VerifyNullHandling(const BoundFunctionExpression& expr,
                               DataChunk& args, Vector& result) {
  if (RuntimeOptions::global_verification_mode !=
      DebugVerificationMode::VERIFY_FUNCTIONS) {
    return;
  }
  if (args.data.empty() || expr.Function().GetNullHandling() !=
                             FunctionNullHandling::DEFAULT_NULL_HANDLING) {
    return;
  }

  // Combine all the argument validity masks into a flat validity mask
  idx_t count = args.size();
  ValidityMask combined_mask(count);
  for (const auto& arg : args.data) {
    auto entries = arg.Validity();
    if (!entries.CanHaveNull()) {
      continue;
    }
    for (idx_t i = 0; i < count; i++) {
      if (!entries.IsValid(i)) {
        combined_mask.SetInvalid(i);
      }
    }
  }

  // Default is that if any of the arguments are NULL, the result is also NULL
  auto result_validity = result.Validity();
  for (idx_t i = 0; i < count; i++) {
    if (!combined_mask.RowIsValid(i) && result_validity.IsValid(i)) {
      throw InternalException(
        "VerifyNullHandling failed for scalar function %s: row %d has a NULL "
        "argument but the result is "
        "not NULL - functions with default NULL handling should return NULL "
        "for any NULL input",
        expr.Function().GetName(), i);
    }
  }
}

static idx_t SelectBooleanResult(Vector& result, const SelectionVector* sel,
                                 idx_t count, SelectionVector* true_sel,
                                 SelectionVector* false_sel) {
  return UnaryExecutor::Select<bool>(
    result, sel, count, [](bool value) { return value; }, true_sel, false_sel);
}

static void ExecuteConstantSelectFunction(const BoundFunctionExpression& expr,
                                          DataChunk& args,
                                          ExpressionState& state,
                                          Vector& result) {
  D_ASSERT(args.size() == 1);
  result.SetVectorType(VectorType::CONSTANT_VECTOR);
  ConstantVector::Validity(result).SetAllValid(1);

  SelectionVector true_sel(1);
  SelectionVector false_sel(1);
  auto true_count =
    expr.Function().Select(args, state, nullptr, &true_sel, &false_sel);
  *ConstantVector::GetData<bool>(result) = true_count == 1;
}

void ExpressionExecutor::ExecuteArgument(ExpressionState& state, idx_t child,
                                         const SelectionVector* sel,
                                         idx_t count, Vector& result) {
  auto& function = downCast<BoundFunctionExpression>(state.expr);
  auto input_sel = downCast<ExecuteFunctionState>(state).input_sel;
  if (!input_sel) {
    Execute(*function.GetChildren()[child], state.child_states[child].get(),
            sel, count, result);
    return;
  }
  if (!sel) {
    Execute(*function.GetChildren()[child], state.child_states[child].get(),
            input_sel, count, result);
    return;
  }
  SelectionVector rows(count);
  for (idx_t i = 0; i < count; i++) {
    rows.set_index(i, input_sel->get_index(sel->get_index(i)));
  }
  Execute(*function.GetChildren()[child], state.child_states[child].get(),
          &rows, count, result);
}

void ExpressionExecutor::Execute(const BoundFunctionExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 Vector& result) {
  state->intermediate_chunk.Reset();
  auto& arguments = state->intermediate_chunk;
  const auto lazy_arguments = expr.Function().GetLazyArguments();
  if (lazy_arguments ||
      (lazy_columns && expr.Function().HasBindLambdaCallback())) {
    downCast<ExecuteFunctionState>(*state).input_sel = sel;
    arguments.SetCardinalityUnsafe(count);
    if (lazy_arguments) {
      expr.Function().GetFunctionCallback()(arguments, *state, result);
    } else {
      expr.Function().Execute(arguments, *state, result);
    }
    D_ASSERT(result.GetType() == expr.GetReturnType());
    return;
  }
  // if the input is constant and there function is non-volatile we only need to
  // run it on one value
  bool all_constant = true;
  if (expr.Function().GetStability() == FunctionStability::VOLATILE) {
    // we cannot optimize away constant vectors for volatile functions
    all_constant = false;
  }
  auto default_null_handling = expr.Function().GetNullHandling() ==
                               FunctionNullHandling::DEFAULT_NULL_HANDLING;
  if (!state->types.empty()) {
    for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
      D_ASSERT(state->types[i] == expr.GetChildren()[i]->GetReturnType());
      Execute(*expr.GetChildren()[i], state->child_states[i].get(), sel, count,
              arguments.data[i]);
      if (arguments.data[i].GetVectorType() != VectorType::CONSTANT_VECTOR) {
        all_constant = false;
      } else if (default_null_handling &&
                 ConstantVector::IsNull(arguments.data[i])) {
        // constant NULL input: result is NULL
        ConstantVector::SetNull(result, count_t(count));
        return;
      }
    }
  }
  if (all_constant) {
    // if all arguments are constant temporarily set the child cardinality to 1
    arguments.SetChildCardinality(1ULL);
  } else {
    arguments.SetChildCardinality(count);
  }
  arguments.Verify();

  auto& execute_function_state = downCast<ExecuteFunctionState>(*state);
  auto dictionary_executed =
    expr.Function().HasFunctionCallback() && !all_constant &&
    execute_function_state.MayExecuteDictionaryExpression(arguments) &&
    execute_function_state.TryExecuteDictionaryExpression(expr, arguments,
                                                          *state, result);
  if (!dictionary_executed) {
    if (expr.Function().HasFunctionCallback()) {
      expr.Function().Execute(arguments, *state, result);
    } else if (all_constant && expr.Function().HasSelectCallback()) {
      ExecuteConstantSelectFunction(expr, arguments, *state, result);
    } else {
      throw InternalException("Scalar function %s has no execution callback",
                              expr.Function().GetName());
    }
  }
  if (all_constant) {
    // restore the input cardinality
    for (auto& arg : arguments.data) {
      arg.SetVectorType(VectorType::CONSTANT_VECTOR);
    }
    arguments.SetChildCardinality(count);
    // ensure the result type is constant
    result.FlattenAndSetConstant();
  }
  FlatVector::SetSize(result, count_t(count));

  VerifyNullHandling(expr, arguments, result);
  D_ASSERT(result.GetType() == expr.GetReturnType());
}

idx_t ExpressionExecutor::Select(const BoundFunctionExpression& expr,
                                 ExpressionState* state,
                                 const SelectionVector* sel, idx_t count,
                                 SelectionVector* true_sel,
                                 SelectionVector* false_sel) {
  if (!expr.Function().HasSelectCallback()) {
    return DefaultSelect(expr, state, sel, count, true_sel, false_sel);
  }
  state->intermediate_chunk.Reset();
  auto& arguments = state->intermediate_chunk;
  if (expr.Function().GetLazyArguments()) {
    downCast<ExecuteFunctionState>(*state).input_sel = sel;
    arguments.SetCardinalityUnsafe(count);
    return expr.Function().GetCallbacks().select_function(
      arguments, *state, sel, true_sel, false_sel);
  }
  bool all_constant = true;
  if (expr.Function().GetStability() == FunctionStability::VOLATILE) {
    all_constant = false;
  }
  auto default_null_handling = expr.Function().GetNullHandling() ==
                               FunctionNullHandling::DEFAULT_NULL_HANDLING;
  for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
    D_ASSERT(state->types[i] == expr.GetChildren()[i]->GetReturnType());
    Execute(*expr.GetChildren()[i], state->child_states[i].get(), sel, count,
            arguments.data[i]);
    if (arguments.data[i].GetVectorType() != VectorType::CONSTANT_VECTOR) {
      all_constant = false;
    } else if (default_null_handling &&
               ConstantVector::IsNull(arguments.data[i])) {
      Vector result(LogicalType::BOOLEAN);
      ConstantVector::SetNull(result, count_t(1));
      return SelectBooleanResult(result, sel, count, true_sel, false_sel);
    }
  }
  if (all_constant) {
    // if all arguments are constant we only need to run the function on one
    // value
    arguments.SetChildCardinality(1ULL);
  } else {
    arguments.SetChildCardinality(count);
  }
  arguments.Verify();
  if (all_constant) {
    Vector result(LogicalType::BOOLEAN);
    if (expr.Function().HasFunctionCallback()) {
      expr.Function().Execute(arguments, *state, result);
      result.FlattenAndSetConstant();
    } else {
      ExecuteConstantSelectFunction(expr, arguments, *state, result);
    }
    // restore the input cardinality
    for (auto& arg : arguments.data) {
      arg.SetVectorType(VectorType::CONSTANT_VECTOR);
    }
    arguments.SetChildCardinality(count);
    return SelectBooleanResult(result, sel, count, true_sel, false_sel);
  }
  auto& execute_function_state = downCast<ExecuteFunctionState>(*state);
  if (expr.Function().HasFunctionCallback() &&
      execute_function_state.MayExecuteDictionaryExpression(arguments)) {
    Vector result(LogicalType::BOOLEAN);
    auto dictionary_executed =
      execute_function_state.TryExecuteDictionaryExpression(expr, arguments,
                                                            *state, result);
    if (dictionary_executed) {
      return SelectBooleanResult(result, sel, count, true_sel, false_sel);
    }
  }
  return expr.Function().Select(arguments, *state, sel, true_sel, false_sel);
}

}  // namespace duckdb
