////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/function/scalar/row_comparison.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <bit>

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/row_mask.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/scalar/comparison_functions.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct RowComparisonData final : public FunctionData {
  explicit RowComparisonData(ExpressionType type_p) : type(type_p) {}

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<RowComparisonData>(type);
  }

  bool Equals(const FunctionData& other) const override {
    return type == downCast<RowComparisonData>(other).type;
  }

  ExpressionType type;
};

bool EvaluatesForFree(const Expression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_REF:
    case ExpressionClass::BOUND_CONSTANT:
    case ExpressionClass::BOUND_PARAMETER:
      return true;
    default:
      return false;
  }
}

struct RowComparisonState final : public FunctionLocalState {
  RowComparisonState(ClientContext& context,
                     const BoundFunctionExpression& expr)
    : type(downCast<RowComparisonData>(*expr.BindInfo()).type),
      strict(type == ExpressionType::COMPARE_LESSTHAN ||
                 type == ExpressionType::COMPARE_LESSTHANOREQUALTO
               ? ExpressionType::COMPARE_LESSTHAN
               : ExpressionType::COMPARE_GREATERTHAN),
      tied_rows(STANDARD_VECTOR_SIZE) {
    scratch.Initialize(context, {LogicalType::BOOLEAN, LogicalType::BOOLEAN,
                                 LogicalType::BOOLEAN});
    const auto& children = expr.GetChildren();
    const auto width = children.size() / 2;
    for (idx_t pair = 0; pair < width; pair++) {
      dense.push_back(pair == 0 || (EvaluatesForFree(*children[pair]) &&
                                    EvaluatesForFree(*children[width + pair])));
    }
  }

  static std::unique_ptr<FunctionLocalState> Init(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data) {
    return std::make_unique<RowComparisonState>(state.GetContext(), expr);
  }

  const ExpressionType type;
  const ExpressionType strict;
  DataChunk scratch;
  SelectionVector tied_rows;
  std::vector<bool> dense;
};

template<typename FUN>
void ForEachNull(const Vector& compared, idx_t count, const uint64_t* among,
                 FUN&& fun) {
  const auto valid = FlatVector::Validity(compared).GetData();
  if (!valid) {
    return;
  }
  for (idx_t word = 0; word * 64 < count; word++) {
    auto nulls = ~valid[word];
    nulls &= among ? among[word]
                   : ValidityMask::EntryWithValidBits(
                       std::min<idx_t>(64, count - word * 64));
    for (; nulls != 0; nulls &= nulls - 1) {
      fun(word * 64 + std::countr_zero(nulls));
    }
  }
}

const Vector& CompareFlat(RowComparisonState& lstate, idx_t column,
                          ExpressionType type, const Vector& left,
                          const Vector& right, idx_t count) {
  auto& compared = lstate.scratch.data[column];
  lstate.scratch.ResetColumn(column);
  VectorOperations::Compare(type, left, right, compared);
  if (compared.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    const auto null = ConstantVector::IsNull(compared);
    const auto value = !null && ConstantVector::GetData<bool>(compared)[0];
    lstate.scratch.ResetColumn(column);
    FlatVector::SetSize(compared, count);
    std::fill_n(FlatVector::GetDataMutable<bool>(compared), count, value);
    if (null) {
      FlatVector::ValidityMutable(compared).SetAllInvalid(count);
    }
  }
  return compared;
}

void RowComparisonFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  const auto width = args.ColumnCount() / 2;
  D_ASSERT(width != 0);
  const auto count = args.size();
  auto& lstate = downCast<RowComparisonState>(
    *ExecuteFunctionState::GetFunctionState(state));
  auto& executor = *state.root.executor;
  auto& tied_result = lstate.scratch.data[2];
  idx_t pair = 0;
  for (;; pair++) {
    auto& left = args.data[pair];
    auto& right = args.data[width + pair];
    executor.ExecuteArgument(state, pair, nullptr, count, left);
    executor.ExecuteArgument(state, width + pair, nullptr, count, right);
    if (pair + 1 == width) {
      VectorOperations::Compare(lstate.type, left, right, result);
      return;
    }
    lstate.scratch.ResetColumn(2);
    VectorOperations::Equals(left, right, tied_result);
    if (tied_result.GetVectorType() != VectorType::CONSTANT_VECTOR ||
        ConstantVector::IsNull(tied_result) ||
        !ConstantVector::GetData<bool>(tied_result)[0]) {
      break;
    }
  }
  VectorOperations::Compare(lstate.strict, args.data[pair],
                            args.data[width + pair], result);
  if (result.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    return;
  }
  const auto data = FlatVector::GetDataMutable(result);
  const auto tied = FlatVector::GetDataMutable(tied_result);
  ForEachNull(result, count, nullptr, [&](idx_t row) { tied[row] = 0; });
  uint8_t any_tied = 0;
  for (idx_t row = 0; row < count; row++) {
    any_tied |= tied[row];
  }
  auto& validity = FlatVector::ValidityMutable(result);
  auto owned = false;
  const auto set_null = [&](idx_t row) {
    if (!owned) {
      if (validity.CanHaveNull()) {
        validity.Copy(validity, count);
      }
      owned = true;
    }
    validity.SetInvalid(row);
    tied[row] = 0;
  };
  while (any_tied) {
    pair++;
    const auto last = pair + 1 == width;
    const auto lazy = !lstate.dense[pair];
    auto& left = args.data[pair];
    auto& right = args.data[width + pair];
    auto rows = count;
    const auto tied_mask =
      RowMask::Of(count, [&](idx_t row) { return tied[row] != 0; });
    if (lazy) {
      rows = tied_mask.Select(nullptr, &lstate.tied_rows, nullptr);
    }
    const auto sel = lazy ? &lstate.tied_rows : nullptr;
    executor.ExecuteArgument(state, pair, sel, rows, left);
    executor.ExecuteArgument(state, width + pair, sel, rows, right);
    const auto& ordered_result = CompareFlat(
      lstate, 0, last ? lstate.type : lstate.strict, left, right, rows);
    const auto ordered = FlatVector::GetData(ordered_result);
    const auto equal =
      last ? nullptr
           : FlatVector::GetData(CompareFlat(
               lstate, 1, ExpressionType::COMPARE_EQUAL, left, right, rows));
    any_tied = 0;
    if (lazy) {
      const auto selected = lstate.tied_rows.data();
      ForEachNull(ordered_result, rows, nullptr,
                  [&](idx_t i) { set_null(selected[i]); });
      if (last) {
        for (idx_t i = 0; i < rows; i++) {
          data[selected[i]] = ordered[i];
        }
        return;
      }
      for (idx_t i = 0; i < rows; i++) {
        const auto row = selected[i];
        data[row] = ordered[i];
        tied[row] &= equal[i];
        any_tied |= tied[row];
      }
      continue;
    }
    if (FlatVector::Validity(ordered_result).CanHaveNull()) {
      ForEachNull(ordered_result, count, tied_mask.data(), set_null);
    }
    for (idx_t row = 0; row < count; row++) {
      data[row] |= tied[row] & ordered[row];
    }
    if (last) {
      return;
    }
    for (idx_t row = 0; row < count; row++) {
      tied[row] &= equal[row];
      any_tied |= tied[row];
    }
  }
}

RowMask MatchRowComparison(DataChunk& args, ExpressionState& state) {
  const auto width = args.ColumnCount() / 2;
  D_ASSERT(width != 0);
  const auto count = args.size();
  auto& lstate = downCast<RowComparisonState>(
    *ExecuteFunctionState::GetFunctionState(state));
  auto& executor = *state.root.executor;
  RowMask holds(count, false);
  RowMask tied(count, true);
  for (idx_t pair = 0; pair < width && tied.Any(); pair++) {
    const bool is_last = pair + 1 == width;
    const bool on_all_rows = lstate.dense[pair];
    const auto rows =
      on_all_rows ? count : tied.Select(nullptr, &lstate.tied_rows, nullptr);
    const auto* sel = on_all_rows ? nullptr : &lstate.tied_rows;
    auto& left = args.data[pair];
    auto& right = args.data[width + pair];
    executor.ExecuteArgument(state, pair, sel, rows, left);
    executor.ExecuteArgument(state, width + pair, sel, rows, right);
    const auto match_tied = [&](ExpressionType comparison) {
      auto matches = VectorOperations::Match(comparison, left, right, rows);
      if (!on_all_rows) {
        return matches.Spread(tied);
      }
      matches &= tied;
      return matches;
    };
    holds |= match_tied(is_last ? lstate.type : lstate.strict);
    if (!is_last) {
      tied &= match_tied(ExpressionType::COMPARE_EQUAL);
    }
  }
  return holds;
}

std::unique_ptr<ParsedExpression> RowComparisonUnbind(
  FunctionUnbindInput& input) {
  const auto width = input.children.size() / 2;
  std::vector<std::unique_ptr<ParsedExpression>> left;
  std::vector<std::unique_ptr<ParsedExpression>> right;
  left.reserve(width);
  right.reserve(width);
  for (idx_t i = 0; i < input.children.size(); i++) {
    (i < width ? left : right).push_back(std::move(input.children[i]));
  }
  return std::make_unique<ComparisonExpression>(
    downCast<RowComparisonData>(*input.expression.BindInfo()).type,
    std::make_unique<FunctionExpression>("row", std::move(left)),
    std::make_unique<FunctionExpression>("row", std::move(right)));
}

std::string RowComparisonToString(FunctionToStringInput& input) {
  const auto width = input.children.size() / 2;
  const auto row = [&](idx_t first) {
    const auto begin = input.children.begin() + first;
    return absl::StrJoin(begin, begin + width, ", ", ToStringFormatter());
  };
  return absl::StrCat("(ROW(", row(0), ") ",
                      ExpressionTypeToOperator(
                        downCast<RowComparisonData>(*input.bind_data).type),
                      " ROW(", row(width), "))");
}

std::unique_ptr<FunctionData> RowComparisonBind(
  BindScalarFunctionInput& input) {
  throw BinderException("%s is for internal use only", RowCompareFun::Name);
}

void RowComparisonSerialize(Serializer& serializer,
                            const optional_ptr<FunctionData> bind_data,
                            const BoundScalarFunction& function) {
  serializer.WriteProperty(200, "comparison_type",
                           downCast<RowComparisonData>(*bind_data).type);
}

std::unique_ptr<FunctionData> RowComparisonDeserialize(
  Deserializer& deserializer, BoundScalarFunction& function) {
  return std::make_unique<RowComparisonData>(
    deserializer.ReadProperty<ExpressionType>(200, "comparison_type"));
}

ScalarFunction MakeRowComparison(std::vector<LogicalType> arguments) {
  ScalarFunction function(RowCompareFun::Name, std::move(arguments),
                          LogicalType::BOOLEAN, RowComparisonFunction,
                          RowComparisonBind);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  function.SetLazyArguments(true);
  function.SetMatchCallback(MatchRowComparison);
  function.SetInitStateCallback(RowComparisonState::Init);
  function.SetUnbindCallback(RowComparisonUnbind);
  function.SetToStringCallback(RowComparisonToString);
  function.SetSerializeCallback(RowComparisonSerialize);
  function.SetDeserializeCallback(RowComparisonDeserialize);
  return function;
}

}  // namespace

ScalarFunction RowCompareFun::GetFunction() {
  auto function = MakeRowComparison({});
  function.GetSignature().AddArgs("args", LogicalType::ANY);
  return function;
}

std::unique_ptr<Expression> RowComparison::Create(
  ExpressionType type, std::vector<std::unique_ptr<Expression>> left,
  std::vector<std::unique_ptr<Expression>> right) {
  D_ASSERT(!left.empty() && left.size() == right.size());
  if (type == ExpressionType::COMPARE_EQUAL ||
      type == ExpressionType::COMPARE_NOTEQUAL) {
    std::vector<std::unique_ptr<Expression>> comparisons;
    comparisons.reserve(left.size());
    for (idx_t i = 0; i < left.size(); i++) {
      comparisons.push_back(BoundComparisonExpression::Create(
        type, std::move(left[i]), std::move(right[i])));
    }
    if (comparisons.size() == 1) {
      return std::move(comparisons[0]);
    }
    auto conjunction = std::make_unique<BoundConjunctionExpression>(
      type == ExpressionType::COMPARE_EQUAL ? ExpressionType::CONJUNCTION_AND
                                            : ExpressionType::CONJUNCTION_OR);
    conjunction->GetChildrenMutable() = std::move(comparisons);
    return std::move(conjunction);
  }
  std::vector<LogicalType> arguments;
  std::vector<std::unique_ptr<Expression>> children;
  arguments.reserve(left.size() * 2);
  children.reserve(left.size() * 2);
  for (auto* side : {&left, &right}) {
    for (auto& child : *side) {
      arguments.push_back(child->GetReturnType());
      children.push_back(std::move(child));
    }
  }
  return std::make_unique<BoundFunctionExpression>(
    BoundScalarFunction(MakeRowComparison(std::move(arguments))),
    std::move(children), std::make_unique<RowComparisonData>(type));
}

}  // namespace duckdb
