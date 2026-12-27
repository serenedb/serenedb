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

#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

struct NullIfBindData final : public FunctionData {
  explicit NullIfBindData(std::unique_ptr<Expression> collation_p)
    : collation(std::move(collation_p)) {}

  std::unique_ptr<Expression> collation;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<NullIfBindData>(collation->Copy());
  }

  bool Equals(const FunctionData& other) const override {
    return collation->Equals(*downCast<NullIfBindData>(other).collation);
  }
};

struct NullIfLocalState final : public FunctionLocalState {
  NullIfLocalState(ExpressionState& state, const Expression& collation,
                   const LogicalType& type)
    : executor(state, collation) {
    input.InitializeEmpty({type});
    auto& collated_type = collation.GetReturnType();
    collated.Initialize(executor.GetAllocator(),
                        {collated_type, collated_type});
  }

  static std::unique_ptr<FunctionLocalState> Init(
    ExpressionState& state, const BoundFunctionExpression& expr,
    FunctionData* bind_data) {
    if (!bind_data) {
      return nullptr;
    }
    return std::make_unique<NullIfLocalState>(
      state, *downCast<NullIfBindData>(*bind_data).collation,
      expr.GetChildren()[0]->GetReturnType());
  }

  void Collate(const Vector& source, idx_t count, Vector& target) {
    input.data[0].Reference(source);
    input.SetChildCardinality(count);
    executor.ExecuteExpression(input, target);
  }

  ExpressionExecutor executor;
  DataChunk input;
  DataChunk collated;
};

std::unique_ptr<FunctionData> NullIfBind(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto compared_type =
    LogicalType::NormalizeType(BoundComparisonExpression::BindComparison(
      context, ExpressionBinder::GetExpressionReturnType(*arguments[0]),
      ExpressionBinder::GetExpressionReturnType(*arguments[1]),
      ExpressionType::COMPARE_EQUAL));
  bound_function.GetArguments()[0] = compared_type;
  bound_function.GetArguments()[1] = compared_type;
  bound_function.SetReturnType(compared_type);
  std::unique_ptr<Expression> collation =
    std::make_unique<BoundReferenceExpression>(compared_type, 0U);
  if (!ExpressionBinder::PushCollation(context, collation, compared_type,
                                       CollationType::EQUALITY_COLLATIONS)) {
    return nullptr;
  }
  return std::make_unique<NullIfBindData>(std::move(collation));
}

void OwnValidity(Vector& vector, idx_t count) {
  auto& validity = FlatVector::ValidityMutable(vector);
  validity.Copy(validity, count);
  switch (vector.GetType().InternalType()) {
    case PhysicalType::STRUCT:
      for (auto& child : StructVector::GetEntries(vector)) {
        OwnValidity(child, count);
      }
      break;
    case PhysicalType::ARRAY:
      OwnValidity(ArrayVector::GetChildMutable(vector),
                  count * ArrayType::GetSize(vector.GetType()));
      break;
    default:
      break;
  }
}

void NullIfFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto count = args.size();
  auto& value = args.data[0];
  std::reference_wrapper<const Vector> left = value;
  std::reference_wrapper<const Vector> right = args.data[1];
  auto local_state = ExecuteFunctionState::GetFunctionState(state);
  if (local_state) {
    auto& collation = downCast<NullIfLocalState>(*local_state);
    collation.collated.Reset();
    collation.Collate(args.data[0], count, collation.collated.data[0]);
    collation.Collate(args.data[1], count, collation.collated.data[1]);
    left = collation.collated.data[0];
    right = collation.collated.data[1];
  }
  const auto equal =
    VectorOperations::Match(ExpressionType::COMPARE_EQUAL, left, right, count);
  const auto equal_count = equal.Count();
  if (equal_count == 0) {
    result.Reference(value);
    return;
  }
  if (equal_count == count) {
    ConstantVector::SetNull(result, count_t(count));
    return;
  }
  value.Flatten();
  result.Slice(value, 0, count);
  OwnValidity(result, count);
  const auto physical_type = value.GetType().InternalType();
  if (physical_type == PhysicalType::STRUCT ||
      physical_type == PhysicalType::ARRAY) {
    SelectionVector rows(count);
    equal.Select(nullptr, &rows, nullptr);
    for (idx_t i = 0; i < equal_count; i++) {
      FlatVector::SetNull(result, rows.get_index(i), true);
    }
    return;
  }
  auto& validity = FlatVector::ValidityMutable(result);
  validity.EnsureWritable();
  for (idx_t word = 0; word * RowMask::WORD_ROWS < count; word++) {
    validity.GetData()[word] &= ~equal.data()[word];
  }
}

std::unique_ptr<BaseStatistics> NullIfStats(ClientContext& context,
                                            FunctionStatisticsInput& input) {
  auto stats = input.child_stats[0].ToUnique();
  stats->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  return stats;
}

}  // namespace

ScalarFunction NullIfFun::GetFunction() {
  ScalarFunction fun(NullIfFun::Name, {}, LogicalType::ANY, NullIfFunction,
                     NullIfBind, NullIfStats, NullIfLocalState::Init);
  fun.GetSignature().AddParameter("a", LogicalType::ANY);
  fun.GetSignature().AddParameter("b", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

}  // namespace duckdb
