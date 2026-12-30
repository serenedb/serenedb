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

#include "server/planner/expression/cast.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/operator/functions.hpp"
#include "server/function/scalar_function.hpp"
#include "server/function/search/ts_query.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/subquery_value.hpp"

namespace duckdb {

static BoundCastInfo BindCastScalarFunction(ClientContext& context,
                                            const LogicalType& source,
                                            const LogicalType& target) {
  GetCastFunctionInput input(context);
  return CastFunctionSet::Get().GetCastFunction(source, target, input);
}

static BoundCastInfo BindDefaultCastScalarFunction(const LogicalType& source,
                                                   const LogicalType& target) {
  CastFunctionSet cast_functions;
  GetCastFunctionInput input;
  return cast_functions.GetCastFunction(source, target, input);
}

//! Casts to UNION types must run even for constant NULL inputs (the union
//! member tag is set even for NULL values), and so must casts to a domain,
//! which may reject NULL, so we disable the executor's constant-NULL
//! short-circuit for those. For all other targets casts propagate NULLs
//! normally, and using default NULL handling keeps
//! Expression::PropagatesNullValues() accurate for the optimizer.
template<typename FUNC>
static void SetCastNullHandling(FUNC& function,
                                const LogicalType& target_type) {
  if (target_type.id() == LogicalTypeId::UNION || target_type.IsDomain()) {
    function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  }
}

//! Whether the cast can throw a runtime error - either because the types allow
//! for it, or because no cast exists between the types at all, in which case
//! the cast throws for every non-NULL value
static bool BoundCastCanThrow(const BoundCastInfo& bound_cast,
                              const LogicalType& source_type,
                              const LogicalType& target_type, bool try_cast) {
  if (bound_cast.IsNopCast()) {
    return false;  // The cast does not do anything
  }
  if (bound_cast.IsNullCast()) {
    // No cast exists between these types - it throws for every non-NULL value,
    // unless this is a try_cast
    return !try_cast;
  }
  return BoundCastExpression::CastCanThrow(source_type, target_type, try_cast);
}

template<typename FUNC>
static void SetCastProperties(FUNC& function, const BoundCastInfo& bound_cast,
                              const LogicalType& source_type,
                              const LogicalType& target_type, bool try_cast) {
  if (BoundCastCanThrow(bound_cast, source_type, target_type, try_cast)) {
    function.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
  }
  SetCastNullHandling(function, target_type);
  function.SetParallelUnsafe(bound_cast.IsParallelUnsafe());
}

struct CastFunctionData : public FunctionData {
  CastFunctionData(LogicalType source_type_p, LogicalType target_type_p,
                   BoundCastInfo bound_cast_p, bool try_cast_p,
                   bool is_default_cast_p)
    : source_type(std::move(source_type_p)),
      target_type(std::move(target_type_p)),
      bound_cast(std::move(bound_cast_p)),
      try_cast(try_cast_p),
      is_default_cast(is_default_cast_p) {}

  LogicalType source_type;
  LogicalType target_type;
  BoundCastInfo bound_cast;
  bool try_cast;
  bool is_default_cast;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<CastFunctionData>(
      source_type, target_type, bound_cast.Copy(), try_cast, is_default_cast);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<CastFunctionData>(other_p);
    return source_type == other.source_type &&
           target_type == other.target_type && try_cast == other.try_cast &&
           is_default_cast == other.is_default_cast &&
           bound_cast.Equals(other.bound_cast);
  }
};

void CastFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& cast_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& cast_data = downCast<CastFunctionData>(*cast_expr.BindInfo());
  auto lstate = ExecuteFunctionState::GetFunctionState(state);

  auto& source = args.data[0];
  idx_t count = args.size();

  // Constant inputs are handled by the generic function executor (cardinality
  // is reduced to 1). NULL handling is marked SPECIAL_HANDLING so that constant
  // NULL inputs still reach the cast (required for e.g. UNION targets).
  std::string error_message;
  auto error_ref = cast_data.try_cast ? &error_message : nullptr;
  CastParameters parameters(cast_data.bound_cast.GetCastData(), false,
                            error_ref, lstate);
  parameters.query_location = cast_expr.GetQueryLocation();
  if (state.HasContext()) {
    parameters.context = &state.GetContext();
  }
  const auto& child = BoundCastExpression::Child(cast_expr);
  parameters.source_name = child.GetAlias();
  parameters.source_location = child.GetQueryLocation();
  if (!cast_data.bound_cast.Cast(source, result, count, parameters) &&
      !cast_data.try_cast) {
    throw InternalException("Casting %s to %s failed without an error",
                            cast_data.source_type.ToString(),
                            cast_data.target_type.ToString());
  }
}

static std::unique_ptr<FunctionLocalState> CastInitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  auto& cast_data = downCast<CastFunctionData>(*bind_data);
  if (!cast_data.bound_cast.HasInitLocalState()) {
    return nullptr;
  }
  auto context_ptr = state.root.executor->HasContext()
                       ? &state.root.executor->GetContext()
                       : nullptr;
  CastLocalStateParameters parameters(context_ptr,
                                      cast_data.bound_cast.GetCastData());
  parameters.scope = expr.Scope().get();
  return cast_data.bound_cast.InitLocalState(parameters);
}

static std::unique_ptr<FunctionData> BindCastFun(
  BindScalarFunctionInput& input) {
  throw InvalidInputException("Cast function cannot be called directly");
}

static std::unique_ptr<BaseStatistics> CastPropagateStatistics(
  ClientContext& context, FunctionStatisticsInput& input) {
  D_ASSERT(input.child_stats.size() == 1);
  return BoundCastExpression::PropagateStatistics(
    input.expr, input.child_stats[0], context);
}

static std::string CastToString(FunctionToStringInput& input) {
  auto& cast_data = downCast<CastFunctionData>(*input.bind_data);
  return absl::StrCat(cast_data.try_cast ? "TRY_CAST(" : "CAST(",
                      input.GetChild(0).GetName().GetIdentifierName(), " AS ",
                      cast_data.target_type.ToString(), ")");
}

static ExpressionType CastGetExpressionType(FunctionToStringInput& input) {
  return ExpressionType::OPERATOR_CAST;
}

static void CastFunctionSerialize(Serializer& serializer,
                                  const optional_ptr<FunctionData> bind_data_p,
                                  const BoundScalarFunction& function) {
  auto& bind_data = downCast<CastFunctionData>(*bind_data_p);
  serializer.WriteProperty(100, "try_cast", bind_data.try_cast);
  serializer.WriteProperty(101, "is_default_cast", bind_data.is_default_cast);
}

static std::unique_ptr<FunctionData> CastFunctionDeserialize(
  Deserializer& deserializer, BoundScalarFunction& function) {
  auto try_cast = deserializer.ReadProperty<bool>(100, "try_cast");
  auto is_default_cast =
    deserializer.ReadPropertyWithDefault<bool>(101, "is_default_cast");
  auto& context = deserializer.Get<ClientContext&>();
  // the target type is the return type of the function (set by the function
  // serializer)
  auto target_type = deserializer.Get<const LogicalType&>();
  auto source_type = function.GetArguments()[0];
  auto bound_cast =
    is_default_cast ? BindDefaultCastScalarFunction(source_type, target_type)
                    : BindCastScalarFunction(context, source_type, target_type);
  SetCastProperties(function, bound_cast, source_type, target_type, try_cast);
  return std::make_unique<CastFunctionData>(
    source_type, target_type, std::move(bound_cast), try_cast, is_default_cast);
}

ScalarFunction CastFun::GetFunction() {
  ScalarFunction cast_fun("__cast", {}, LogicalType::ANY, CastFunction,
                          BindCastFun);
  cast_fun.GetSignature().AddParameter("value", LogicalType::ANY);
  cast_fun.SetToStringCallback(CastToString);
  cast_fun.SetGetExpressionTypeCallback(CastGetExpressionType);
  cast_fun.SetSerializeCallback(CastFunctionSerialize);
  cast_fun.SetDeserializeCallback(CastFunctionDeserialize);
  cast_fun.SetInitStateCallback(CastInitLocalState);
  cast_fun.SetStatisticsCallback(CastPropagateStatistics);
  return cast_fun;
}

//===--------------------------------------------------------------------===//
// BoundCastExpression
//===--------------------------------------------------------------------===//
static std::unique_ptr<Expression> CreateCastExpression(
  std::unique_ptr<Expression> child, const LogicalType& target_type,
  BoundCastInfo bound_cast, bool try_cast, bool is_default_cast) {
  auto source_type = child->GetReturnType();
  auto query_location = child->GetQueryLocation();

  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(child));

  auto scalar_function = CastFun::GetFunction();
  scalar_function.SetReturnType(target_type);
  SetCastProperties(scalar_function, bound_cast, source_type, target_type,
                    try_cast);
  auto function_data = std::make_unique<CastFunctionData>(
    source_type, target_type, std::move(bound_cast), try_cast, is_default_cast);

  BoundScalarFunction bound_function(scalar_function);
  bound_function.GetArguments() = {source_type};

  auto result = std::make_unique<BoundFunctionExpression>(
    std::move(bound_function), std::move(children), std::move(function_data),
    true);
  result->SetQueryLocation(query_location);
  return std::move(result);
}

std::unique_ptr<Expression> BoundCastExpression::Create(
  std::unique_ptr<Expression> child, const LogicalType& target_type,
  BoundCastInfo bound_cast, bool try_cast) {
  return CreateCastExpression(std::move(child), target_type,
                              std::move(bound_cast), try_cast, false);
}

std::unique_ptr<Expression> BoundCastExpression::CreateDefault(
  std::unique_ptr<Expression> child, const LogicalType& target_type,
  BoundCastInfo bound_cast, bool try_cast) {
  return CreateCastExpression(std::move(child), target_type,
                              std::move(bound_cast), try_cast, true);
}

bool BoundCastExpression::IsCast(const Expression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
      expr.GetExpressionType() != ExpressionType::OPERATOR_CAST) {
    return false;
  }
  auto& cast = downCast<BoundFunctionExpression>(expr);
  return !cast.GetReturnType().IsDomain() || !cast.BindInfo() ||
         IsDefaultCast(cast);
}

static bool AnnotatesPredicate(const Expression& expr) {
  return BoundCastExpression::IsCast(expr) &&
         sdb::connector::AnnotatesPredicate(BoundCastExpression::GetBoundCast(
           downCast<BoundFunctionExpression>(expr)));
}

bool BoundCastExpression::CanThrowBesidesAnnotations(const Expression& expr) {
  return !SubqueryValue::IsValue(expr) &&
         ((expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
           downCast<BoundFunctionExpression>(expr).NodeCanThrow() &&
           !AnnotatesPredicate(expr)) ||
          ExpressionIterator::AnyChild(expr, CanThrowBesidesAnnotations));
}

const Expression& BoundCastExpression::Child(
  const BoundFunctionExpression& cast_expr) {
  return *cast_expr.GetChildren()[0];
}

std::unique_ptr<Expression>& BoundCastExpression::ChildMutable(
  BoundFunctionExpression& cast_expr) {
  return cast_expr.GetChildrenMutable()[0];
}

const LogicalType& BoundCastExpression::TargetType(
  const BoundFunctionExpression& cast_expr) {
  return cast_expr.GetReturnType();
}

LogicalType BoundCastExpression::SourceType(
  const BoundFunctionExpression& cast_expr) {
  return Child(cast_expr).GetReturnType();
}

bool BoundCastExpression::IsTryCast(const BoundFunctionExpression& cast_expr) {
  return downCast<CastFunctionData>(*cast_expr.BindInfo()).try_cast;
}

bool BoundCastExpression::HasValidBindData(
  const BoundFunctionExpression& cast_expr) {
  if (cast_expr.GetChildren().size() != 1 || !cast_expr.GetChildren()[0] ||
      !cast_expr.BindInfo()) {
    return false;
  }
  auto& data = downCast<CastFunctionData>(*cast_expr.BindInfo());
  return data.source_type == cast_expr.GetChildren()[0]->GetReturnType() &&
         data.target_type == cast_expr.GetReturnType();
}

bool BoundCastExpression::IsDefaultCast(
  const BoundFunctionExpression& cast_expr) {
  return downCast<CastFunctionData>(*cast_expr.BindInfo()).is_default_cast;
}

const BoundCastInfo& BoundCastExpression::GetBoundCast(
  const BoundFunctionExpression& cast_expr) {
  return downCast<CastFunctionData>(*cast_expr.BindInfo()).bound_cast;
}

BoundCastInfo& BoundCastExpression::GetBoundCastMutable(
  BoundFunctionExpression& cast_expr) {
  return downCast<CastFunctionData>(*cast_expr.BindInfoMutable()).bound_cast;
}

std::unique_ptr<BaseStatistics> BoundCastExpression::PropagateStatistics(
  BoundFunctionExpression& cast_expr, const BaseStatistics& child_stats,
  optional_ptr<ClientContext> context) {
  if (!child_stats.CanHaveNoNull() &&
      cast_expr.Function().GetNullHandling() ==
        FunctionNullHandling::DEFAULT_NULL_HANDLING) {
    return BaseStatistics::FromConstant(Value(cast_expr.GetReturnType()))
      .ToUnique();
  }
  auto& cast_data = downCast<CastFunctionData>(*cast_expr.BindInfoMutable());
  auto result = cast_data.bound_cast.PropagateStatistics(
    cast_data.source_type, cast_data.target_type, child_stats, context);
  if (cast_data.try_cast && result) {
    result->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }
  return result;
}

}  // namespace duckdb
