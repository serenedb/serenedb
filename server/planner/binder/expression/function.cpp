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

#include "server/parser/expression/function.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <ranges>
#include <span>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/builtin.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/definition/print.hpp"
#include "server/catalog/kind.hpp"
#include "server/function/binder.hpp"
#include "server/function/overloads.hpp"
#include "server/parser/expression/cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/expression/subquery.hpp"
#include "server/parser/expression/type.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/case.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/lambda.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/routine.hpp"
#include "server/planner/sort_order.hpp"
#include "server/planner/stored_definition.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {
namespace {

using sdb::catalog::FunctionDefinition;
using sdb::catalog::Kind;
using sdb::catalog::Object;
using sdb::catalog::TypeDefinition;

IRS_NO_INLINE void NoteOrder(const ClientContext& context,
                             DefinitionRecorder& recorder,
                             const FunctionExpression& function,
                             const Object& called) {
  static constexpr std::string_view kSorts[] = {
    "array_grade_up", "array_sort", "grade_up", "list_grade_up", "list_sort"};
  const auto& arguments = function.GetArguments();
  if (function.node == 0 || called.header.kind != Kind::ScalarFunction ||
      arguments.empty() || arguments.size() > 2 ||
      !absl::c_linear_search(kSorts, called.header.name)) {
    return;
  }
  auto order = OrderType::ORDER_DEFAULT;
  if (arguments.size() == 2) {
    const auto& written = arguments[1].GetExpression();
    if (written.GetExpressionClass() != ExpressionClass::CONSTANT) {
      return;
    }
    order = EnumFromString<OrderType>(absl::AsciiStrToUpper(
      downCast<ConstantExpression>(written).GetLiteral().text));
  }
  order = ResolveOrder(context, order);
  const auto nulls =
    ResolveNullOrder(context, order, OrderByNullType::ORDER_DEFAULT);
  std::vector<std::unique_ptr<ParsedExpression>> rest;
  if (arguments.size() == 1) {
    rest.push_back(ConstantExpression::String(
      order == OrderType::ASCENDING ? "ASC" : "DESC"));
  }
  rest.push_back(ConstantExpression::String(
    nulls == OrderByNullType::NULLS_FIRST ? "NULLS FIRST" : "NULLS LAST"));
  recorder.Arguments(function.node, std::move(rest));
}

LogicalType WithRoomForManySteps(const LogicalType& type) {
  constexpr uint8_t kDigitsOfSteps = 8;
  constexpr uint8_t kSumIsInt64 = Decimal::MAX_WIDTH_INT64 - 1;
  return TypeVisitor::VisitReplace(type, [](const LogicalType& child) {
    if (child.id() != LogicalTypeId::DECIMAL) {
      return child;
    }
    const auto needed = DecimalType::GetWidth(child) + kDigitsOfSteps;
    return LogicalType::DECIMAL(
      needed <= kSumIsInt64 ? kSumIsInt64 : Decimal::MAX_WIDTH_DECIMAL,
      DecimalType::GetScale(child));
  });
}

class ListReduceBindLambdaContext final : public BindLambdaContext {
 public:
  explicit ListReduceBindLambdaContext(LogicalType accumulator_type)
    : accumulator_type(std::move(accumulator_type)) {}

  const LogicalType accumulator_type;
};

LogicalType ListReduceBindLambdaOverride(
  ClientContext& context, std::span<const LogicalType> function_child_types,
  const idx_t parameter_idx,
  optional_ptr<BindLambdaContext> bind_lambda_context) {
  D_ASSERT(bind_lambda_context);
  auto bind_context =
    downCast<ListReduceBindLambdaContext>(*bind_lambda_context);

  auto list_child_type = function_child_types[0];
  if (list_child_type.id() != LogicalTypeId::SQLNULL &&
      list_child_type.id() != LogicalTypeId::UNKNOWN) {
    if (list_child_type.id() == LogicalTypeId::ARRAY) {
      list_child_type = ArrayType::GetChildType(list_child_type);
    } else if (list_child_type.id() == LogicalTypeId::LIST) {
      list_child_type = ListType::GetChildType(list_child_type);
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("The first argument must be a list or array type"));
    }
  }
  switch (parameter_idx) {
    case 0:
      return bind_context.accumulator_type;
    case 1:
      return list_child_type;
    case 2:
      return LogicalType::BIGINT;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(
          "This lambda function only supports up to three lambda parameters!"));
  }
}

using bind_lambda_expression_t = std::function<BindResult(
  LambdaExpression&, idx_t, const std::vector<LogicalType>&,
  optional_ptr<bind_lambda_function_t>, optional_ptr<BindLambdaContext>)>;

struct ListReduceRebindResult {
  bool did_rebind = false;
  bool override_has_accumulator_type = false;
  std::vector<LogicalType> capture_child_types;
  bind_lambda_function_t override_bind_lambda = nullptr;
  std::unique_ptr<BindLambdaContext> override_bind_lambda_context;
};

ListReduceRebindResult MaybeRebindListReduceLambda(
  ClientContext& context, idx_t depth,
  const std::vector<LogicalType>& function_child_types,
  bind_lambda_function_t bind_lambda_function, BindResult& bind_lambda_result,
  const bind_lambda_expression_t& bind_lambda_expression,
  optional_ptr<BindLambdaContext> bind_lambda_context,
  const std::unique_ptr<ParsedExpression>& lambda_expr_copy) {
  ListReduceRebindResult result;
  result.capture_child_types = function_child_types;

  const bool has_initial = function_child_types.size() == 3;
  auto& bound_lambda_expr =
    downCast<BoundLambdaExpression>(*bind_lambda_result.expression);
  const auto& lambda_return_type =
    bound_lambda_expr.LambdaExpr()->GetReturnType();

  auto list_child_type = function_child_types[0];
  if (list_child_type.id() != LogicalTypeId::SQLNULL &&
      list_child_type.id() != LogicalTypeId::UNKNOWN) {
    if (list_child_type.id() == LogicalTypeId::ARRAY) {
      list_child_type = ArrayType::GetChildType(list_child_type);
    } else if (list_child_type.id() == LogicalTypeId::LIST) {
      list_child_type = ListType::GetChildType(list_child_type);
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("The first argument must be a list or array type"));
    }
  }

  LogicalType accumulator_type;
  if (has_initial) {
    const auto& initial_type = function_child_types[2];
    if (!LogicalType::TryGetMaxLogicalType(
          context, initial_type, lambda_return_type, accumulator_type)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("No common super type between initial value type ",
                initial_type.ToString(), " and lambda return type ",
                lambda_return_type.ToString()));
    }
  } else {
    if (!LogicalType::TryGetMaxLogicalType(
          context, list_child_type, lambda_return_type, accumulator_type)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("No common super type between list element type ",
                list_child_type.ToString(), " and lambda return type ",
                lambda_return_type.ToString()));
    }
  }

  const auto& first_type =
    has_initial ? function_child_types[2] : list_child_type;
  if (accumulator_type != first_type) {
    accumulator_type = WithRoomForManySteps(accumulator_type);
  }

  if (has_initial) {
    D_ASSERT(lambda_expr_copy);
    auto rebind_child_types = function_child_types;
    rebind_child_types[2] = accumulator_type;

    if (accumulator_type != function_child_types[2]) {
      auto& lambda_expr_rebind = downCast<LambdaExpression>(*lambda_expr_copy);
      bind_lambda_result =
        bind_lambda_expression(lambda_expr_rebind, depth, rebind_child_types,
                               &bind_lambda_function, bind_lambda_context);
      if (bind_lambda_result.HasError()) {
        irs::ThrowSqlError(std::move(*bind_lambda_result.error));
      }
    }

    result.did_rebind = true;
    result.capture_child_types = std::move(rebind_child_types);
  } else if (accumulator_type != list_child_type) {
    if (!lambda_expr_copy) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("list_reduce lambda copy is missing for rebind"));
    }
    auto& lambda_expr_rebind = downCast<LambdaExpression>(*lambda_expr_copy);
    result.override_bind_lambda = &ListReduceBindLambdaOverride;
    result.override_bind_lambda_context =
      std::make_unique<ListReduceBindLambdaContext>(accumulator_type);
    bind_lambda_result = bind_lambda_expression(
      lambda_expr_rebind, depth, function_child_types,
      &result.override_bind_lambda, *result.override_bind_lambda_context);
    if (bind_lambda_result.HasError()) {
      irs::ThrowSqlError(std::move(*bind_lambda_result.error));
    }
    result.did_rebind = true;
  }

  auto& bound_lambda =
    downCast<BoundLambdaExpression>(*bind_lambda_result.expression);
  if (bound_lambda.LambdaExpr()->GetReturnType() != accumulator_type) {
    bound_lambda.SetLambdaExpr(BoundCastExpression::AddCastToType(
      context, bound_lambda.LambdaExpr()->Copy(), accumulator_type));
  }
  return result;
}

bool IsListLiteral(const ParsedExpression& expr) {
  if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
    return false;
  }
  auto& function = downCast<FunctionExpression>(expr);
  return !function.IsOperator() && function.GetQualifiedName().schema.empty() &&
         function.FunctionName() == "list_value";
}

bool IsLambdaArgument(const FunctionArgument& argument) {
  return ExpressionBinder::HoldsLambda(argument.GetExpression());
}

optional_idx ParameterIndex(const FunctionSignature& signature,
                            const FunctionArgument& argument, idx_t position) {
  if (argument.HasName()) {
    return signature.GetParameterIndexByName(argument.GetName());
  }
  return position < signature.GetPositionalParameterCount()
           ? optional_idx(position)
           : optional_idx();
}

bool TakesOnlyLambda(const ScalarFunctionSet& functions,
                     const FunctionArgument& argument, idx_t position) {
  bool takes_lambda = false;
  for (auto& overload : functions.functions) {
    auto& signature = overload->GetSignature();
    const auto index = ParameterIndex(signature, argument, position);
    if (!index.IsValid()) {
      continue;
    }
    if (signature.GetParameter(index.GetIndex()).GetType().id() !=
        LogicalTypeId::LAMBDA) {
      return false;
    }
    takes_lambda = true;
  }
  return takes_lambda;
}

void RejectArrowLambdas(const FunctionExpression& function,
                        const ScalarFunctionSet& functions) {
  auto& args = function.GetArguments();
  for (idx_t i = 0; i < args.size(); i++) {
    if (TakesOnlyLambda(functions, args[i], i)) {
      ExpressionBinder::RejectArrowLambda(args[i].GetExpression(), false);
    }
  }
}

bool ReadsAsParameterNames(const ParsedExpression& expr, bool takes_value) {
  if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
    auto& name = downCast<ColumnRefExpression>(expr);
    return !takes_value ||
           !(name.IsQualified() || name.MacroParameter().IsValid());
  }
  if (expr.GetExpressionClass() != ExpressionClass::FUNCTION ||
      downCast<FunctionExpression>(expr).FunctionName() != "row") {
    return false;
  }
  auto& names = downCast<FunctionExpression>(expr).GetArguments();
  return !takes_value ||
         (!names.empty() &&
          absl::c_all_of(names, [](const FunctionArgument& name) {
            return ReadsAsParameterNames(name.GetExpression(), true);
          }));
}

//! Whether the call passes a lambda, or a list literal holding one, where an
//! overload of the function takes a lambda source, at the parameter's position
//! or by its name, and no overload that takes a lambda there can take the call
//! by its positions and names
IRS_NO_INLINE bool TakesLambdaSource(const FunctionExpression& function,
                                     const ScalarFunctionSet& functions) {
  auto& args = function.GetArguments();
  if (absl::c_none_of(args, IsLambdaArgument)) {
    return false;
  }
  const LogicalType unknown{LogicalTypeId::UNKNOWN};
  ArgumentTypes types;
  types.reserve(args.size());
  for (auto& arg : args) {
    types.push_back({.name = arg.GetName(), .type = &unknown});
  }
  const auto& source_type = FunctionSignature::LambdaSourceType();
  bool source = false;
  for (idx_t i = 0; i < args.size(); i++) {
    if (!IsLambdaArgument(args[i])) {
      continue;
    }
    for (auto& overload : functions.functions) {
      auto& signature = overload->GetSignature();
      const auto index = ParameterIndex(signature, args[i], i);
      if (!index.IsValid()) {
        continue;
      }
      auto& type = signature.GetParameter(index.GetIndex()).GetType();
      if (type == source_type) {
        source = true;
      } else if (type.id() == LogicalTypeId::LAMBDA &&
                 OverloadCost(signature, types) != kNoMatch) {
        return false;
      }
    }
  }
  return source;
}

const ScalarFunctionSet& ScalarsOf(const Object& function) {
  return function.As<sdb::catalog::ScalarFunctionDefinition>().functions;
}

bool TakesArgument(const FoundFunctions& found,
                   const ParsedExpression& argument) {
  if (!found.function || !found.routines.empty() ||
      found.function->header.kind != Kind::ScalarFunction) {
    return static_cast<bool>(found);
  }
  if (argument.GetExpressionClass() == ExpressionClass::CONSTANT) {
    const auto& literal = downCast<ConstantExpression>(argument).GetLiteral();
    if (literal.IsNull() || literal.kind == LiteralKind::STRING) {
      return false;
    }
  }
  return absl::c_any_of(
    ScalarsOf(*found.function).functions, [](const auto& overload) {
      const auto& signature = overload->GetSignature();
      return signature.IsVariadic() || signature.GetParameterCount() == 1;
    });
}

idx_t LowestCost(const Object& builtin, std::span<const ArgumentType> types) {
  return irs::Resolve<sdb::catalog::BuiltinFunctionAxis>(
    builtin.header.kind, [&]<typename D> {
      auto lowest = kNoMatch;
      for (const auto& overload : builtin.As<D>().functions.functions) {
        lowest =
          std::min(lowest, OverloadCost(overload->GetSignature(), types));
      }
      return lowest;
    });
}

auto GivenArguments(const FunctionExpression& function,
                    std::span<const LogicalType> types) {
  auto given = ArgumentTypesOf(types);
  const auto& arguments = function.GetArguments();
  for (idx_t i = 0; i < arguments.size(); i++) {
    given[i].name = arguments[i].GetName();
  }
  return given;
}

std::string SourceOf(Binder& binder, const ParsedExpression& lambda) {
  const auto tree = lambda.Copy();
  ReferToTypes(binder, *tree);
  if (auto recorder = binder.GetRecorder()) {
    ParsedExpressionIterator::VisitExpression<FunctionExpression>(
      *tree, [&](const FunctionExpression& call) {
        if (const auto* builtin = FindBuiltinCall(call)) {
          recorder->Found(call.node, *builtin);
        }
      });
  }
  return sdb::catalog::Printer{binder.View(), 0}.Expression(*tree);
}

}  // namespace

void ExpressionBinder::RejectArrowLambda(const ParsedExpression& expr,
                                         bool takes_value) {
  if (expr.GetExpressionType() == ExpressionType::ARROW &&
      ReadsAsParameterNames(
        *downCast<OperatorExpression>(expr).GetChildren().front(),
        takes_value)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("\"->\" is the JSON operator, not a lambda"),
                    ERR_HINT(LAMBDA_SYNTAX_HINT),
                    CURSOR_POS(expr.GetQueryLocation()));
  }
  if (expr.GetExpressionClass() != ExpressionClass::LAMBDA) {
    ParsedExpressionIterator::EnumerateChildren(
      expr, [&](const ParsedExpression& child) {
        RejectArrowLambda(child, takes_value);
      });
  }
}

bool ExpressionBinder::HoldsLambda(const ParsedExpression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::LAMBDA) {
    return true;
  }
  if (!IsListLiteral(expr)) {
    return false;
  }
  for (auto& element : downCast<FunctionExpression>(expr).GetArguments()) {
    if (HoldsLambda(element.GetExpression())) {
      return true;
    }
  }
  return false;
}

std::unique_ptr<Expression> ExpressionBinder::BindLambdaSource(
  std::unique_ptr<ParsedExpression>& expr, idx_t depth,
  std::unique_ptr<irs::pg::SqlErrorData>& error) {
  if (expr->GetExpressionClass() == ExpressionClass::LAMBDA) {
    return std::make_unique<BoundConstantExpression>(
      Value(SourceOf(binder, *expr))
        .WithType(FunctionSignature::LambdaSourceType()));
  }
  auto& list = downCast<FunctionExpression>(*expr);
  std::vector<std::unique_ptr<Expression>> elements;
  for (auto& element : list.GetArgumentsMutable()) {
    auto& child = element.GetExpressionMutable();
    elements.push_back(HoldsLambda(*child)
                         ? BindLambdaSource(child, depth, error)
                         : BindChild(child, depth, error));
    if (!elements.back()) {
      return nullptr;
    }
  }
  return FunctionBinder{binder}.BindScalarFunction("list_value",
                                                   std::move(elements));
}

bool ExpressionBinder::IsCastToType(const FunctionExpression& call,
                                    const FoundFunctions& found) {
  const auto& arguments = call.GetArguments();
  if (arguments.size() != 1 || arguments.front().HasName() ||
      call.IsOperator() || call.Distinct() || call.Filter() ||
      !call.OrderBy()->orders.empty() ||
      TakesArgument(found, arguments.front().GetExpression())) {
    return false;
  }
  const auto found_type =
    binder.GetLookup().FindType({.name = call.GetQualifiedName()});
  if (!found_type || !sdb::catalog::IsBuiltin(found_type.object->header.oid)) {
    return false;
  }
  const auto& type = found_type.object->As<TypeDefinition>().type;
  return type.IsNamed() || !type.IsNested();
}

FoundFunctions ExpressionBinder::FindFunctions(FunctionExpression& function) {
  ColumnQualifier qualifier(binder, lambda_bindings);
  auto found = qualifier.QualifyFunction(function);
  if (IsCastToType(function, found)) {
    return {};
  }
  if (!found) {
    binder.GetLookup().GetFunctions({.name = function.GetQualifiedName(),
                                     .location = function.GetQueryLocation()},
                                    WrittenArguments{function.GetArguments()});
  }
  return found;
}

std::optional<std::vector<LogicalType>> ExpressionBinder::ArgumentTypes(
  const FunctionExpression& function, idx_t depth) {
  const auto& arguments = function.GetArguments();
  std::vector<LogicalType> types;
  types.reserve(arguments.size());
  ExpressionBinder probe(binder, context);
  probe.lambda_bindings = lambda_bindings;
  for (auto& argument : arguments) {
    auto copy = argument.GetExpression().Copy();
    const auto correlated_columns = binder.correlated_columns;
    auto bound = probe.BindMacroArgumentType(copy, depth + 1);
    binder.correlated_columns = correlated_columns;
    if (bound.HasError()) {
      return std::nullopt;
    }
    types.push_back(GetExpressionReturnType(*bound.expression));
  }
  return types;
}

bool ExpressionBinder::CallsAggregate(const FunctionExpression& function,
                                      const FoundFunctions& found,
                                      idx_t depth) {
  if (function.Distinct() || function.Filter() ||
      !function.OrderBy()->orders.empty()) {
    return true;
  }
  auto types = ArgumentTypes(function, depth);
  if (!types) {
    return true;
  }
  for (auto& type : *types) {
    if (type.id() == LogicalTypeId::SQLNULL) {
      type = LogicalType::UNKNOWN;
    }
  }
  const auto given = GivenArguments(function, *types);
  const auto shared = SharedType(given);
  const auto costs = [&](std::span<const ArgumentType> arguments) {
    return std::pair{LowestCost(*found.aggregate_beside, arguments),
                     LowestCost(*found.function, arguments)};
  };
  auto [aggregate, scalar] = costs(AssumeType(given, shared));
  if (aggregate == kNoMatch && scalar == kNoMatch) {
    std::tie(aggregate, scalar) = costs(given);
  }
  return aggregate <= scalar;
}

std::span<const Object* const> ExpressionBinder::RoutinesToCall(
  const FunctionExpression& function, const FoundFunctions& found,
  const Object* builtin, idx_t depth) {
  const auto& routines = found.routines;
  if (!builtin || routines.empty()) {
    return routines;
  }
  const auto otherwise = found.BeforeBuiltin();
  const auto types = ArgumentTypes(function, depth);
  if (!types) {
    return otherwise;
  }
  const WrittenArguments written{function.GetArguments()};
  const auto routine_cost = CostOf(routines, written, *types);
  if (!routine_cost.IsValid()) {
    return {};
  }
  const auto builtin_cost =
    LowestCost(*builtin, GivenArguments(function, *types));
  const auto beside = absl::c_find_if(otherwise, [&](const Object* routine) {
    return routine->header.parent == builtin->header.parent;
  });
  const bool takes_call =
    routine_cost.GetIndex() < builtin_cost ||
    KeepsCall(CostOf({otherwise.begin(), beside}, written, *types),
              builtin_cost);
  return takes_call ? std::span<const Object* const>{routines}
                    : std::span<const Object* const>{};
}

bool ExpressionBinder::CallReturnsSet(const FunctionExpression& function,
                                      std::span<const Object* const> routines,
                                      idx_t depth) {
  const auto returns_set = [](const Object* routine) {
    return ReturnsSet(routine->As<FunctionDefinition>());
  };
  if (absl::c_none_of(routines, returns_set)) {
    return false;
  }
  if (absl::c_all_of(routines, returns_set)) {
    return true;
  }
  auto copy = function.Copy();
  const auto call =
    ChooseRoutine(binder, routines, downCast<FunctionExpression>(*copy), depth,
                  {.lambda_bindings = lambda_bindings});
  return returns_set(call.function);
}

void ExpressionBinder::ThrowNoModifiers(const sdb::catalog::Header& function,
                                        QueryLocation location) {
  const std::string_view kind =
    function.kind == Kind::ScalarFunction  ? "Scalar Function"
    : function.kind == Kind::TableFunction ? "Table Function"
                                           : "Macro Function";
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                  ERR_MSG("Function \"", function.name, "\" is a ", kind,
                          ". \"DISTINCT\", \"FILTER\", and \"ORDER BY\" are "
                          "only applicable to window and aggregate "
                          "functions."),
                  CURSOR_POS(location));
}

//! Runs `fun` with the select-list set-returning rewrite disabled, so a nested
//! generate_series resolves to its scalar LIST-returning overload instead of
//! being expanded into rows. Ordinary expression nesting (`generate_series(1,3)
//! + 1`, `abs(generate_series(1,3))`) is unaffected -- PostgreSQL expands
//! those.
template<typename FUN>
static BindResult BindWithoutSetReturningExpansionImpl(ExpressionBinder& binder,
                                                       FUN&& fun) {
  binder.function_arg_level++;
  absl::Cleanup restore = [&] { binder.function_arg_level--; };
  return fun();
}

std::unique_ptr<ParsedExpression> ExpressionBinder::RowsOfCall(
  const FunctionExpression& call, idx_t depth) {
  auto function = call.Copy();
  for (auto& argument :
       downCast<FunctionExpression>(*function).GetArgumentsMutable()) {
    auto& expression = argument.GetExpressionMutable();
    MacroArgumentScan scan;
    ScanMacroArgument(*expression, scan);
    const bool of_caller =
      scan.is_volatile || !scan.lambda_body || !scan.names.empty();
    if (!of_caller || scan.blocked || scan.set_returning) {
      continue;
    }
    if (scan.subquery) {
      LiftCallerExpressions(expression, depth);
    } else {
      BindInCaller(expression, depth);
    }
  }
  const Identifier alias("0_rows");
  auto rows = std::make_unique<TableFunctionRef>();
  rows->function = std::move(function);
  rows->alias = alias;
  rows->in_select_list = true;
  std::vector<std::unique_ptr<ParsedExpression>> values;
  values.push_back(std::make_unique<ColumnRefExpression>(alias));
  auto result = SubqueryExpression::Scalar(SelectNode::Of(
    FunctionExpression::Builtin("list", std::move(values), Kind::Aggregate),
    std::move(rows)));
  result->SetPerCall();
  return result;
}

std::unique_ptr<ParsedExpression> ExpressionBinder::PresenceOf(
  const FunctionExpression& row) {
  const auto name = TableOfRow(row);
  if (name.empty()) {
    return nullptr;
  }
  const auto table = binder.bind_context.FindNearest(QualifiedNameView{name});
  if (!table.only || !table.only->IsNullExtended()) {
    return nullptr;
  }
  for (idx_t scope = 0; scope < ScopeCount(); scope++) {
    if (auto& owner = ScopeAt(scope); &owner.binder == table.binder) {
      return owner.binder.bind_context.PresenceOf(*table.only, &owner);
    }
  }
  return nullptr;
}

IRS_NO_INLINE void ExpressionBinder::OnlyWherePresent(
  BindResult& row, std::unique_ptr<ParsedExpression> presence, idx_t depth) {
  if (row.HasError()) {
    return;
  }
  std::unique_ptr<irs::pg::SqlErrorData> error;
  auto is_there = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_IS_NOT_NULL, BindChild(presence, depth, error));
  if (error) {
    row = BindResult(std::move(error));
    return;
  }
  auto missing = std::make_unique<BoundConstantExpression>(
    Value(row.expression->GetReturnType()));
  row = BindResult(std::make_unique<BoundCaseExpression>(
    std::move(is_there), std::move(row.expression), std::move(missing)));
}

IRS_NO_INLINE BindResult ExpressionBinder::BindOverLambdaSource(
  FunctionExpression& function, const Object& func, idx_t depth) {
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments;
  std::unique_ptr<irs::pg::SqlErrorData> error;
  for (auto& arg : function.GetArgumentsMutable()) {
    auto child = IsLambdaArgument(arg)
                   ? BindLambdaSource(arg.GetExpressionMutable(), depth, error)
                   : BindChild(arg.GetExpressionMutable(), depth, error);
    if (!child) {
      return BindResult(std::move(error));
    }
    if (!arg.GetName().empty()) {
      child->SetAlias(arg.GetName());
    }
    arguments.emplace_back(arg.GetName(), std::move(child));
  }
  return BindCall(func, std::move(arguments), function.IsOperator(),
                  function.GetQueryLocation());
}

BindResult ExpressionBinder::BindExpression(
  FunctionExpression& function, idx_t depth,
  std::unique_ptr<ParsedExpression>& expr_ptr) {
  const auto texts = binder.TextsOfCall();
  auto found = FindFunctions(function);
  if (!found) {
    auto type = std::make_unique<TypeExpression>(
      function.GetQualifiedName(),
      std::vector<std::unique_ptr<ParsedExpression>>{});
    type->node = function.node;
    type->SetQueryLocation(function.GetQueryLocation());
    expr_ptr = std::make_unique<CastExpression>(
      std::move(type),
      std::move(function.GetArgumentsMutable().front().GetExpressionMutable()));
    return BindExpression(expr_ptr, depth);
  }
  if (found.aggregate_beside && CallsAggregate(function, found, depth)) {
    found.function = found.aggregate_beside;
  }
  const auto routines = RoutinesToCall(
    function, found, found.function ? found.function : found.table_function,
    depth);
  const bool returns_set =
    !routines.empty() && CallReturnsSet(function, routines, depth);
  if (!routines.empty() && !returns_set) {
    return BindMacro(function, routines, depth, expr_ptr);
  }

  // PG-compat: for the specific functions PG returns a set for, prefer the
  // table function over the scalar one where a set gives rows. Other
  // scalar/table dual-name functions like `repeat` keep their scalar
  // semantics.
  const bool expands =
    found.table_function && depth == 0 && ExpandsSets() &&
    IsSelectListSetReturningFunction(function.FunctionName());
  const auto& func = returns_set                  ? *routines.front()
                     : found.function && !expands ? *found.function
                                                  : *found.table_function;
  const auto kind = func.header.kind;
  if (kind != Kind::Aggregate && kind != Kind::WindowFunction &&
      (function.Distinct() || function.Filter() ||
       !function.OrderBy()->orders.empty())) {
    ThrowNoModifiers(func.header, function.GetQueryLocation());
  }
  if (auto recorder = binder.GetRecorder(); recorder && !returns_set) {
    recorder->Found(function.node, func);
    NoteOrder(context, *recorder, function, func);
  }

  switch (kind) {
    case Kind::ScalarFunction: {
      if (TakesLambdaSource(function, ScalarsOf(func))) {
        return BindOverLambdaSource(function, func, depth);
      }
      if (function.IsLambdaFunction()) {
        // A lambda function consumes its argument as a LIST, so a set-returning
        // function there has to stay scalar -- list_apply(generate_series(1,
        // n), ...)
        return BindWithoutSetReturningExpansionImpl(
          *this, [&] { return BindLambdaFunction(function, func, depth); });
      }
      RejectArrowLambdas(function, ScalarsOf(func));
      auto presence = PresenceOf(function);
      auto result = BindFunction(function, func, depth);
      if (presence) {
        OnlyWherePresent(result, std::move(presence), depth);
      }
      return result;
    }
    case Kind::Aggregate: {
      // an aggregate belongs to the innermost query level in which one of its
      // arguments resolves a column of that level, so that the level collecting
      // it is the one the arguments refer to
      if (!binder.GetEnclosingScopes().empty()) {
        auto owner = ResolveAggregateOwner(function, 0);
        if (owner.IsValid() && owner.GetIndex() != 0) {
          return BindAggregateInEnclosingScope(function, owner.GetIndex(),
                                               depth, expr_ptr);
        }
        binder.CountRowOfOuterTable(function);
      }
      // PostgreSQL forbids a set-returning function in an aggregate argument,
      // so generate_series stays the scalar LIST overload there
      return BindWithoutSetReturningExpansionImpl(
        *this, [&] { return BindAggregate(function, func, depth); });
    }
    case Kind::WindowFunction:
      // window function
      return BindWindow(function, func, depth);
    default:
      return BindSet(function, depth);
  }
}

BindResult ExpressionBinder::BindAggregateInEnclosingScope(
  FunctionExpression& aggregate, idx_t owner, idx_t depth,
  std::unique_ptr<ParsedExpression>& expr_ptr) {
  // Bind a copy at each candidate scope. Binding rewrites the nodes it manages
  // to bind - a column reference becomes the qualified form of the scope that
  // owns it - so a failed attempt must not be handed to the next scope out.
  // Moving the original aside also keeps `aggregate` valid throughout, since it
  // aliases the node `expr_ptr` held on entry.
  auto original = std::move(expr_ptr);
  std::unique_ptr<irs::pg::SqlErrorData> bind_error;
  for (optional_idx scope = owner; scope.IsValid();
       scope = ResolveAggregateOwner(aggregate, scope.GetIndex() + 1)) {
    expr_ptr = original->Copy();
    auto result = DispatchToScope(scope.GetIndex(), expr_ptr, depth);
    if (!result.HasError()) {
      return result;
    }
    if (!bind_error) {
      // report the innermost owner's error: that is the level the arguments
      // actually name
      bind_error = std::move(result.error);
    }
  }
  expr_ptr = std::move(original);
  return BindResult(std::move(bind_error));
}

BindResult ExpressionBinder::BindCall(
  const Object& function,
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments,
  bool is_operator, QueryLocation location) {
  std::unique_ptr<irs::pg::SqlErrorData> error;
  auto result = FunctionBinder{binder}.BindScalarFunction(
    function, std::move(arguments), error, is_operator);
  if (!result) {
    SetLocation(*error, location);
    irs::ThrowSqlError(std::move(*error));
  }
  return BindResult(std::move(result));
}

BindResult ExpressionBinder::BindFunction(FunctionExpression& function,
                                          const Object& func, idx_t depth) {
  // bind the children of the function expression
  std::unique_ptr<irs::pg::SqlErrorData> error;

  // bind each child
  std::vector<std::unique_ptr<Expression>> bound_children;
  for (idx_t i = 0; i < function.GetArguments().size(); i++) {
    bound_children.push_back(BindChild(
      function.GetArgumentsMutable()[i].GetExpressionMutable(), depth, error));
  }

  if (error) {
    return BindResult(std::move(error));
  }

  // all children bound successfully - collect them (with their explicit names,
  // if any) into the full argument list. The positional/named split (and, for
  // capturing functions, the alias capture) is resolved later per candidate
  // overload.
  auto arguments = FunctionBinder::WithNames(function.GetArguments(),
                                             std::move(bound_children));
  return BindCall(func, std::move(arguments), function.IsOperator(),
                  function.GetQueryLocation());
}

BindResult ExpressionBinder::BindLambdaFunction(FunctionExpression& function,
                                                const Object& func,
                                                idx_t depth) {
  if (!ScalarsOf(func).functions.front()->GetBindLambdaCallback()) {
    return BIND_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                      ERR_MSG("This scalar function does not support lambdas!"),
                      CURSOR_POS(function));
  }

  auto& args = function.GetArgumentsMutable();

  // list lambda functions use the existing (list, lambda) shape; invoke is the
  // only lambda function that accepts the lambda expression as the first
  // argument.
  const idx_t lambda_expr_idx = func.header.name == "invoke" ? 0 : 1;
  if (args.size() <= lambda_expr_idx ||
      args[lambda_expr_idx].GetExpression().GetExpressionClass() !=
        ExpressionClass::LAMBDA) {
    return BIND_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("This scalar function requires a lambda expression!"),
      CURSOR_POS(function));
  }

  for (idx_t i = 0; i < args.size(); i++) {
    if (i != lambda_expr_idx && args[i].GetExpression().GetExpressionClass() ==
                                  ExpressionClass::LAMBDA) {
      return BIND_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
        ERR_MSG("No function matches the given name and argument types: '",
                function.ToString(),
                "'. You might need to add explicit type casts."),
        CURSOR_POS(function));
    }
  }

  std::vector<LogicalType> function_child_types;
  std::vector<std::unique_ptr<Expression>> bound_children(
    function.GetArguments().size());
  std::unique_ptr<irs::pg::SqlErrorData> error;

  for (idx_t i = 0; i < function.GetArguments().size(); i++) {
    if (i == lambda_expr_idx) {
      function_child_types.emplace_back(LogicalType::LAMBDA);
      continue;
    }

    bound_children[i] = BindChild(
      function.GetArgumentsMutable()[i].GetExpressionMutable(), depth, error);
    if (error) {
      return BindResult(std::move(error));
    }

    function_child_types.push_back(bound_children[i]->GetReturnType());
  }

  if (lambda_expr_idx == 1) {
    // get the logical type of the children of the list
    auto& list_child = *bound_children[0];
    if (list_child.GetReturnType().id() != LogicalTypeId::LIST &&
        list_child.GetReturnType().id() != LogicalTypeId::ARRAY &&
        list_child.GetReturnType().id() != LogicalTypeId::SQLNULL &&
        list_child.GetReturnType().id() != LogicalTypeId::UNKNOWN) {
      return BIND_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
        ERR_MSG("Invalid LIST argument during lambda function binding!"),
        CURSOR_POS(list_child));
    }
  }

  auto& lambda_expr =
    downCast<LambdaExpression>(*args[lambda_expr_idx].GetExpressionMutable());
  return BindLambdaFunction(function, func, lambda_expr, lambda_expr_idx,
                            std::move(bound_children),
                            std::move(function_child_types), depth);
}

BindResult ExpressionBinder::BindLambdaFunction(
  const FunctionExpression& function, const Object& func,
  LambdaExpression& lambda_expr, idx_t lambda_expr_idx,
  std::vector<std::unique_ptr<Expression>> bound_children,
  const std::vector<LogicalType>& function_child_types, idx_t depth) {
  const auto& overload = *ScalarsOf(func).functions.front();
  auto bind_lambda_function = overload.GetBindLambdaCallback();
  std::unique_ptr<irs::pg::SqlErrorData> error;

  std::unique_ptr<ParsedExpression> lambda_expr_copy;
  constexpr std::string_view kListReduce = "list_reduce";
  const bool is_list_reduce =
    func.header.name == kListReduce || overload.alias_of == kListReduce;
  if (is_list_reduce) {
    // We have to make this copy before binding in case we have to double-bind
    lambda_expr_copy = lambda_expr.Copy();
  }

  BindResult bind_lambda_result = BindExpression(
    lambda_expr, depth, function_child_types, &bind_lambda_function, nullptr);
  bind_lambda_function_t override_bind_lambda_storage = nullptr;
  optional_ptr<bind_lambda_function_t> capture_bind_lambda =
    &bind_lambda_function;
  std::unique_ptr<BindLambdaContext> override_bind_lambda_context;
  auto capture_child_types = function_child_types;

  if (bind_lambda_result.HasError()) {
    return bind_lambda_result;
  }
  auto bind_lambda_expression =
    [&](LambdaExpression& expr, idx_t lambda_depth,
        const std::vector<LogicalType>& types,
        optional_ptr<bind_lambda_function_t> bind_lambda_fn,
        optional_ptr<BindLambdaContext> bind_lambda_context) {
      return BindExpression(expr, lambda_depth, types, bind_lambda_fn,
                            bind_lambda_context);
    };

  if (is_list_reduce) {
    // list_reduce requires binding the lambda function a second time as there
    // is a cyclical dependency between its acc parameter type and its return
    // type. This is resolved by initially binding it with acc = initial, and
    // then rebinding it with acc = return type
    auto rebind_result = MaybeRebindListReduceLambda(
      context, depth, function_child_types, bind_lambda_function,
      bind_lambda_result, bind_lambda_expression, nullptr, lambda_expr_copy);
    if (rebind_result.did_rebind) {
      capture_child_types = std::move(rebind_result.capture_child_types);
      override_bind_lambda_context =
        std::move(rebind_result.override_bind_lambda_context);
      if (rebind_result.override_bind_lambda) {
        override_bind_lambda_storage = rebind_result.override_bind_lambda;
        capture_bind_lambda = &override_bind_lambda_storage;
      } else {
        capture_bind_lambda = &bind_lambda_function;
      }
    }
  }

  // successfully bound: keep the bound lambda alongside the other bound
  // children
  auto alias = lambda_expr.GetAlias();
  bind_lambda_result.expression->SetAlias(alias);

  bound_children[lambda_expr_idx] = std::move(bind_lambda_result.expression);

  // all children bound successfully
  // extract the children and types
  auto children = std::move(bound_children);

  // capture the (lambda) columns
  auto& bound_lambda_expr =
    downCast<BoundLambdaExpression>(*children[lambda_expr_idx]);
  auto captured_body = CaptureLambdaColumns(
    bound_lambda_expr, bound_lambda_expr.LambdaExprMutable(),
    capture_bind_lambda, override_bind_lambda_context, capture_child_types);
  if (captured_body) {
    bound_lambda_expr.SetLambdaExpr(std::move(captured_body));
  }
  std::vector<bool> used_parameters;
  if (lambda_bindings) {
    const auto parameter_count = bound_lambda_expr.ParameterCount();
    idx_t enclosing_count = 0;
    for (auto& binding : *lambda_bindings) {
      enclosing_count += binding.GetColumnCount();
    }
    used_parameters.resize(enclosing_count, false);
    auto& body = bound_lambda_expr.LambdaExprMutable();
    const auto visit_references = [&](auto&& callback) {
      if (body.GetExpressionClass() == ExpressionClass::BOUND_REF) {
        callback(downCast<BoundReferenceExpression>(body));
        return;
      }
      ExpressionIterator::EnumerateChildren(
        body, [&](std::unique_ptr<Expression>& child) {
          ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
            child, [&](BoundReferenceExpression& reference,
                       std::unique_ptr<Expression>&) { callback(reference); });
        });
    };
    visit_references([&](BoundReferenceExpression& reference) {
      const auto index = reference.Index();
      if (index >= parameter_count &&
          index < parameter_count + enclosing_count) {
        used_parameters[index - parameter_count] = true;
      }
    });
    std::vector<idx_t> kept_index(enclosing_count);
    idx_t kept = 0;
    for (idx_t i = 0; i < enclosing_count; i++) {
      kept_index[i] = kept;
      kept += used_parameters[i];
    }
    if (kept != enclosing_count) {
      visit_references([&](BoundReferenceExpression& reference) {
        auto& index = reference.IndexMutable();
        if (index < parameter_count) {
          return;
        }
        index = index < parameter_count + enclosing_count
                  ? parameter_count + kept_index[index - parameter_count]
                  : index - (enclosing_count - kept);
      });
    }
  }

  auto result = FunctionBinder{binder}.BindScalarFunction(
    func, std::move(children), error, function.IsOperator());
  if (!result) {
    SetLocation(*error, function);
    irs::ThrowSqlError(std::move(*error));
  }
  if (result->GetExpressionClass() == ExpressionClass::BOUND_PARAMETER) {
    return BindResult(std::move(result));
  }

  auto& bound_function_expr = downCast<BoundFunctionExpression>(*result);

  // the lambda expression stays in the children, so that the argument positions
  // do not shift. it has no runtime value - the expression executor fills its
  // slot with a constant placeholder
  auto& bound_lambda = downCast<BoundLambdaExpression>(
    *bound_function_expr.GetChildrenMutable()[lambda_expr_idx]);

  // push back (in reverse order) any nested lambda parameters so that we can
  // later use them in the lambda expression (rhs). This happens after we bound
  // the lambda expression of this depth. So it is relevant for correctly
  // binding lambdas one level 'out'. Therefore, the current parameter count
  // does not matter here.
  if (lambda_bindings) {
    idx_t offset = 0;

    for (idx_t i = lambda_bindings->size(); i > 0; i--) {
      auto& binding = (*lambda_bindings)[i - 1];
      auto& column_names = binding.GetColumnNames();
      auto& column_types = binding.GetColumnTypes();
      D_ASSERT(column_names.size() == column_types.size());

      for (idx_t column_idx = column_names.size(); column_idx > 0;
           column_idx--) {
        if (used_parameters[offset]) {
          bound_function_expr.GetChildrenMutable().push_back(
            std::make_unique<BoundReferenceExpression>(
              column_names[column_idx - 1], column_types[column_idx - 1],
              offset));
        }
        offset++;
      }
    }
  }

  // push back the captures into the children vector
  bound_function_expr.GetChildrenMutable().append_range(
    std::views::as_rvalue(bound_lambda.CapturesMutable()));
  // the lambda stays in the children, so it must not hold on to the moved-from
  // capture slots
  bound_lambda.CapturesMutable().clear();

  return BindResult(std::move(result));
}

BindResult ExpressionBinder::BindAggregate(FunctionExpression& expr,
                                           const Object& function,
                                           idx_t depth) {
  if (!binder.global_binder_state->macro_type_probing) {
    return BindUnsupportedExpression(expr, depth, ERRCODE_GROUPING_ERROR,
                                     UnsupportedAggregateMessage());
  }
  std::unique_ptr<irs::pg::SqlErrorData> error;
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments;
  for (auto& argument : expr.GetArgumentsMutable()) {
    auto child = BindChild(argument.GetExpressionMutable(), depth, error);
    if (error) {
      return BindResult(std::move(error));
    }
    arguments.emplace_back(argument.GetName(), std::move(child));
  }
  auto aggregate = FunctionBinder{binder}.BindAggregateFunction(
    function, std::move(arguments), error);
  return aggregate ? BindResult(std::move(aggregate))
                   : BindResult(std::move(error));
}

IRS_NO_INLINE BindResult ExpressionBinder::BindWindow(FunctionExpression& expr,
                                                      const Object& function,
                                                      idx_t depth) {
  return BindUnsupportedExpression(
    expr, depth, ERRCODE_WRONG_OBJECT_TYPE,
    absl::StrCat("window function ", expr.FunctionName().GetIdentifierName(),
                 " requires an OVER clause"));
}

BindResult ExpressionBinder::BindStar(StarExpression& expr, idx_t depth,
                                      bool root_expression) {
  return BIND_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("STAR expression is not supported here"),
                    CURSOR_POS(expr));
}

}  // namespace duckdb
