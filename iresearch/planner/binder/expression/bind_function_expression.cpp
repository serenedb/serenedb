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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <span>

#include "catalog/builtin.hpp"
#include "catalog/definition.hpp"
#include "catalog/kind.hpp"
#include "catalog/print.hpp"
#include "iresearch/common/assert.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/function/function_overloads.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/lambda_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/planner/definition_recorder.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_lambda_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/routine.hpp"
#include "iresearch/planner/stored_definition.hpp"
#include "iresearch/planner/table_binding.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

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
  order = RuntimeConfig::ResolveOrder(context, order);
  const auto nulls = RuntimeConfig::ResolveNullOrder(
    context, order, OrderByNullType::ORDER_DEFAULT);
  std::vector<std::unique_ptr<ParsedExpression>> rest;
  if (arguments.size() == 1) {
    rest.push_back(ConstantExpression::String(
      order == OrderType::ASCENDING ? "ASC" : "DESC"));
  }
  rest.push_back(ConstantExpression::String(
    nulls == OrderByNullType::NULLS_FIRST ? "NULLS FIRST" : "NULLS LAST"));
  recorder.Arguments(function.node, std::move(rest));
}

static bool TypeContainsDecimal(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::DECIMAL:
      return true;
    case LogicalTypeId::LIST:
      return TypeContainsDecimal(ListType::GetChildType(type));
    case LogicalTypeId::ARRAY:
      return TypeContainsDecimal(ArrayType::GetChildType(type));
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE: {
      for (const auto& child : StructType::GetChildTypes(type)) {
        if (TypeContainsDecimal(child.second)) {
          return true;
        }
      }
      return false;
    }
    case LogicalTypeId::MAP:
      return TypeContainsDecimal(MapType::KeyType(type)) ||
             TypeContainsDecimal(MapType::ValueType(type));
    case LogicalTypeId::UNION: {
      for (const auto& child : UnionType::CopyMemberTypes(type)) {
        if (TypeContainsDecimal(child.second)) {
          return true;
        }
      }
      return false;
    }
    default:
      return false;
  }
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
      throw InternalException(
        "The first argument must be a list or array type");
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
      throw BinderException(
        "This lambda function only supports up to three lambda parameters!");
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
  LogicalType override_accumulator_type_storage;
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
      throw BinderException("The first argument must be a list or array type");
    }
  }

  LogicalType accumulator_type;
  if (has_initial) {
    const auto& initial_type = function_child_types[2];
    if (!LogicalType::TryGetMaxLogicalType(
          context, initial_type, lambda_return_type, accumulator_type)) {
      throw BinderException(
        "No common super type between initial value type %s and lambda return "
        "type %s",
        initial_type.ToString(), lambda_return_type.ToString());
    }
  } else {
    if (!LogicalType::TryGetMaxLogicalType(
          context, list_child_type, lambda_return_type, accumulator_type)) {
      throw BinderException(
        "No common super type between list element type %s and lambda return "
        "type %s",
        list_child_type.ToString(), lambda_return_type.ToString());
    }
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
        bind_lambda_result.error.Throw();
      }
    }

    auto& rebound_lambda_expr =
      downCast<BoundLambdaExpression>(*bind_lambda_result.expression);
    // Avoid repeated rebinds for DECIMAL type widening by forcing the lambda
    // return type to the chosen accumulator type when decimals are involved.
    if (TypeContainsDecimal(accumulator_type) ||
        TypeContainsDecimal(
          rebound_lambda_expr.LambdaExpr()->GetReturnType())) {
      if (rebound_lambda_expr.LambdaExpr()->GetReturnType() !=
          accumulator_type) {
        const auto old_return_type =
          rebound_lambda_expr.LambdaExpr()->GetReturnType();
        auto cast_expr = BoundCastExpression::AddCastToType(
          context, rebound_lambda_expr.LambdaExpr()->Copy(), accumulator_type);
        if (!cast_expr) {
          throw BinderException(
            "Could not cast lambda return type %s to accumulator type %s",
            old_return_type.ToString(), accumulator_type.ToString());
        }
        rebound_lambda_expr.SetLambdaExpr(std::move(cast_expr));
      }
    }
    result.did_rebind = true;
    result.capture_child_types = std::move(rebind_child_types);
  } else if (accumulator_type != list_child_type) {
    if (!lambda_expr_copy) {
      throw InternalException("list_reduce lambda copy is missing for rebind");
    }
    auto& lambda_expr_rebind = downCast<LambdaExpression>(*lambda_expr_copy);
    result.override_bind_lambda = &ListReduceBindLambdaOverride;
    result.override_bind_lambda_context =
      std::make_unique<ListReduceBindLambdaContext>(accumulator_type);
    bind_lambda_result = bind_lambda_expression(
      lambda_expr_rebind, depth, function_child_types,
      &result.override_bind_lambda, *result.override_bind_lambda_context);
    if (bind_lambda_result.HasError()) {
      bind_lambda_result.error.Throw();
    }
    result.did_rebind = true;
    result.override_accumulator_type_storage = accumulator_type;
    result.override_has_accumulator_type = true;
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
  const auto source_type = FunctionSignature::LambdaSourceType();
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
    auto extra_info = Exception::InitializeExtraInfo(expr);
    extra_info["hint"] = LAMBDA_SYNTAX_HINT;
    throw BinderException(extra_info,
                          "\"->\" is the JSON operator, not a lambda");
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
  std::unique_ptr<ParsedExpression>& expr, idx_t depth, ErrorData& error) {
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

std::span<const Object* const> ExpressionBinder::RoutinesToCall(
  const FunctionExpression& function, const FoundFunctions& found,
  const Object* builtin, idx_t depth) {
  const auto& routines = found.routines;
  if (!builtin || routines.empty()) {
    return routines;
  }
  const auto otherwise = found.BeforeBuiltin();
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
      return otherwise;
    }
    types.push_back(GetExpressionReturnType(*bound.expression));
  }
  const WrittenArguments written{arguments};
  const auto routine_cost = CostOf(routines, written, types);
  if (!routine_cost.IsValid()) {
    return {};
  }
  auto given = ArgumentTypesOf(types);
  for (idx_t i = 0; i < arguments.size(); i++) {
    given[i].name = arguments[i].GetName();
  }
  const auto builtin_cost = LowestCost(*builtin, given);
  const auto beside = absl::c_find_if(otherwise, [&](const Object* routine) {
    return routine->header.parent == builtin->header.parent;
  });
  const bool takes_call =
    routine_cost.GetIndex() < builtin_cost ||
    KeepsCall(CostOf({otherwise.begin(), beside}, written, types),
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
                  CURSOR_POS(location.CursorPosition()));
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
  ErrorData error;
  auto is_there = std::make_unique<BoundOperatorExpression>(
    ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
  is_there->GetChildrenMutable().push_back(BindChild(presence, depth, error));
  if (error.HasError()) {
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
  ErrorData error;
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
  const auto found = FindFunctions(function);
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
        binder.CountRowOfOuterTable(function);
        auto owner = ResolveAggregateOwner(function, 0);
        if (owner.IsValid() && owner.GetIndex() != 0) {
          return BindAggregateInEnclosingScope(function, owner.GetIndex(),
                                               depth, expr_ptr);
        }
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
  ErrorData bind_error;
  for (optional_idx scope = owner; scope.IsValid();
       scope = ResolveAggregateOwner(aggregate, scope.GetIndex() + 1)) {
    expr_ptr = original->Copy();
    auto result = DispatchToScope(scope.GetIndex(), expr_ptr, depth);
    if (!result.HasError()) {
      return result;
    }
    if (!bind_error.HasError()) {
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
  ErrorData error;
  auto result = FunctionBinder{binder}.BindScalarFunction(
    function, std::move(arguments), error, is_operator);
  if (!result) {
    error.AddQueryLocation(location);
    error.Throw();
  }
  return BindResult(std::move(result));
}

BindResult ExpressionBinder::BindFunction(FunctionExpression& function,
                                          const Object& func, idx_t depth) {
  // bind the children of the function expression
  ErrorData error;

  // bind each child
  std::vector<std::unique_ptr<Expression>> bound_children;
  for (idx_t i = 0; i < function.GetArguments().size(); i++) {
    bound_children.push_back(BindChild(
      function.GetArgumentsMutable()[i].GetExpressionMutable(), depth, error));
  }

  if (error.HasError()) {
    return BindResult(std::move(error));
  }

  // all children bound successfully - collect them (with their explicit names,
  // if any) into the full argument list. The positional/named split (and, for
  // capturing functions, the alias capture) is resolved later per candidate
  // overload.
  std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> arguments;
  arguments.reserve(function.GetArguments().size());
  for (idx_t i = 0; i < function.GetArgumentsMutable().size(); i++) {
    auto& arg = function.GetArgumentsMutable()[i];
    auto bound_arg = std::move(bound_children[i]);

    // Only override the alias when the argument actually carries a name,
    // otherwise we would clobber the display alias the binding assigned (e.g.
    // clearing a column reference's name to its raw binding).
    if (!arg.GetName().empty()) {
      bound_arg->SetAlias(arg.GetName());
    }
    arguments.emplace_back(arg.GetName(), std::move(bound_arg));
  }
  return BindCall(func, std::move(arguments), function.IsOperator(),
                  function.GetQueryLocation());
}

BindResult ExpressionBinder::BindLambdaFunction(FunctionExpression& function,
                                                const Object& func,
                                                idx_t depth) {
  if (!ScalarsOf(func).functions.front()->GetBindLambdaCallback()) {
    return BindResult("This scalar function does not support lambdas!");
  }

  auto& args = function.GetArgumentsMutable();

  // list lambda functions use the existing (list, lambda) shape; invoke is the
  // only lambda function that accepts the lambda expression as the first
  // argument.
  const idx_t lambda_expr_idx = func.header.name == "invoke" ? 0 : 1;
  if (args.size() <= lambda_expr_idx ||
      args[lambda_expr_idx].GetExpression().GetExpressionClass() !=
        ExpressionClass::LAMBDA) {
    return BindResult("This scalar function requires a lambda expression!");
  }

  for (idx_t i = 0; i < args.size(); i++) {
    if (i != lambda_expr_idx && args[i].GetExpression().GetExpressionClass() ==
                                  ExpressionClass::LAMBDA) {
      return BindResult(absl::StrCat(
        "No function matches the given name and argument types: '",
        function.ToString(), "'. You might need to add explicit type casts."));
    }
  }

  std::vector<LogicalType> function_child_types;
  std::vector<std::unique_ptr<Expression>> bound_children(
    function.GetArguments().size());
  ErrorData error;

  for (idx_t i = 0; i < function.GetArguments().size(); i++) {
    if (i == lambda_expr_idx) {
      function_child_types.push_back(LogicalType::LAMBDA);
      continue;
    }

    bound_children[i] = BindChild(
      function.GetArgumentsMutable()[i].GetExpressionMutable(), depth, error);
    if (error.HasError()) {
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
      return BindResult(
        "Invalid LIST argument during lambda function binding!");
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
  std::vector<LogicalType> function_child_types, idx_t depth) {
  auto bind_lambda_function =
    ScalarsOf(func).functions.front()->GetBindLambdaCallback();
  ErrorData error;

  std::unique_ptr<ParsedExpression> lambda_expr_copy;
  const bool is_list_reduce = func.header.name == "list_reduce";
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
    return BindResult(bind_lambda_result.error);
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
    error.AddQueryLocation(function);
    error.Throw();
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
  for (auto& capture : bound_lambda.CapturesMutable()) {
    bound_function_expr.GetChildrenMutable().push_back(std::move(capture));
  }
  // the lambda stays in the children, so it must not hold on to the moved-from
  // capture slots
  bound_lambda.CapturesMutable().clear();

  return BindResult(std::move(result));
}

BindResult ExpressionBinder::BindAggregate(FunctionExpression& expr,
                                           const Object& function,
                                           idx_t depth) {
  return BindUnsupportedExpression(expr, depth, UnsupportedAggregateMessage());
}

IRS_NO_INLINE BindResult ExpressionBinder::BindWindow(FunctionExpression& expr,
                                                      const Object& function,
                                                      idx_t depth) {
  return BindUnsupportedExpression(expr, depth, UnsupportedWindowMessage());
}

BindResult ExpressionBinder::BindUnnest(FunctionExpression& expr, idx_t depth,
                                        bool root_expression) {
  return BindUnsupportedExpression(expr, depth, UnsupportedUnnestMessage());
}

BindResult ExpressionBinder::BindSet(FunctionExpression& call, idx_t depth) {
  return BindUnsupportedExpression(call, depth, UnsupportedUnnestMessage());
}

BindResult ExpressionBinder::BindStar(StarExpression& expr, idx_t depth,
                                      bool root_expression) {
  return BindResult(BinderException::Unsupported(
    expr, "STAR expression is not supported here"));
}

void ExpressionBinder::ThrowIfUnnestInLambda(
  const ColumnBinding& column_binding) {}

std::string ExpressionBinder::UnsupportedAggregateMessage() {
  return "Aggregate functions are not supported here";
}

std::string ExpressionBinder::UnsupportedWindowMessage() {
  return "Window functions are not supported here";
}

std::string ExpressionBinder::UnsupportedUnnestMessage() {
  return "UNNEST not supported here";
}

}  // namespace duckdb
