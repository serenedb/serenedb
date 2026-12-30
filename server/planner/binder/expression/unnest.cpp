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

#include "server/planner/expression/unnest.hpp"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/star.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/expanded.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder/group.hpp"
#include "server/planner/expression_binder/select.hpp"
#include "server/planner/query_node/select.hpp"

namespace duckdb {

static std::unique_ptr<Expression> BindStructExtract(
  ClientContext& context, std::vector<std::unique_ptr<Expression>> arguments,
  const LogicalType& child_type) {
  auto result = BindBuiltinScalarExpression(context, StructExtractFun::Name,
                                            std::move(arguments));
  if (result->GetReturnType() != child_type) {
    // a NULL input is folded into an untyped NULL constant
    result = BoundCastExpression::AddCastToType(context, std::move(result),
                                                child_type);
  }
  return result;
}

static std::unique_ptr<Expression> CreateBoundStructExtract(
  ClientContext& context, std::unique_ptr<Expression> expr,
  const LogicalType& child_type, const std::vector<std::string>& key_path,
  bool keep_parent_names) {
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::move(expr));
  arguments.push_back(
    std::make_unique<BoundConstantExpression>(Value(key_path.back())));
  auto result = BindStructExtract(context, std::move(arguments), child_type);

  if (keep_parent_names) {
    auto alias = absl::StrJoin(key_path, ".");
    if (!alias.empty() && alias[0] == '.') {
      alias.erase(0, 1);
    }
    result->SetAlias(Identifier(std::move(alias)));
  } else {
    result->SetAlias(Identifier(key_path[0]));
  }
  return result;
}

static std::unique_ptr<Expression> CreateBoundStructExtractIndex(
  ClientContext& context, std::unique_ptr<Expression> expr,
  const LogicalType& child_type, idx_t key) {
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::move(expr));
  arguments.push_back(
    std::make_unique<BoundConstantExpression>(Value::BIGINT(int64_t(key))));
  auto result = BindStructExtract(context, std::move(arguments), child_type);

  result->SetAlias(Identifier(absl::StrCat("element", key)));
  return result;
}

static std::unique_ptr<Expression> ExpandStructFields(
  ClientContext& context, std::unique_ptr<Expression> struct_expr,
  idx_t struct_unnests, bool keep_parent_names) {
  std::vector<std::unique_ptr<Expression>> struct_expressions;
  struct_expressions.push_back(std::move(struct_expr));
  for (idx_t i = 0; i < struct_unnests; i++) {
    std::vector<std::unique_ptr<Expression>> new_expressions;
    // check if there are any structs left
    bool has_structs = false;
    for (auto& expr : struct_expressions) {
      if (StructType::IsStruct(expr->GetReturnType())) {
        // struct! push a struct_extract
        auto& child_types = StructType::GetChildTypes(expr->GetReturnType());
        if (expr->GetReturnType().id() == LogicalTypeId::TUPLE) {
          for (idx_t child_index = 0; child_index < child_types.size();
               child_index++) {
            new_expressions.push_back(CreateBoundStructExtractIndex(
              context, expr->Copy(), child_types[child_index].second,
              child_index + 1));
          }
        } else {
          for (auto& entry : child_types) {
            std::vector<std::string> current_key_path;
            // During recursive expansion, not all expressions are
            // BoundFunctionExpression
            if (keep_parent_names &&
                expr->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
              current_key_path.emplace_back(expr->GetAlias());
            }
            current_key_path.emplace_back(entry.first);
            new_expressions.push_back(
              CreateBoundStructExtract(context, expr->Copy(), entry.second,
                                       current_key_path, keep_parent_names));
          }
        }
        has_structs = true;
      } else {
        // not a struct - push as-is
        new_expressions.push_back(std::move(expr));
      }
    }
    struct_expressions = std::move(new_expressions);
    if (!has_structs) {
      break;
    }
  }
  return std::make_unique<BoundExpandedExpression>(
    std::move(struct_expressions));
}

static void NameFields(std::span<const std::unique_ptr<Expression>> fields,
                       std::span<const Identifier> names) {
  SDB_ASSERT(names.empty() || names.size() == fields.size());
  for (idx_t i = 0; i < names.size(); i++) {
    fields[i]->SetAlias(names[i]);
  }
}

void ThrowIfUnnestInLambda(const BoundUnnestMap& unnests,
                           const ColumnBinding& column_binding) {
  for (auto& [_, unnest] : unnests) {
    if (unnest.index == column_binding.table_index &&
        column_binding.column_index < unnest.expressions.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("UNNEST in lambda expressions is not supported"));
    }
  }
}

void SelectBinder::ThrowIfUnnestInLambda(const ColumnBinding& column_binding) {
  duckdb::ThrowIfUnnestInLambda(node.unnests.SelectList(), column_binding);
  duckdb::ThrowIfUnnestInLambda(node.unnests.GroupBy(), column_binding);
}

static void AddUnnestExpression(Binder& binder, BoundUnnestMap& unnests,
                                idx_t current_level,
                                std::unique_ptr<BoundUnnestExpression> result,
                                TableIndex& unnest_table_index,
                                ProjectionIndex& unnest_column_index) {
  auto entry = unnests.find(current_level);
  if (entry == unnests.end()) {
    BoundUnnestNode unnest_node;
    unnest_node.index = binder.GenerateTableIndex();
    unnest_table_index = unnest_node.index;
    unnest_column_index =
      ColumnBinding::PushExpression(unnest_node.expressions, std::move(result));
    unnests.emplace(current_level, std::move(unnest_node));
  } else {
    unnest_table_index = entry->second.index;
    unnest_column_index = ColumnBinding::PushExpression(
      entry->second.expressions, std::move(result));
  }
}

enum class StructUnnestHandling : uint8_t {
  ALLOW_ROOT,
  REJECT,
};

class UnnestBinder {
 public:
  UnnestBinder(ExpressionBinder& expression_binder, Binder& binder,
               ClientContext& context, BoundUnnestMap& unnests,
               idx_t& unnest_level, StructUnnestHandling struct_handling,
               std::string struct_error)
    : expression_binder(expression_binder),
      binder(binder),
      context(context),
      unnests(unnests),
      unnest_level(unnest_level),
      struct_handling(struct_handling),
      struct_error(std::move(struct_error)) {}

  BindResult Bind(FunctionExpression& function, idx_t depth,
                  bool root_expression);

 private:
  ExpressionBinder& expression_binder;
  Binder& binder;
  ClientContext& context;
  BoundUnnestMap& unnests;
  idx_t& unnest_level;
  StructUnnestHandling struct_handling;
  std::string struct_error;
};

BindResult UnnestBinder::Bind(FunctionExpression& function, idx_t depth,
                              bool root_expression) {
  // bind the children of the function expression
  if (depth > 0) {
    return BIND_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("UNNEST() for correlated expressions is not supported yet"),
      CURSOR_POS(function));
  }

  std::unique_ptr<irs::pg::SqlErrorData> error;
  if (function.GetArguments().empty()) {
    return BIND_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                      ERR_MSG("UNNEST() requires at least one argument"),
                      CURSOR_POS(function));
  }

  if (function.Distinct() || function.Filter() ||
      !function.OrderBy()->orders.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                    ERR_MSG("\"DISTINCT\", \"FILTER\", and \"ORDER BY\" are "
                            "not applicable to \"UNNEST\""),
                    CURSOR_POS(function));
  }

  // All unnamed args are list args (come first), named args are keyword params
  auto& args = function.GetArgumentsMutable();
  idx_t num_list_args = 0;
  while (num_list_args < args.size() && args[num_list_args].GetName().empty()) {
    num_list_args++;
  }
  if (num_list_args == 0) {
    return BIND_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                      ERR_MSG("UNNEST() requires at least one argument"),
                      CURSOR_POS(function));
  }

  // Parse keyword arguments (recursive, max_depth, keep_parent_names)
  bool recursive = false;
  optional_idx max_depth_opt;
  bool keep_parent_names = false;
  for (idx_t i = num_list_args; i < args.size(); i++) {
    if (args[i].GetExpression().HasParameter()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Parameter not allowed in unnest parameter"),
                      CURSOR_POS(args[i].GetExpression()));
    }
    auto alias = absl::AsciiStrToLower(args[i].GetName().GetIdentifierName());
    auto const_child =
      expression_binder.BindChild(args[i].GetExpressionMutable(), depth, error);
    if (error) {
      return BindResult(std::move(error));
    }
    if (!const_child->IsFoldable()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
        ERR_MSG("UNNEST parameter \"", alias, "\" must be a constant"),
        CURSOR_POS(function));
    }
    auto value =
      ExpressionExecutor::EvaluateScalar(context, *const_child, true);
    if (value.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG("UNNEST parameter \"", alias, "\" cannot be NULL"),
        CURSOR_POS(function));
    }
    if (alias == "recursive") {
      recursive = value.GetValue<bool>();
    } else if (alias == "max_depth") {
      max_depth_opt = value.GetValue<uint32_t>();
      if (max_depth_opt.GetIndex() == 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("UNNEST cannot have a max depth of 0"),
                        CURSOR_POS(function));
      }
    } else if (alias == "keep_parent_names") {
      keep_parent_names = value.GetValue<bool>();
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
        ERR_MSG("Unsupported parameter \"", alias, "\" for unnest"),
        CURSOR_POS(function));
    }
  }
  idx_t max_depth = max_depth_opt.IsValid() ? max_depth_opt.GetIndex()
                    : recursive             ? std::numeric_limits<idx_t>::max()
                                            : 1;

  auto outer_unnest_level = unnest_level;
  // Multi-arg unnest: unnest(arr1, arr2, ...) -> multiple columns
  // (PG-compatible)
  if (num_list_args > 1) {
    if (!root_expression) {
      return BIND_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("UNNEST() with multiple arguments can only be applied as the "
                "root element of a SELECT expression"),
        CURSOR_POS(function));
    }
    if (max_depth != 1) {
      return BIND_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("recursive unnest is not supported with multiple arguments"),
        CURSOR_POS(function));
    }
    std::vector<std::unique_ptr<Expression>> result_exprs;
    for (idx_t i = 0; i < num_list_args; i++) {
      std::unique_ptr<Expression> bound_child;
      {
        unnest_level++;
        absl::Cleanup leave_level = [&] { unnest_level--; };
        bound_child = expression_binder.BindChild(
          args[i].GetExpressionMutable(), depth, error);
      }
      if (error) {
        return BindResult(std::move(error));
      }
      bound_child = BoundCastExpression::AddArrayCastToList(
        context, std::move(bound_child));
      auto& child_type = bound_child->GetReturnType();

      LogicalType return_type;
      switch (child_type.id()) {
        case LogicalTypeId::UNKNOWN:
          throw irs::ParameterNotResolved{};
        case LogicalTypeId::LIST:
          return_type = ListType::GetChildType(child_type);
          break;
        case LogicalTypeId::SQLNULL:
          return_type = child_type;
          break;
        default:
          return BIND_ERROR(
            ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
            ERR_MSG(
              "UNNEST() can only be applied to lists, arrays and NULL, not ",
              child_type.ToString()),
            CURSOR_POS(function));
      }

      auto unnest_result = std::make_unique<BoundUnnestExpression>(return_type);
      unnest_result->ChildMutable() = std::move(bound_child);

      TableIndex unnest_table_index;
      ProjectionIndex unnest_column_index;
      AddUnnestExpression(binder, unnests, outer_unnest_level,
                          std::move(unnest_result), unnest_table_index,
                          unnest_column_index);
      Identifier col_name(absl::StrCat("unnest", i + 1));
      result_exprs.push_back(std::make_unique<BoundColumnRefExpression>(
        std::move(col_name), return_type,
        ColumnBinding(unnest_table_index, unnest_column_index), depth));
    }
    return BindResult(
      std::make_unique<BoundExpandedExpression>(std::move(result_exprs)));
  }

  // Single-arg unnest: supports recursive, struct unnest, etc.
  unnest_level++;
  absl::Cleanup leave_level = [&] { unnest_level--; };
  const auto row_names = max_depth == 1 ? RowNames(args[0].GetExpression())
                                        : std::vector<Identifier>{};
  auto child =
    expression_binder.BindChild(args[0].GetExpressionMutable(), depth, error);
  if (error) {
    return BindResult(std::move(error));
  }
  child = BoundCastExpression::AddArrayCastToList(context, std::move(child));
  auto& child_type = child->GetReturnType();

  if (outer_unnest_level > 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Nested UNNEST calls are not supported - use UNNEST(x, recursive "
              ":= true) to unnest multiple levels"),
      CURSOR_POS(function));
  }

  switch (child_type.id()) {
    case LogicalTypeId::UNKNOWN:
      throw irs::ParameterNotResolved{};
    case LogicalTypeId::LIST:
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::SQLNULL:
      break;
    default:
      return BIND_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
        ERR_MSG("UNNEST() can only be applied to lists, structs and NULL, not ",
                child_type.ToString()),
        CURSOR_POS(function));
  }

  idx_t list_unnests;
  idx_t struct_unnests = 0;

  auto unnest_expr = std::move(child);
  if (child_type.id() == LogicalTypeId::SQLNULL) {
    list_unnests = 1;
  } else {
    // perform all LIST/ARRAY unnests
    auto type = child_type;
    list_unnests = 0;
    while (type.id() == LogicalTypeId::LIST ||
           type.id() == LogicalTypeId::ARRAY) {
      if (type.id() == LogicalTypeId::LIST) {
        type = ListType::GetChildType(type);
      } else {
        type = ArrayType::GetChildType(type);
      }
      list_unnests++;
      if (list_unnests >= max_depth) {
        break;
      }
    }
    // unnest structs
    if (StructType::IsStruct(type)) {
      struct_unnests = max_depth - list_unnests;
    }
  }
  if (struct_unnests > 0 && struct_handling == StructUnnestHandling::REJECT) {
    child = std::move(unnest_expr);
    return BIND_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(struct_error), CURSOR_POS(function));
  }
  if (struct_unnests > 0 && !root_expression) {
    child = std::move(unnest_expr);
    return BIND_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("UNNEST() on a struct column can only be applied as the root "
              "element of a SELECT expression"),
      CURSOR_POS(function));
  }
  // perform all LIST unnests
  auto return_type = child_type;
  for (idx_t current_depth = 0; current_depth < list_unnests; current_depth++) {
    if (return_type.id() == LogicalTypeId::LIST) {
      return_type = ListType::GetChildType(return_type);
    } else if (return_type.id() == LogicalTypeId::ARRAY) {
      return_type = ArrayType::GetChildType(return_type);
    }

    if (unnest_expr->GetReturnType().id() == LogicalTypeId::ARRAY) {
      unnest_expr = BoundCastExpression::AddArrayCastToList(
        context, std::move(unnest_expr));
    }

    auto result = std::make_unique<BoundUnnestExpression>(return_type);
    result->ChildMutable() = std::move(unnest_expr);
    Identifier alias = function.GetAlias().empty()
                         ? Identifier(result->ToString())
                         : function.GetAlias();

    auto current_level = outer_unnest_level + list_unnests - current_depth - 1;
    TableIndex unnest_table_index;
    ProjectionIndex unnest_column_index;
    AddUnnestExpression(binder, unnests, current_level, std::move(result),
                        unnest_table_index, unnest_column_index);
    // now create a column reference referring to the unnest
    unnest_expr = std::make_unique<BoundColumnRefExpression>(
      std::move(alias), return_type,
      ColumnBinding(unnest_table_index, unnest_column_index), depth);
  }
  // now perform struct unnests, if any
  if (struct_unnests > 0) {
    if (list_unnests == 0 && struct_unnests == 1 && !keep_parent_names &&
        row_names.empty()) {
      binder.NoteStar(function, unnest_expr->GetReturnType());
    }
    unnest_expr = ExpandStructFields(context, std::move(unnest_expr),
                                     struct_unnests, keep_parent_names);
    NameFields(downCast<BoundExpandedExpression>(*unnest_expr).GetChildren(),
               row_names);
  }
  return BindResult(std::move(unnest_expr));
}

template<typename Rows>
static BindResult BindRowsOfCall(ExpressionBinder& expression_binder,
                                 BoundUnnestMap& unnests, idx_t& unnest_level,
                                 const FunctionExpression& call, idx_t depth,
                                 Rows&& rows_of_call) {
  if (depth > 0) {
    return BIND_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("UNNEST() for correlated expressions is not supported yet"),
      CURSOR_POS(call));
  }
  if (unnest_level > 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Nested UNNEST calls are not supported - use UNNEST(x, recursive "
              ":= true) to unnest multiple levels"),
      CURSOR_POS(call));
  }
  auto rows = rows_of_call();
  std::unique_ptr<irs::pg::SqlErrorData> error;
  std::unique_ptr<Expression> list;
  {
    unnest_level++;
    absl::Cleanup leave_level = [&] { unnest_level--; };
    list = expression_binder.BindChild(rows, depth, error);
  }
  if (!list) {
    return BindResult(std::move(error));
  }
  const auto type = ListType::GetChildType(list->GetReturnType());
  auto unnest = std::make_unique<BoundUnnestExpression>(type);
  unnest->ChildMutable() = std::move(list);
  TableIndex unnest_table_index;
  ProjectionIndex unnest_column_index;
  AddUnnestExpression(expression_binder.GetBinder(), unnests, unnest_level,
                      std::move(unnest), unnest_table_index,
                      unnest_column_index);
  return BindResult(std::make_unique<BoundColumnRefExpression>(
    call.GetAlias().empty() ? call.FunctionName() : call.GetAlias(), type,
    ColumnBinding(unnest_table_index, unnest_column_index), depth));
}

BindResult SelectBinder::BindUnnest(FunctionExpression& function, idx_t depth,
                                    bool root_expression) {
  if (inside_window || inside_aggregate || inside_try) {
    return BIND_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(UnsupportedUnnestMessage()),
                      CURSOR_POS(function));
  }
  UnnestBinder unnest_binder(
    *this, binder, context, node.unnests.SelectList(), unnest_level,
    StructUnnestHandling::ALLOW_ROOT,
    "UNNEST of struct cannot be used in GROUP BY clause");
  return unnest_binder.Bind(function, depth, root_expression);
}

BindResult SelectBinder::BindSet(FunctionExpression& call, idx_t depth) {
  if (inside_window || inside_aggregate || inside_try) {
    return BIND_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(UnsupportedUnnestMessage()), CURSOR_POS(call));
  }
  const bool is_item = item == &call;
  auto& unnests = node.unnests.SelectList();
  if (const auto bound = unnests.find(unnest_level);
      depth == 0 && bound != unnests.end()) {
    for (const auto& known : bound->second.calls) {
      if (!(is_item && known.is_volatile) && known.written->Equals(call)) {
        if (auto recorder = binder.GetRecorder()) {
          recorder->SameAs(call, *known.written);
        }
        auto result = known.value->Copy();
        if (!call.GetAlias().empty()) {
          result->SetAlias(call.GetAlias());
        }
        return BindResult(std::move(result));
      }
    }
  }
  auto result = BindRowsOfCall(*this, unnests, unnest_level, call, depth,
                               [&] { return RowsOfCall(call, depth); });
  if (result.HasError()) {
    return result;
  }
  auto& bound = unnests.find(unnest_level)->second;
  if (const bool is_volatile = bound.expressions.back()->IsVolatile();
      !(is_item && is_volatile)) {
    bound.calls.emplace_back(call.Copy(), result.expression->Copy(),
                             is_volatile);
  }
  return result;
}

BindResult SelectBinder::BindStar(StarExpression& expr, idx_t depth,
                                  bool root_expression) {
  if (!expr.Expression() || expr.IsColumns() || !root_expression) {
    return ExpressionBinder::BindStar(expr, depth, root_expression);
  }
  auto parsed = expr.Expression()->Copy();
  std::unique_ptr<irs::pg::SqlErrorData> error;
  auto struct_expr = BindChild(expr.ExpressionMutable(), depth, error);
  if (error) {
    return BindResult(std::move(error));
  }
  if (!StructType::IsStruct(struct_expr->GetReturnType())) {
    return BIND_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("Cannot extract field from expression \"",
                              expr.ToString(), "\" because it is not a struct"),
                      CURSOR_POS(expr));
  }
  const auto row_names = RowNames(*parsed);
  if (row_names.empty()) {
    binder.NoteStar(expr, struct_expr->GetReturnType());
  }
  if (!struct_expr->HasSubquery()) {
    auto expanded =
      ExpandStructFields(context, std::move(struct_expr), 1, false);
    NameFields(downCast<BoundExpandedExpression>(*expanded).GetChildren(),
               row_names);
    return BindResult(std::move(expanded));
  }
  const auto type = struct_expr->GetReturnType();
  const bool tuple = type.id() == LogicalTypeId::TUPLE;
  const auto& children = StructType::GetChildTypes(type);
  std::vector<std::unique_ptr<Expression>> fields;
  for (idx_t i = 0; i < children.size(); i++) {
    auto source = std::move(struct_expr);
    if (!source) {
      auto copy = parsed->Copy();
      source = BindChild(copy, depth, error);
      if (error) {
        return BindResult(std::move(error));
      }
    }
    fields.push_back(
      tuple ? CreateBoundStructExtractIndex(context, std::move(source),
                                            children[i].second, i + 1)
            : CreateBoundStructExtract(
                context, std::move(source), children[i].second,
                {children[i].first.GetIdentifierName()}, false));
  }
  NameFields(fields, row_names);
  return BindResult(
    std::make_unique<BoundExpandedExpression>(std::move(fields)));
}

BindResult GroupBinder::BindUnnest(FunctionExpression& function, idx_t depth,
                                   bool root_expression) {
  if (inside_try) {
    return BIND_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(UnsupportedUnnestMessage()),
                      CURSOR_POS(function));
  }
  UnnestBinder unnest_binder(
    *this, binder, context, node.unnests.GroupBy(), unnest_level,
    StructUnnestHandling::REJECT,
    "UNNEST of struct cannot be used in GROUP BY clause");
  return unnest_binder.Bind(function, depth, root_expression);
}

BindResult GroupBinder::BindSet(FunctionExpression& call, idx_t depth) {
  if (inside_try) {
    return BIND_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG(UnsupportedUnnestMessage()), CURSOR_POS(call));
  }
  return BindRowsOfCall(*this, node.unnests.GroupBy(), unnest_level, call,
                        depth, [&] { return RowsOfCall(call, depth); });
}

}  // namespace duckdb
