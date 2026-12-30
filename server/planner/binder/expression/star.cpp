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

#include "server/parser/expression/star.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/string/regexp.hpp"
#include "server/parser/expression/case.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/conjunction.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/lambda.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/parser/expression/window.hpp"
#include "server/parser/parsed_expression_iterator.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/column_qualifier.hpp"
#include "server/planner/definition_recorder.hpp"
#include "server/planner/expression_binder/table_function.hpp"
#include "server/planner/table_binding.hpp"

namespace duckdb {

static std::string NameOfColumn(const StarColumn& column) {
  return Binder::GetResolvedColumnExpression(*column.expression)
           ? column.source.name.GetIdentifierName()
           : column.expression->ToString();
}

static Identifier KeyLike(const ColumnSource& source, const Identifier& name) {
  return source.key.StartsWith(kHiddenColumn)
           ? Identifier(absl::StrCat(kHiddenColumn, name.GetIdentifierName()))
           : Identifier();
}

static const std::vector<FunctionArgument>& GetFunctionArguments(
  const ParsedExpression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
    return downCast<WindowExpression>(expr).GetArguments();
  }
  return downCast<FunctionExpression>(expr).GetArguments();
}

static std::vector<FunctionArgument>& GetFunctionArgumentsMutable(
  ParsedExpression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
    return downCast<WindowExpression>(expr).GetArgumentsMutable();
  }
  return downCast<FunctionExpression>(expr).GetArgumentsMutable();
}

static bool IsQualifiedStar(const ParsedExpression& expr) {
  if (!StarExpression::IsStar(expr)) {
    return false;
  }
  const auto& star = downCast<StarExpression>(expr);
  return !star.RelationName().empty() && star.ExcludeList().empty() &&
         star.ReplaceList().empty() && star.RenameList().empty();
}

static bool IsRowConstructor(const ParsedExpression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
         downCast<FunctionExpression>(expr).FunctionName() == "row";
}

std::unique_ptr<ParsedExpression> Binder::RowOfStar(
  const StarExpression& star) {
  auto column = std::make_unique<ColumnRefExpression>(star.RelationName());
  column->SetQueryLocation(star.GetQueryLocation());
  column->node = star.node;
  if (auto row = ColumnQualifier{*this}.WholeRow(*column)) {
    return row;
  }
  return column;
}

static void CollectRelations(const ParsedExpression& expr,
                             std::vector<Identifier>& relations) {
  if (expr.GetExpressionClass() == ExpressionClass::STAR) {
    relations.push_back(downCast<StarExpression>(expr).RelationName());
    return;
  }
  ParsedExpressionIterator::EnumerateChildren(
    expr,
    [&](const ParsedExpression& child) { CollectRelations(child, relations); });
}

StarExpressionType Binder::FindStarExpression(
  std::unique_ptr<ParsedExpression>& expr, StarExpression** star, bool is_root,
  bool in_columns) {
  StarExpressionType has_star = StarExpressionType::NONE;
  if (expr->GetExpressionType() == ExpressionType::OPERATOR_UNPACK) {
    auto& operator_expr = downCast<OperatorExpression>(*expr);
    auto res = FindStarExpression(operator_expr.GetChildrenMutable()[0], star,
                                  is_root, in_columns);
    if (res != StarExpressionType::STAR && res != StarExpressionType::COLUMNS) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                      ERR_MSG("UNPACK can only be used in combination with a "
                              "STAR (*) expression or COLUMNS expression"),
                      CURSOR_POS(operator_expr));
    }
    return StarExpressionType::UNPACKED;
  }
  if (expr->GetExpressionClass() == ExpressionClass::STAR) {
    auto& current_star = downCast<StarExpression>(*expr);
    if (current_star.Expression() && !current_star.IsColumns()) {
      return StarExpressionType::NONE;
    }
    if (StarExpression::IsStar(*expr)) {
      if (is_root) {
        D_ASSERT(!in_columns);
        // At the root level
        *star = &current_star;
        return StarExpressionType::STAR;
      }

      if (!in_columns) {
        // '*' can only appear inside COLUMNS or at the root level
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("STAR expression is only allowed as the root element of an "
                  "expression. Use COLUMNS(*) instead."),
          CURSOR_POS(current_star));
      }

      if (!current_star.ReplaceList().empty()) {
        // '*' inside COLUMNS can not have a REPLACE list
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("STAR expression with REPLACE list is only "
                                "allowed as the root element of COLUMNS"),
                        CURSOR_POS(current_star));
      }
      if (!current_star.RenameList().empty()) {
        // '*' inside COLUMNS can not have a REPLACE list
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("STAR expression with RENAME list is only "
                                "allowed as the root element of COLUMNS"),
                        CURSOR_POS(current_star));
      }

      // '*' expression inside a COLUMNS - convert to a constant list of strings
      // (column names)
      const auto columns = bind_context.ColumnsOfStar(current_star);
      std::vector<Value> values;
      values.reserve(columns.size());
      for (auto& column : columns) {
        values.emplace_back(NameOfColumn(column));
      }
      D_ASSERT(!values.empty());
      expr = ConstantExpression::FromValue(
        Value::LIST(LogicalType::VARCHAR, values));
      return StarExpressionType::STAR;
    }
    if (in_columns) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("COLUMNS expression is not allowed inside "
                              "another COLUMNS expression"),
                      CURSOR_POS(current_star));
    }
    in_columns = true;
    if (current_star.Expression() && current_star.RelationName().empty()) {
      std::vector<Identifier> relations;
      CollectRelations(*current_star.Expression(), relations);
      const auto is_first = [&](const Identifier& name) {
        const auto& first = relations.front();
        if (name == first || name.empty() || first.empty()) {
          return name == first;
        }
        const auto table = bind_context.GetBinding(QualifiedName{name});
        return table && table == bind_context.GetBinding(QualifiedName{first});
      };
      if (!relations.empty() && absl::c_all_of(relations, is_first)) {
        current_star.RelationNameMutable() = std::move(relations.front());
      }
    }

    if (*star) {
      // we can have multiple
      if (!(*star)->Equals(current_star)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Multiple different STAR/COLUMNS in the same "
                                "expression are not supported"),
                        CURSOR_POS(*expr));
      }
      return StarExpressionType::STAR;
    }
    *star = &current_star;
    has_star = StarExpressionType::STAR;
  }
  // the star of COUNT(tbl.*) is rewritten when the aggregate is bound
  optional_ptr<const ParsedExpression> count_star;
  if (CountedRelation(*expr)) {
    count_star = &GetFunctionArguments(*expr)[0].GetExpression();
  }
  const bool takes_rows = !in_columns && !IsRowConstructor(*expr);
  ParsedExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<ParsedExpression>& child_expr) {
      if (child_expr.get() == count_star.get()) {
        return;
      }
      if (takes_rows && IsQualifiedStar(*child_expr)) {
        child_expr = RowOfStar(downCast<StarExpression>(*child_expr));
        return;
      }
      auto res = FindStarExpression(child_expr, star, false, in_columns);
      if (res != StarExpressionType::NONE) {
        has_star = res;
      }
    });
  return has_star;
}

void Binder::ReplaceStarExpression(
  std::unique_ptr<ParsedExpression>& expr,
  std::unique_ptr<ParsedExpression>& replacement) {
  D_ASSERT(expr);
  if (StarExpression::IsColumns(*expr) || StarExpression::IsStar(*expr)) {
    D_ASSERT(replacement);
    auto alias = expr->GetAlias();
    expr = replacement->Copy();
    if (!alias.empty()) {
      expr->SetAlias(std::move(alias));
    }
    return;
  }
  ParsedExpressionIterator::EnumerateChildren(
    *expr, [&](std::unique_ptr<ParsedExpression>& child_expr) {
      ReplaceStarExpression(child_expr, replacement);
    });
}

std::string Binder::ReplaceColumnsAlias(std::string_view alias,
                                        std::string_view column_name,
                                        optional_ptr<re2::RE2> regex) {
  std::string result;
  result.reserve(alias.size());
  for (idx_t c = 0; c < alias.size(); c++) {
    if (alias[c] == '\\') {
      c++;
      if (c >= alias.size()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE),
          ERR_MSG("Unterminated backslash in COLUMNS(*) \"", alias,
                  "\" alias. Backslashes must either be escaped or followed by "
                  "a number"));
      }
      if (alias[c] == '\\') {
        result += '\\';
        continue;
      }
      if (alias[c] < '0' || alias[c] > '9') {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE),
          ERR_MSG("Invalid backslash code in COLUMNS(*) \"", alias,
                  "\" alias. Backslashes must either be escaped or followed by "
                  "a number"));
      }
      if (alias[c] == '0') {
        result += column_name;
      } else if (!regex) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_ESCAPE_SEQUENCE),
          ERR_MSG("Only the backslash escape code \\0 can be used when no "
                  "regex is supplied to COLUMNS(*)"));
      } else {
        std::string extracted;
        RE2::Extract(column_name, *regex, alias.substr(c - 1, 2), &extracted);
        result += extracted;
      }
    } else {
      result += alias[c];
    }
  }
  return result;
}

static void TryTransformStarLike(std::unique_ptr<ParsedExpression>& root,
                                 optional_ptr<DefinitionRecorder> recorder) {
  const auto belongs_to_star = [&](const FunctionExpression& call) {
    if (recorder) {
      recorder->FoundInTree(call.node);
    }
  };
  // detect "* LIKE [literal]" and similar expressions
  bool inverse = root->GetExpressionType() == ExpressionType::OPERATOR_NOT;
  auto& expr = inverse
                 ? downCast<OperatorExpression>(*root).GetChildrenMutable()[0]
                 : root;
  if (!expr) {
    return;
  }
  if (expr->GetExpressionClass() != ExpressionClass::FUNCTION) {
    return;
  }
  auto& function = downCast<FunctionExpression>(*expr);
  if (function.GetArguments().size() < 2 ||
      function.GetArguments().size() > 3) {
    return;
  }
  auto& left = function.GetArgumentsMutable()[0];
  // expression must have a star on the LHS, and a literal on the RHS
  if (left.GetExpression().GetExpressionClass() != ExpressionClass::STAR) {
    return;
  }
  auto& star = downCast<StarExpression>(*left.GetExpressionMutable());
  if (star.IsColumns()) {
    // COLUMNS(*) has different semantics
    return;
  }
  static constexpr std::string_view kSupported[]{"~~",
                                                 "!~~",
                                                 "~~~",
                                                 "!~~~",
                                                 "~~*",
                                                 "!~~*",
                                                 "regexp_full_match",
                                                 "regexp_matches",
                                                 "not_like_escape",
                                                 "ilike_escape",
                                                 "not_ilike_escape",
                                                 "like_escape"};
  if (!absl::c_linear_search(kSupported,
                             std::string_view{function.FunctionName()})) {
    if (IsQualifiedStar(star)) {
      return;
    }
    // unsupported op for * expression
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Function ",
              SQLQuotedIdentifier::ToString(function.FunctionName()),
              " cannot be applied to a star expression"),
      CURSOR_POS(*root));
  }
  belongs_to_star(function);
  function.reference = {.builtin = sdb::catalog::Kind::ScalarFunction};
  auto& right = function.GetArgumentsMutable()[1];
  if (function.FunctionName() == "regexp_full_match" && function.IsOperator()) {
    auto& prefixed =
      downCast<FunctionExpression>(*right.GetExpressionMutable());
    belongs_to_star(prefixed);
    auto pattern = std::move(prefixed.GetArgumentsMutable()[1]);
    right = std::move(pattern);
  }
  // `* SIMILAR TO '[regex]'` filters column names by regex (it becomes
  // COLUMNS('[regex]') below), so it is not the SQL SIMILAR TO predicate the
  // parser translates through similar_to_escape. Undo that translation here to
  // keep the pattern a regex -- and a constant.
  bool is_similar_to = false;
  if (right.GetExpression().GetExpressionClass() == ExpressionClass::FUNCTION) {
    auto& pattern_function =
      downCast<FunctionExpression>(*right.GetExpressionMutable());
    if (pattern_function.FunctionName() == "similar_to_escape" &&
        pattern_function.GetArguments().size() == 1 &&
        pattern_function.GetArguments()[0]
            .GetExpression()
            .GetExpressionClass() == ExpressionClass::CONSTANT) {
      belongs_to_star(pattern_function);
      right = std::move(pattern_function.GetArgumentsMutable()[0]);
      is_similar_to = true;
    }
  }
  if (right.GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
      ERR_MSG("Pattern applied to a star expression must be a constant"),
      CURSOR_POS(*root));
  }
  if (!star.RenameList().empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Rename list cannot be combined with a filtering operation"),
      CURSOR_POS(*root));
  }
  if (!star.ReplaceList().empty()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("Replace list cannot be combined with a filtering operation"),
      CURSOR_POS(*root));
  }
  auto original_alias = root->GetAlias();
  auto star_expr = std::move(left);
  std::unique_ptr<ParsedExpression> child_expr;
  if (!inverse && function.FunctionName() == "regexp_full_match" &&
      function.GetArguments().size() == 2 && star.ExcludeList().empty()) {
    // * SIMILAR TO '[regex]' is equivalent to COLUMNS('[regex]') so we can just
    // move the expression directly
    child_expr = std::move(right.GetExpressionMutable());
  } else {
    // for other expressions -> generate a columns expression
    // "* LIKE '%literal%'
    // -> COLUMNS(list_filter(*, x -> x LIKE '%literal%'))
    std::vector<std::string> named_parameters;
    named_parameters.emplace_back("__lambda_col");
    function.GetArgumentsMutable()[0] =
      FunctionArgument(std::make_unique<ColumnRefExpression>("__lambda_col"));
    function.GetArgumentsMutable()[1] = std::move(right);
    if (is_similar_to) {
      function.SetFunctionName("regexp_matches");
    }

    std::unique_ptr<ParsedExpression> lambda_body = std::move(expr);
    if (inverse) {
      std::vector<std::unique_ptr<ParsedExpression>> root_children;
      root_children.push_back(std::move(lambda_body));
      lambda_body = std::make_unique<OperatorExpression>(
        ExpressionType::OPERATOR_NOT, std::move(root_children));
    }
    auto lambda = std::make_unique<LambdaExpression>(
      std::move(named_parameters), std::move(lambda_body));

    std::vector<std::unique_ptr<ParsedExpression>> filter_children;
    filter_children.push_back(std::move(star_expr.GetExpressionMutable()));
    filter_children.push_back(std::move(lambda));
    child_expr =
      FunctionExpression::Builtin("list_filter", std::move(filter_children));
  }

  auto columns_expr = std::make_unique<StarExpression>(star.RelationName());
  columns_expr->node = star.node;
  columns_expr->IsColumnsMutable() = true;
  columns_expr->ExpressionMutable() = std::move(child_expr);
  columns_expr->SetAlias(std::move(original_alias));
  root = std::move(columns_expr);
}

optional_ptr<ParsedExpression> Binder::GetResolvedColumnExpression(
  ParsedExpression& root_expr) {
  optional_ptr<ParsedExpression> expr = &root_expr;
  while (expr) {
    if (expr->GetExpressionType() == ExpressionType::COLUMN_REF) {
      break;
    }
    if (expr->GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
      expr = downCast<OperatorExpression>(*expr).GetChildrenMutable()[0].get();
    } else {
      // unknown expression
      return nullptr;
    }
  }
  return expr;
}

static bool IsCount(const Identifier& function_name, bool distinct) {
  return function_name == "count" && !distinct;
}

static const ParsedExpression* WhatIsCounted(const ParsedExpression& expr) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::FUNCTION: {
      auto& function = downCast<FunctionExpression>(expr);
      if (!IsCount(function.FunctionName(), function.Distinct())) {
        return nullptr;
      }
      break;
    }
    case ExpressionClass::WINDOW: {
      auto& window = downCast<WindowExpression>(expr);
      if (!IsCount(window.FunctionName(), window.Distinct())) {
        return nullptr;
      }
      break;
    }
    default:
      return nullptr;
  }
  auto& arguments = GetFunctionArguments(expr);
  return arguments.size() == 1 ? &arguments[0].GetExpression() : nullptr;
}

const Identifier* Binder::CountedRelation(const ParsedExpression& expr) {
  const auto* counted = WhatIsCounted(expr);
  return counted && IsQualifiedStar(*counted)
           ? &downCast<StarExpression>(*counted).RelationName()
           : nullptr;
}

void Binder::CountRowOfOuterTable(ParsedExpression& expr) {
  const auto* counted = CountedRelation(expr);
  if (!counted) {
    return;
  }
  const QualifiedName relation{*counted};
  if (bind_context.GetBinding(relation)) {
    return;
  }
  if (const auto table = bind_context.FindNearest(relation).only) {
    GetFunctionArgumentsMutable(expr)[0] = FunctionArgument(RowOf(*table));
  }
}

//! CASE WHEN col1 IS NOT NULL OR ... OR coln IS NOT NULL THEN 1 END
static std::unique_ptr<ParsedExpression> AnyColumnNotNull(
  std::vector<std::unique_ptr<ParsedExpression>> columns) {
  std::vector<std::unique_ptr<ParsedExpression>> checks;
  checks.reserve(columns.size());
  for (auto& column : columns) {
    checks.push_back(std::make_unique<OperatorExpression>(
      ExpressionType::OPERATOR_IS_NOT_NULL, std::move(column)));
  }
  auto case_expr = std::make_unique<CaseExpression>();
  CaseCheck case_check;
  case_check.when_expr = std::make_unique<ConjunctionExpression>(
    ExpressionType::CONJUNCTION_OR, std::move(checks));
  case_check.then_expr = ConstantExpression::FromValue(Value::BIGINT(1));
  case_expr->CaseChecksMutable().push_back(std::move(case_check));
  case_expr->ElseMutable() = ConstantExpression::FromValue(Value());
  return std::move(case_expr);
}

static std::vector<std::unique_ptr<ParsedExpression>> ColumnsOfRow(
  const ParsedExpression& row, BindContext& tables) {
  std::vector<std::unique_ptr<ParsedExpression>> columns;
  if (row.GetExpressionClass() == ExpressionClass::STAR) {
    for (auto& column : tables.ColumnsOfStar(downCast<StarExpression>(row))) {
      columns.push_back(std::move(column.expression));
    }
    return columns;
  }
  for (auto& field : downCast<FunctionExpression>(row).GetArguments()) {
    columns.push_back(field.GetExpression().Copy());
  }
  return columns;
}

static std::unique_ptr<ParsedExpression> WhatCountsRows(
  Binder& binder, const Binding& table, const ParsedExpression& row,
  ExpressionBinder* reader) {
  binder.CheckRowRead(table);
  if (table.row_is_value) {
    return ColumnRefExpression::Resolved(table.GetColumnNames().front(),
                                         table.GetBindingAlias());
  }
  if (!table.IsNullExtended()) {
    return nullptr;
  }
  auto& tables = binder.bind_context;
  auto presence = tables.PresenceOf(table, reader);
  return presence ? std::move(presence)
                  : AnyColumnNotNull(ColumnsOfRow(row, tables));
}

//! Returns the argument that COUNT(tbl.*) counts, or nullptr if every row of
//! tbl is counted
static std::unique_ptr<ParsedExpression> GetCountStarArgument(
  Binder& binder, const StarExpression& star, ExpressionBinder* reader) {
  auto& bind_context = binder.bind_context;
  const QualifiedName relation{star.RelationName()};
  if (const auto table = bind_context.GetBinding(relation)) {
    return WhatCountsRows(binder, *table, star, reader);
  }
  // struct.*
  auto found = bind_context.FindColumn({.name = star.RelationName()},
                                       star.GetQueryLocation());
  if (!found.table) {
    irs::ThrowSqlError(bind_context.NotFound(relation));
  }
  if (!found.table->IsNullExtended()) {
    return nullptr;
  }
  return std::make_unique<ColumnRefExpression>(std::move(found.name),
                                               found.table->GetBindingAlias());
}

//! COUNT(tbl.*) counts every row of tbl, except for the rows that an outer join
//! NULL-extended
std::unique_ptr<ParsedExpression> Binder::TryRewriteQualifiedCountStar(
  const ParsedExpression& expr, ExpressionBinder* reader) {
  const auto* counted = WhatIsCounted(expr);
  if (!counted) {
    return nullptr;
  }
  std::unique_ptr<ParsedExpression> count_argument;
  const bool is_star = IsQualifiedStar(*counted);
  if (is_star) {
    count_argument =
      GetCountStarArgument(*this, downCast<StarExpression>(*counted), reader);
  } else {
    const auto name = TableOfRow(*counted);
    const auto table =
      name.empty() ? nullptr : bind_context.GetBinding(QualifiedNameView{name});
    if (!table) {
      return nullptr;
    }
    count_argument = WhatCountsRows(*this, *table, *counted, reader);
  }
  auto result = expr.Copy();
  if (is_star && result->GetAlias().empty()) {
    // the rewrite is an implementation detail - keep the original expression as
    // the name
    result->SetAlias(Identifier(expr.ToString()));
  }
  auto& arguments = GetFunctionArgumentsMutable(*result);
  if (count_argument) {
    arguments[0] = FunctionArgument(std::move(count_argument));
    return result;
  }
  arguments.clear();
  if (result->GetExpressionClass() == ExpressionClass::FUNCTION) {
    downCast<FunctionExpression>(*result).GetQualifiedNameMutable().name =
      Identifier{"count_star"};
  }
  return result;
}

void Binder::ExpandStarExpression(
  std::unique_ptr<ParsedExpression> expr,
  std::vector<std::unique_ptr<ParsedExpression>>& new_select_list,
  optional_ptr<std::vector<ColumnSource>> sources) {
  TryTransformStarLike(expr, GetRecorder());

  StarExpression* star = nullptr;

  //! Check the current 'expr' to find out if it contains a star-expression
  //! that needs to be expanded
  auto star_type = FindStarExpression(expr, &star, true, false);
  if (star_type == StarExpressionType::NONE) {
    // no star expression: add it as-is
    D_ASSERT(!star);
    new_select_list.push_back(std::move(expr));
    return;
  }
  D_ASSERT(star);
  //! Expand the star that we found into a new list of expressions
  auto star_list = bind_context.ColumnsOfStar(*star);

  std::unique_ptr<re2::RE2> regex;
  if (star->Expression()) {
    // COLUMNS with an expression
    // two options:
    // VARCHAR parameter <- this is a regular expression
    // LIST of VARCHAR parameters <- this is a set of columns
    TableFunctionBinder binder(*this, context);
    auto child = star->Expression()->Copy();
    ExpressionBinder::RejectArrowLambda(*child);
    auto& always_rebind = GetStatementProperties().always_require_rebind;
    const auto statement_rebinds = std::exchange(always_rebind, false);
    auto result = binder.Bind(child);
    const bool depends_on_session = always_rebind || !result->IsConsistent();
    always_rebind |= statement_rebinds;
    if (!result->IsFoldable()) {
      // cannot resolve parameters here
      if (star->Expression()->HasParameter()) {
        throw irs::ParameterNotResolved{};
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                        ERR_MSG("Unsupported expression in COLUMNS"),
                        CURSOR_POS(*star));
      }
    }
    auto val = ExpressionExecutor::EvaluateScalar(context, *result);
    if (val.type().id() == LogicalTypeId::VARCHAR) {
      // regex
      if (val.IsNull()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
          ERR_MSG("COLUMNS does not support NULL as regex argument"),
          CURSOR_POS(*star));
      }
      auto& regex_str = StringValue::Get(val);
      re2::RE2::Options options;
      options.set_thread_safe(false);
      regex = std::make_unique<re2::RE2>(regex_str, options);
      if (!regex->ok()) {
        regexp_util::ThrowPatternError(*regex);
      }
      std::vector<StarColumn> new_list;
      for (auto& column : star_list) {
        if (GetResolvedColumnExpression(*column.expression) &&
            RE2::PartialMatch(column.source.name.GetIdentifierName(), *regex)) {
          new_list.push_back(std::move(column));
        }
      }
      if (new_list.empty()) {
        std::vector<std::string> candidates;
        for (auto& column : star_list) {
          if (GetResolvedColumnExpression(*column.expression)) {
            candidates.push_back(column.source.name.GetIdentifierName());
          }
        }
        const auto candidate_message =
          candidates.empty() ? std::string()
                             : StringUtil::CandidatesErrorMessage(
                                 candidates, regex_str, "Did you mean");
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
          ERR_MSG("No matching columns found that match regex \"", regex_str,
                  "\"", candidates.empty() ? "" : "\n", candidate_message),
          CURSOR_POS(*star));
      }
      star_list = std::move(new_list);
    } else if (val.type().id() == LogicalTypeId::LIST &&
               ListType::GetChildType(val.type()).id() ==
                 LogicalTypeId::VARCHAR) {
      // list of varchar columns
      if (val.IsNull() || ListValue::GetChildren(val).empty()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                        ERR_MSG("Star expression \"", star->ToString(),
                                "\" resulted in an empty set of columns"),
                        CURSOR_POS(*star));
      }
      auto& children = ListValue::GetChildren(val);
      std::vector<StarColumn> new_list;
      // scan the list for all selected columns and construct a lookup table
      irs::containers::FlatHashMap<std::string_view, bool> selected_set;
      for (auto& child : children) {
        if (child.IsNull()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
            ERR_MSG(
              "Columns expression does not support NULL input parameters"),
            CURSOR_POS(*star));
        }
        selected_set.try_emplace(StringValue::Get(child), false);
      }
      // now check the list of all possible expressions and select which ones
      // make it in
      for (auto& column : star_list) {
        auto entry = selected_set.find(NameOfColumn(column));
        if (entry != selected_set.end()) {
          new_list.push_back(std::move(column));
          entry->second = true;
        }
      }
      // check if all expressions found a match
      for (auto& entry : selected_set) {
        if (!entry.second) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
            ERR_MSG("Column \"", entry.first,
                    "\" was selected but was not found in the FROM clause"),
            CURSOR_POS(*star));
        }
      }
      star_list = std::move(new_list);
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("COLUMNS expects either a VARCHAR argument "
                              "(regex) or a LIST of VARCHAR (list of columns)"),
                      CURSOR_POS(*star));
    }
    if (auto recorder = GetRecorder();
        recorder && depends_on_session && star->node != 0) {
      std::vector<Value> names;
      names.reserve(star_list.size());
      for (auto& column : star_list) {
        names.emplace_back(NameOfColumn(column));
      }
      recorder->Replace(star->node, ConstantExpression::FromValue(Value::LIST(
                                      LogicalType::VARCHAR, names)));
    }
  }
  //! We make a copy because we will be replacing the original star
  //! If we have identical stars that also need to be replaced
  //! This causes a heap-use-after-free or other corruption if we don't make a
  //! copy to reference instead.
  auto copied_star_p = star->Copy();
  auto& copied_star = downCast<StarExpression>(*copied_star_p);

  // now perform the replacement
  if (star_type == StarExpressionType::UNPACKED) {
    if (StarExpression::IsColumnsUnpacked(*expr)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("*COLUMNS not allowed at the root level, use COLUMNS instead"),
        CURSOR_POS(*expr));
    }
    ReplaceUnpackedStarExpression(expr, star_list, copied_star, regex.get());
    new_select_list.push_back(std::move(expr));
    return;
  }
  const bool is_columns = StarExpression::IsColumns(copied_star);
  new_select_list.reserve(new_select_list.size() + star_list.size());
  if (sources) {
    sources->resize(new_select_list.size());
    sources->reserve(new_select_list.size() + star_list.size());
  }
  for (auto& column : star_list) {
    auto new_expr = expr->Copy();
    ReplaceStarExpression(new_expr, column.expression);
    auto& source = column.source;
    if (!is_columns) {
      if (const auto& alias = copied_star.GetAlias(); !alias.empty()) {
        source.key = KeyLike(source, alias);
        source.name = alias;
      }
    } else if (!GetResolvedColumnExpression(*column.expression)) {
      source = {};
    } else {
      if (const auto pattern = new_expr->GetAlias(); !pattern.empty()) {
        const auto alias_of = [&](const Identifier& name) {
          return Identifier(ReplaceColumnsAlias(pattern.GetIdentifierName(),
                                                name.GetIdentifierName(),
                                                regex.get()));
        };
        source.name = alias_of(source.name);
        source.key = source.key.empty() || source.key.StartsWith(kHiddenColumn)
                       ? KeyLike(source, source.name)
                       : alias_of(source.key);
      }
      new_expr->SetAlias(source.name);
    }
    new_select_list.push_back(std::move(new_expr));
    if (sources) {
      sources->push_back(std::move(source));
    }
  }
}

void Binder::ExpandStarExpressions(
  std::vector<std::unique_ptr<ParsedExpression>>& select_list,
  std::vector<std::unique_ptr<ParsedExpression>>& new_select_list,
  optional_ptr<std::vector<ColumnSource>> sources) {
  for (auto& select_element : select_list) {
    ExpandStarExpression(std::move(select_element), new_select_list, sources);
  }
  if (sources && !sources->empty()) {
    sources->resize(new_select_list.size());
  }
}

}  // namespace duckdb
