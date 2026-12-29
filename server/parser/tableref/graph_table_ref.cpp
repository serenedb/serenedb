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

#include "server/parser/tableref/graph_table_ref.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <magic_enum/magic_enum.hpp>
#include <string_view>

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/copy_of.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/parser/expression/columnref.hpp"
#include "server/parser/expression/function.hpp"

namespace duckdb {
namespace {

void AppendPath(std::string& result,
                const std::vector<GraphElementPattern>& path);

void AppendElement(std::string& result, const GraphElementPattern& element) {
  std::string_view open = "(";
  std::string_view close = ")";
  switch (element.kind) {
    case GraphElementPatternKind::VERTEX:
    case GraphElementPatternKind::NESTED_PATH:
      break;
    case GraphElementPatternKind::EDGE_LEFT:
      open = "<-[";
      close = "]-";
      break;
    case GraphElementPatternKind::EDGE_RIGHT:
      open = "-[";
      close = "]->";
      break;
    case GraphElementPatternKind::EDGE_ANY:
      open = "-[";
      close = "]-";
      break;
  }
  absl::StrAppend(&result, open);
  std::string_view separator;
  if (!element.variable.empty()) {
    absl::StrAppend(&result, SQLIdentifier::ToString(element.variable));
    separator = " ";
  }
  if (element.labels) {
    absl::StrAppend(&result, separator, "IS ", element.labels->ToString());
    separator = " ";
  }
  if (element.kind == GraphElementPatternKind::NESTED_PATH) {
    absl::StrAppend(&result, separator);
    AppendPath(result, element.path);
    separator = " ";
  }
  if (element.where_clause) {
    absl::StrAppend(&result, separator, "WHERE ",
                    element.where_clause->ToString());
    separator = " ";
  }
  if (element.cost) {
    absl::StrAppend(&result, separator, "COST ", element.cost->ToString());
  }
  absl::StrAppend(&result, close);
  if (element.questioned) {
    absl::StrAppend(&result, "?");
  } else if (element.IsQuantified()) {
    absl::StrAppend(&result, "{", element.min_count.GetIndex(), ",");
    if (element.max_count.IsValid()) {
      absl::StrAppend(&result, element.max_count.GetIndex());
    }
    absl::StrAppend(&result, "}");
  }
}

void AppendPath(std::string& result,
                const std::vector<GraphElementPattern>& path) {
  const GraphElementPattern* previous = nullptr;
  for (const auto& element : path) {
    if (previous && previous->IsEdge() && element.IsEdge()) {
      absl::StrAppend(&result, " ");
    }
    AppendElement(result, element);
    previous = &element;
  }
}

bool PathEquals(const std::vector<GraphElementPattern>& left,
                const std::vector<GraphElementPattern>& right) {
  return absl::c_equal(
    left, right, [](const auto& a, const auto& b) { return a.Equals(b); });
}

std::string SourceToString(const GraphTableRef& table) {
  auto source = table.graph_name.ToString();
  for (const auto& function : table.functions) {
    const auto& call = downCast<FunctionExpression>(*function);
    const auto& name = call.GetQualifiedName();
    source = absl::StrCat(
      call.IsBuiltin() ? name.ToBuiltinString() : name.ToString(), "(", source,
      call.GetArguments().empty() ? "" : ", ",
      absl::StrJoin(call.GetArguments(), ", ",
                    [](std::string* out, const FunctionArgument& argument) {
                      absl::StrAppend(out, argument.ToString());
                    }),
      ")");
  }
  return source;
}

const FunctionArgument* FindGraphArgument(
  const std::vector<FunctionArgument>& arguments) {
  if (!arguments.empty() && !arguments.front().HasName()) {
    return &arguments.front();
  }
  const auto found =
    absl::c_find_if(arguments, [](const FunctionArgument& argument) {
      return absl::EqualsIgnoreCase(argument.GetName(), kGraphArgument);
    });
  return found == arguments.end() ? nullptr : &*found;
}

std::string OperandToString(const GraphLabelExpression& operand) {
  return operand.kind == GraphLabelExpressionKind::NAME
           ? operand.ToString()
           : absl::StrCat("(", operand.ToString(), ")");
}

}  // namespace

std::string GraphPathPrefix::ToString() const {
  std::vector<std::string> words;
  switch (search) {
    case GraphPathSearch::ALL:
      break;
    case GraphPathSearch::ANY:
      words.push_back(absl::StrCat("ANY ", count));
      break;
    case GraphPathSearch::ANY_SHORTEST:
      words.emplace_back("ANY SHORTEST");
      break;
    case GraphPathSearch::ANY_CHEAPEST:
      words.emplace_back("ANY CHEAPEST");
      break;
    case GraphPathSearch::ALL_SHORTEST:
      words.emplace_back("ALL SHORTEST");
      break;
    case GraphPathSearch::SHORTEST:
    case GraphPathSearch::SHORTEST_GROUP:
      words.push_back(absl::StrCat("SHORTEST ", count));
      break;
  }
  if (mode != GraphPathMode::WALK) {
    words.emplace_back(magic_enum::enum_name(mode));
  }
  if (search == GraphPathSearch::SHORTEST_GROUP) {
    words.emplace_back("GROUP");
  }
  return absl::StrJoin(words, " ");
}

std::string GraphLabelExpression::ToString() const {
  const auto join = [&](std::string_view separator) {
    return absl::StrJoin(
      children, separator,
      [](std::string* out, const GraphLabelExpression& child) {
        absl::StrAppend(out, child.kind == GraphLabelExpressionKind::NEGATION
                               ? child.ToString()
                               : OperandToString(child));
      });
  };
  switch (kind) {
    case GraphLabelExpressionKind::NAME:
      return SQLIdentifier::ToString(name);
    case GraphLabelExpressionKind::WILDCARD:
      return "%";
    case GraphLabelExpressionKind::NEGATION:
      return absl::StrCat("!", OperandToString(children.front()));
    case GraphLabelExpressionKind::CONJUNCTION:
      return join("&");
    case GraphLabelExpressionKind::DISJUNCTION:
      return join("|");
  }
}

GraphElementPattern GraphElementPattern::Copy() const {
  GraphElementPattern result;
  result.kind = kind;
  result.questioned = questioned;
  result.variable = variable;
  result.labels = labels;
  result.where_clause = irs::utils::CopyOf(where_clause);
  result.cost = irs::utils::CopyOf(cost);
  result.min_count = min_count;
  result.max_count = max_count;
  result.path = irs::utils::CopyOf(path);
  return result;
}

bool GraphElementPattern::Equals(const GraphElementPattern& other) const {
  return kind == other.kind && questioned == other.questioned &&
         variable == other.variable && labels == other.labels &&
         ParsedExpression::Equals(where_clause, other.where_clause) &&
         ParsedExpression::Equals(cost, other.cost) &&
         min_count == other.min_count && max_count == other.max_count &&
         PathEquals(path, other.path);
}

GraphPathPattern GraphPathPattern::Copy() const {
  return {.variable = variable,
          .prefix = prefix,
          .elements = irs::utils::CopyOf(elements)};
}

bool GraphPathPattern::Equals(const GraphPathPattern& other) const {
  return variable == other.variable && prefix == other.prefix &&
         PathEquals(elements, other.elements);
}

std::string GraphTableRows::ToString() const {
  const auto list = [](const std::vector<Identifier>& names) {
    return absl::StrCat(
      " (",
      absl::StrJoin(names, ", ",
                    [](std::string* out, const Identifier& name) {
                      absl::StrAppend(out, SQLIdentifier::ToString(name));
                    }),
      ")");
  };
  auto result = absl::StrCat("ONE ROW PER ", magic_enum::enum_name(kind));
  if (!variables.empty()) {
    absl::StrAppend(&result, list(variables));
  }
  if (!paths.empty()) {
    absl::StrAppend(&result, " IN", list(paths));
  }
  return result;
}

const ColumnRefExpression* GraphTableRef::FindGraphName(
  const FunctionExpression& call) {
  const auto* graph = FindGraphArgument(call.GetArguments());
  if (!graph) {
    return nullptr;
  }
  const auto& argument = graph->GetExpression();
  switch (argument.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF:
      return &downCast<ColumnRefExpression>(argument);
    case ExpressionClass::FUNCTION:
      return FindGraphName(downCast<FunctionExpression>(argument));
    default:
      return nullptr;
  }
}

std::unique_ptr<GraphTableRef> GraphTableRef::OfCall(
  const TableFunctionRef& call) {
  auto result = std::make_unique<GraphTableRef>();
  call.CopyProperties(*result);
  result->SetSource(call.function->Copy());
  return result;
}

void GraphTableRef::SetSource(std::unique_ptr<ParsedExpression> source) {
  const auto& written = downCast<FunctionExpression>(*source);
  const auto* graph = FindGraphName(written);
  if (!graph) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("the first argument of ", written.FunctionName(),
              " must be a property graph"),
      ERR_HINT("Write the name of a property graph or a call of a graph "
               "function that gives properties to its elements."),
      CURSOR_POS(written.GetQueryLocation().CursorPosition()));
  }
  graph_name = QualifiedName::FromParts(graph->ColumnNames());
  while (source->GetExpressionClass() == ExpressionClass::FUNCTION) {
    auto& arguments =
      downCast<FunctionExpression>(*source).GetArgumentsMutable();
    const auto position =
      arguments.begin() + (FindGraphArgument(arguments) - arguments.data());
    auto next = std::move(position->GetExpressionMutable());
    arguments.erase(position);
    functions.push_back(std::exchange(source, std::move(next)));
  }
  absl::c_reverse(functions);
}

Identifier GraphTableRef::AliasOrDefault() const {
  if (!alias.empty()) {
    return alias;
  }
  return IsCall()
           ? downCast<FunctionExpression>(*functions.back()).FunctionName()
           : Identifier{"graph_table"};
}

std::string GraphTableRef::ToString() const {
  if (IsCall()) {
    return BaseToString(SourceToString(*this), column_name_alias);
  }
  auto result = absl::StrCat(
    "GRAPH_TABLE (", SourceToString(*this), " MATCH ",
    match_mode == GraphMatchMode::DIFFERENT_EDGES ? "DIFFERENT EDGES " : "",
    absl::StrJoin(
      path_patterns, ", ", [](std::string* out, const GraphPathPattern& path) {
        if (!path.variable.empty()) {
          absl::StrAppend(out, SQLIdentifier::ToString(path.variable), " = ");
        }
        if (path.prefix != GraphPathPrefix{}) {
          absl::StrAppend(out, path.prefix.ToString(), " ");
        }
        AppendPath(*out, path.elements);
      }));
  if (keep != GraphPathPrefix{}) {
    absl::StrAppend(&result, " KEEP ", keep.ToString());
  }
  if (where_clause) {
    absl::StrAppend(&result, " WHERE ", where_clause->ToString());
  }
  if (rows != GraphTableRows{}) {
    absl::StrAppend(&result, " ", rows.ToString());
  }
  absl::StrAppend(
    &result, " COLUMNS (",
    absl::StrJoin(
      columns, ", ",
      [](std::string* out, const std::unique_ptr<ParsedExpression>& column) {
        absl::StrAppend(out, column->ToString());
        if (!column->GetAlias().empty()) {
          absl::StrAppend(out, " AS ",
                          SQLIdentifier::ToString(column->GetAlias()));
        }
      }),
    "))");
  return BaseToString(std::move(result), column_name_alias);
}

bool GraphTableRef::Equals(const TableRef& other_ref) const {
  if (!TableRef::Equals(other_ref)) {
    return false;
  }
  const auto& other = downCast<GraphTableRef>(other_ref);
  return graph_name == other.graph_name && match_mode == other.match_mode &&
         ParsedExpression::ListEquals(functions, other.functions) &&
         absl::c_equal(
           path_patterns, other.path_patterns,
           [](const auto& a, const auto& b) { return a.Equals(b); }) &&
         keep == other.keep && rows == other.rows &&
         ParsedExpression::Equals(where_clause, other.where_clause) &&
         ParsedExpression::ListEquals(columns, other.columns);
}

std::unique_ptr<TableRef> GraphTableRef::Copy() {
  auto copy = std::make_unique<GraphTableRef>();
  copy->graph_name = graph_name;
  copy->functions = irs::utils::CopyOf(functions);
  copy->match_mode = match_mode;
  copy->path_patterns = irs::utils::CopyOf(path_patterns);
  copy->keep = keep;
  copy->where_clause = irs::utils::CopyOf(where_clause);
  copy->rows = rows;
  copy->columns = irs::utils::CopyOf(columns);
  copy->reference = reference;
  copy->parts = parts;
  CopyProperties(*copy);
  return copy;
}

}  // namespace duckdb
