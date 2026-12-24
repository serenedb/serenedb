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

#include <absl/algorithm/container.h>

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

using Expressions = std::vector<std::unique_ptr<ParsedExpression>>;

arena_ptr<TransformResultValue> SelectResult(
  PEGTransformer& transformer, std::unique_ptr<SelectNode> select) {
  return transformer.MakeResult<std::unique_ptr<SelectStatement>>(
    std::make_unique<SelectStatement>(std::move(select)));
}

}  // namespace

std::vector<PivotColumn> PEGTransformerFactory::TransformPivotOn(
  PEGTransformer& transformer, std::vector<PivotColumn> columns) {
  return columns;
}

std::vector<PivotColumn> PEGTransformerFactory::TransformPivotColumnList(
  PEGTransformer& transformer, std::vector<PivotColumn> columns) {
  for (const auto& column : columns) {
    for (const auto& expression : column.pivot_expressions) {
      const bool constant = expression->IsScalar();
      if (constant || expression->HasSubquery()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_SYNTAX_ERROR),
          ERR_MSG("Cannot pivot on ", constant ? "constant value" : "subquery",
                  " \"", expression->ToString(), "\""),
          CURSOR_POS(expression->GetQueryLocation().CursorPosition()));
      }
    }
  }
  return columns;
}

PivotColumn PEGTransformerFactory::TransformPivotColumnSubquery(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> expression,
  std::unique_ptr<SelectStatement> values) {
  PivotColumn column;
  column.pivot_expressions.push_back(std::move(expression));
  column.subquery = std::move(values->node);
  return column;
}

PivotColumn PEGTransformerFactory::TransformPivotColumnExpression(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> expression) {
  PivotColumn column;
  column.pivot_expressions.push_back(std::move(expression));
  return column;
}

void PEGTransformerFactory::InitializePivotStatementTrampoline(
  PEGTransformer& transformer, GeneratedTransformProcess& process) {
  auto& parts = process.parse_result.Cast<ListParseResult>();
  process.ReserveChildSlots(4);
  for (const idx_t part : {4, 3, 2}) {
    auto& clause = parts.Child<OptionalParseResult>(part);
    if (clause.HasResult()) {
      process.PushChild({clause.GetResult()}, part - 1);
    }
  }
  if (!process.HasPendingChild()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("PIVOT requires an ON, USING or GROUP BY clause"));
  }
  process.PushChild({parts.GetChild(1)}, 0);
}

arena_ptr<TransformResultValue>
PEGTransformerFactory::FinalizePivotStatementTrampoline(
  PEGTransformer& transformer, GeneratedTransformProcess& process) {
  auto source = process.TakeResult<std::unique_ptr<TableRef>>(0);
  std::vector<Identifier> groups;
  if (process.child_results[3]) {
    groups =
      StringsToIdentifiers(process.TakeResult<std::vector<std::string>>(3));
  }
  Expressions aggregates;
  if (process.child_results[2]) {
    aggregates = process.TakeResult<Expressions>(2);
  }

  if (!process.child_results[1]) {
    auto select = std::make_unique<SelectNode>();
    select->from_table = std::move(source);
    if (!groups.empty()) {
      GroupingSet set;
      for (auto& group : groups) {
        set.insert(ProjectionIndex(select->groups.group_expressions.size()));
        select->select_list.push_back(ColumnRefExpression::Listed(group));
        select->groups.group_expressions.push_back(
          ColumnRefExpression::Listed(std::move(group)));
      }
      select->groups.grouping_sets.push_back(std::move(set));
    }
    for (auto& aggregate : aggregates) {
      select->select_list.push_back(std::move(aggregate));
    }
    return SelectResult(transformer, std::move(select));
  }

  auto pivot = std::make_unique<PivotRef>();
  pivot->pivots = process.TakeResult<std::vector<PivotColumn>>(1);
  const auto on_data = absl::c_find_if(
    pivot->pivots, [](const PivotColumn& column) {
      return column.pivot_enum.empty() && column.entries.empty();
    });
  if (on_data != pivot->pivots.end() && transformer.pivot_on_data.empty()) {
    transformer.pivot_on_data = on_data->pivot_expressions.front()->ToString();
  }
  if (aggregates.empty()) {
    aggregates.push_back(
      std::make_unique<FunctionExpression>("count_star", Expressions{}));
  }
  pivot->source = std::move(source);
  pivot->aggregates = std::move(aggregates);
  pivot->groups = std::move(groups);
  return SelectResult(transformer, SelectNode::AllOf(std::move(pivot)));
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformPivotUsing(
  PEGTransformer& transformer,
  std::vector<std::unique_ptr<ParsedExpression>> aggregates) {
  return aggregates;
}

std::vector<std::string> PEGTransformerFactory::TransformUnpivotHeaderSingle(
  PEGTransformer& transformer, const Identifier& name) {
  return {name.GetIdentifierName()};
}

std::vector<std::string> PEGTransformerFactory::TransformUnpivotHeaderList(
  PEGTransformer& transformer, const std::vector<Identifier>& names) {
  return IdentifiersToStrings(names);
}

std::vector<std::string> PEGTransformerFactory::TransformParenthesizedNameList(
  PEGTransformer& transformer, const std::vector<Identifier>& names) {
  return IdentifiersToStrings(names);
}

std::vector<std::string> PEGTransformerFactory::TransformBareNameList(
  PEGTransformer& transformer, const std::vector<Identifier>& names) {
  return IdentifiersToStrings(names);
}

bool PEGTransformerFactory::TransformIncludeNulls(PEGTransformer& transformer) {
  return true;
}

bool PEGTransformerFactory::TransformExcludeNulls(PEGTransformer& transformer) {
  return false;
}

void PEGTransformerFactory::InitializeUnpivotStatementTrampoline(
  PEGTransformer& transformer, GeneratedTransformProcess& process) {
  auto& parts = process.parse_result.Cast<ListParseResult>();
  process.ReserveChildSlots(3);
  auto& names = parts.Child<OptionalParseResult>(4);
  if (names.HasResult()) {
    process.PushChild({names.GetResult()}, 2);
  }
  process.PushChild({parts.GetChild(3)}, 1);
  process.PushChild({parts.GetChild(1)}, 0);
}

arena_ptr<TransformResultValue>
PEGTransformerFactory::FinalizeUnpivotStatementTrampoline(
  PEGTransformer& transformer, GeneratedTransformProcess& process) {
  auto unpivot = std::make_unique<PivotRef>();
  unpivot->source = process.TakeResult<std::unique_ptr<TableRef>>(0);
  PivotColumn column;
  if (process.child_results[2]) {
    auto names = process.TakeResult<UnpivotNameValues>(2);
    column = std::move(names.column);
    unpivot->unpivot_names = std::move(names.unpivot_names);
  } else {
    column.unpivot_names.push_back("name");
    unpivot->unpivot_names.push_back("value");
  }
  for (auto& target : process.TakeResult<Expressions>(1)) {
    PivotColumnEntry entry;
    entry.alias = target->GetAlias();
    entry.expr = std::move(target);
    column.entries.push_back(std::move(entry));
  }
  unpivot->pivots.push_back(std::move(column));
  return SelectResult(transformer, SelectNode::AllOf(std::move(unpivot)));
}

UnpivotNameValues PEGTransformerFactory::TransformIntoNameValues(
  PEGTransformer& transformer, const Identifier& name,
  const std::vector<std::string>& values) {
  UnpivotNameValues result{.unpivot_names = StringsToIdentifiers(values)};
  result.column.unpivot_names.push_back(name);
  return result;
}

}  // namespace duckdb
