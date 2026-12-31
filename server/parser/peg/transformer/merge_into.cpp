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

#include "server/parser/statement/merge_into.hpp"

#include <set>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/peg/transformer/transformer.hpp"
#include "server/parser/query_node/merge.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformMergeIntoStatement(
  PEGTransformer& transformer,
  std::optional<CommonTableExpressionMap> with_clause,
  std::unique_ptr<BaseTableRef> target_opt_alias,
  std::unique_ptr<TableRef> merge_into_using_clause,
  JoinQualifier join_qualifier,
  std::vector<std::pair<MergeActionCondition, std::unique_ptr<MergeIntoAction>>>
    merge_match,
  std::optional<ReturningClause> returning_clause) {
  auto result = std::make_unique<MergeIntoStatement>();
  auto& node = *result->node;
  if (with_clause) {
    node.cte_map = std::move(*with_clause);
  }
  node.target = std::move(target_opt_alias);
  node.source = std::move(merge_into_using_clause);
  if (join_qualifier.on_clause) {
    node.join_condition = std::move(join_qualifier.on_clause);
  } else {
    node.using_columns = join_qualifier.using_columns;
  }

  std::set<MergeActionCondition> unconditional_actions;
  for (auto& merge_match_result : merge_match) {
    auto action_condition = merge_match_result.first;
    auto& action = merge_match_result.second;
    // Once an unconditional clause has been seen for a condition type, no
    // further clauses of the same type are allowed: they would be unreachable.
    const bool is_reachable =
      action->condition ? !unconditional_actions.contains(action_condition)
                        : unconditional_actions.insert(action_condition).second;
    if (!is_reachable) {
      const auto action_condition_str =
        MergeQueryNode::ActionConditionToString(action_condition);
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG("Unconditional ", action_condition_str,
                " clause was already defined - any following ",
                action_condition_str, " clause would be unreachable"));
    }
    node.actions[action_condition].push_back(std::move(action));
  }
  if (returning_clause) {
    node.returning_list = std::move(returning_clause->list);
    node.returning_names = std::move(returning_clause->names);
  }
  return std::move(result);
}

std::unique_ptr<TableRef> PEGTransformerFactory::TransformMergeIntoUsingClause(
  PEGTransformer& transformer, std::unique_ptr<TableRef> table_ref) {
  return table_ref;
}

std::pair<MergeActionCondition, std::unique_ptr<MergeIntoAction>>
PEGTransformerFactory::TransformMatchedClause(
  PEGTransformer& transformer,
  std::optional<std::unique_ptr<ParsedExpression>> and_expression,
  std::unique_ptr<MergeIntoAction> matched_clause_action) {
  if (and_expression) {
    matched_clause_action->condition = std::move(*and_expression);
  }
  return std::pair<MergeActionCondition, std::unique_ptr<MergeIntoAction>>(
    MergeActionCondition::WHEN_MATCHED, std::move(matched_clause_action));
}

std::unique_ptr<MergeIntoAction>
PEGTransformerFactory::TransformUpdateMatchClause(
  PEGTransformer& transformer,
  std::optional<std::unique_ptr<MergeIntoAction>> update_match_info) {
  auto result = update_match_info ? std::move(*update_match_info) : nullptr;
  if (!result) {
    result = std::make_unique<MergeIntoAction>();
  }
  result->action_type = MergeActionType::MERGE_UPDATE;
  return result;
}

std::unique_ptr<MergeIntoAction>
PEGTransformerFactory::TransformUpdateMatchSetAction(
  PEGTransformer& transformer,
  std::unique_ptr<UpdateSetInfo> update_match_set_clause) {
  auto result = std::make_unique<MergeIntoAction>();
  result->update_info = std::move(update_match_set_clause);
  return result;
}

std::unique_ptr<MergeIntoAction>
PEGTransformerFactory::TransformUpdateByNameOrPosition(
  PEGTransformer& transformer, const InsertColumnOrder& by_name_or_position) {
  auto result = std::make_unique<MergeIntoAction>();
  result->column_order = by_name_or_position;
  return result;
}

std::unique_ptr<MergeIntoAction>
PEGTransformerFactory::TransformDeleteMatchClause(PEGTransformer& transformer) {
  auto result = std::make_unique<MergeIntoAction>();
  result->action_type = MergeActionType::MERGE_DELETE;
  return result;
}

std::unique_ptr<MergeIntoAction>
PEGTransformerFactory::TransformInsertMatchClause(
  PEGTransformer& transformer,
  std::optional<std::unique_ptr<MergeIntoAction>> insert_match_info) {
  auto result = insert_match_info ? std::move(*insert_match_info) : nullptr;
  if (!result) {
    result = std::make_unique<MergeIntoAction>();
  }
  result->action_type = MergeActionType::MERGE_INSERT;
  return result;
}

std::unique_ptr<MergeIntoAction>
PEGTransformerFactory::TransformInsertDefaultValues(
  PEGTransformer& transformer) {
  auto result = std::make_unique<MergeIntoAction>();
  result->default_values = true;
  return result;
}

std::unique_ptr<MergeIntoAction>
PEGTransformerFactory::TransformInsertByNameOrPosition(
  PEGTransformer& transformer,
  const std::optional<InsertColumnOrder>& by_name_or_position,
  const bool& has_result) {
  auto result = std::make_unique<MergeIntoAction>();
  if (by_name_or_position) {
    result->column_order = *by_name_or_position;
  }
  return result;
}

std::unique_ptr<MergeIntoAction>
PEGTransformerFactory::TransformInsertValuesList(
  PEGTransformer& transformer,
  const std::optional<std::vector<std::string>>& insert_column_list,
  const std::optional<InsertOverriding>& overriding,
  std::vector<std::unique_ptr<ParsedExpression>> expression) {
  auto result = std::make_unique<MergeIntoAction>();
  result->overriding = overriding.value_or(InsertOverriding::NONE);
  if (insert_column_list) {
    result->insert_columns = StringsToIdentifiers(*insert_column_list);
  }
  result->expressions = std::move(expression);
  return result;
}

std::unique_ptr<MergeIntoAction>
PEGTransformerFactory::TransformDoNothingMatchClause(
  PEGTransformer& transformer) {
  auto result = std::make_unique<MergeIntoAction>();
  result->action_type = MergeActionType::MERGE_DO_NOTHING;
  return result;
}

std::unique_ptr<MergeIntoAction>
PEGTransformerFactory::TransformErrorMatchClause(
  PEGTransformer& transformer,
  std::optional<std::unique_ptr<ParsedExpression>> expression) {
  auto result = std::make_unique<MergeIntoAction>();
  result->action_type = MergeActionType::MERGE_ERROR;
  if (expression) {
    result->expressions.push_back(std::move(*expression));
  }
  return result;
}

std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformAndExpression(
  PEGTransformer& transformer, std::unique_ptr<ParsedExpression> expression) {
  return expression;
}

std::pair<MergeActionCondition, std::unique_ptr<MergeIntoAction>>
PEGTransformerFactory::TransformNotMatchedClause(
  PEGTransformer& transformer,
  const std::optional<MergeActionCondition>& by_source_or_target,
  std::optional<std::unique_ptr<ParsedExpression>> and_expression,
  std::unique_ptr<MergeIntoAction> matched_clause_action) {
  if (and_expression) {
    matched_clause_action->condition = std::move(*and_expression);
  }
  auto action_condition =
    by_source_or_target.value_or(MergeActionCondition::WHEN_MATCHED);
  if (action_condition == MergeActionCondition::WHEN_MATCHED) {
    action_condition = MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET;
  }
  return std::pair<MergeActionCondition, std::unique_ptr<MergeIntoAction>>(
    action_condition, std::move(matched_clause_action));
}

MergeActionCondition PEGTransformerFactory::TransformBySource(
  PEGTransformer& transformer) {
  return MergeActionCondition::WHEN_NOT_MATCHED_BY_SOURCE;
}

MergeActionCondition PEGTransformerFactory::TransformByTarget(
  PEGTransformer& transformer) {
  return MergeActionCondition::WHEN_NOT_MATCHED_BY_TARGET;
}

}  // namespace duckdb
