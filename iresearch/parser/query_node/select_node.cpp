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

#include "iresearch/parser/query_node/select_node.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

SelectNode::SelectNode()
  : QueryNode(QueryNodeType::SELECT_NODE),
    aggregate_handling(AggregateHandling::STANDARD_HANDLING) {}

std::unique_ptr<SelectNode> SelectNode::Of(
  std::unique_ptr<ParsedExpression> item, std::unique_ptr<TableRef> from) {
  auto node = std::make_unique<SelectNode>();
  node->select_list.push_back(std::move(item));
  node->from_table = std::move(from);
  return node;
}

std::unique_ptr<SelectNode> SelectNode::AllOf(std::unique_ptr<TableRef> from) {
  return Of(std::make_unique<StarExpression>(), std::move(from));
}

optional_ptr<ExpressionListRef> SelectNode::GetValuesList() const {
  const bool is_list =
    from_table && from_table->type == TableReferenceType::EXPRESSION_LIST &&
    !where_clause && !having && !qualify && !sample &&
    groups.grouping_sets.empty() &&
    aggregate_handling == AggregateHandling::STANDARD_HANDLING &&
    select_list.size() == 1 && !select_list[0]->HasAlias() &&
    select_list[0]->Equals(StarExpression());
  return is_list ? &downCast<ExpressionListRef>(*from_table) : nullptr;
}

std::string SelectNode::ToString() const {
  if (from_table && from_table->type == TableReferenceType::SHOW_REF) {
    D_ASSERT(select_list.size() == 1);
    return WithResultModifiers(
      absl::StrCat(cte_map.ToString(), from_table->ToString()));
  }
  // search for a distinct modifier
  const auto distinct = absl::StrJoin(
    modifiers, "",
    [](std::string* out, const std::unique_ptr<ResultModifier>& modifier) {
      if (modifier->type != ResultModifierType::DISTINCT_MODIFIER) {
        return;
      }
      auto& targets = downCast<DistinctModifier>(*modifier).distinct_on_targets;
      absl::StrAppend(out, "DISTINCT ", targets.empty() ? "" : "ON (",
                      absl::StrJoin(targets, ", ", ToStringFormatter()),
                      targets.empty() ? "" : ") ");
    });
  if (const auto values = GetValuesList();
      values && values->expected_names.empty() && distinct.empty()) {
    return WithResultModifiers(
      absl::StrCat(cte_map.ToString(), values->ValuesToString()));
  }
  const bool has_from =
    from_table && from_table->type != TableReferenceType::EMPTY_FROM;
  // if we are dealing with multiple grouping sets, we have to add a few
  // additional brackets
  const bool grouping_sets = groups.grouping_sets.size() > 1;
  const auto group_formatter = [&](std::string* out,
                                   const ProjectionIndex& grp) {
    out->append(groups.group_expressions[grp]->ToString());
  };
  const auto grouping_set_formatter = [&](std::string* out,
                                          const GroupingSet& grouping_set) {
    if (grouping_set.empty()) {
      out->append("()");
      return;
    }
    absl::StrAppend(out, grouping_sets ? "(" : "",
                    absl::StrJoin(grouping_set, ", ", group_formatter),
                    grouping_sets ? ")" : "");
  };
  const bool group_by_all =
    groups.grouping_sets.empty() &&
    aggregate_handling == AggregateHandling::FORCE_AGGREGATES;
  const bool has_seed = sample && sample->seed.IsValid();
  return WithResultModifiers(absl::StrCat(
    cte_map.ToString(), "SELECT ", distinct, SelectListToString(select_list),
    has_from ? " FROM " : "", has_from ? from_table->ToString() : std::string(),
    where_clause ? " WHERE " : "",
    where_clause ? where_clause->ToString() : std::string(),
    groups.grouping_sets.empty() ? "" : " GROUP BY ",
    grouping_sets ? "GROUPING SETS (" : "",
    absl::StrJoin(groups.grouping_sets, ",", grouping_set_formatter),
    grouping_sets ? ")" : "", group_by_all ? " GROUP BY ALL" : "",
    having ? " HAVING " : "", having ? having->ToString() : std::string(),
    qualify ? " QUALIFY " : "", qualify ? qualify->ToString() : std::string(),
    sample ? " USING SAMPLE " : "",
    sample ? sample->sample_size.ToString() : std::string(),
    sample && sample->is_percentage ? "%" : "", sample ? " (" : "",
    sample ? magic_enum::enum_name(sample->method) : std::string_view(),
    has_seed ? ", " : "",
    has_seed ? absl::StrCat(sample->seed.GetIndex()) : std::string_view(),
    sample ? ")" : ""));
}

bool SelectNode::Equals(const QueryNode* other_p) const {
  if (!QueryNode::Equals(other_p)) {
    return false;
  }
  if (this == other_p) {
    return true;
  }
  auto& other = downCast<SelectNode>(*other_p);

  if (aggregate_handling != other.aggregate_handling) {
    return false;
  }
  // SELECT
  if (!ParsedExpression::NamedListEquals(select_list, other.select_list)) {
    return false;
  }
  // FROM
  if (!TableRef::Equals(from_table, other.from_table)) {
    return false;
  }
  // WHERE
  if (!ParsedExpression::Equals(where_clause, other.where_clause)) {
    return false;
  }
  // GROUP BY
  if (!ParsedExpression::ListEquals(groups.group_expressions,
                                    other.groups.group_expressions)) {
    return false;
  }
  if (groups.grouping_sets != other.groups.grouping_sets) {
    return false;
  }
  if (!SampleOptions::Equals(sample.get(), other.sample.get())) {
    return false;
  }
  // HAVING
  if (!ParsedExpression::Equals(having, other.having)) {
    return false;
  }
  // QUALIFY
  if (!ParsedExpression::Equals(qualify, other.qualify)) {
    return false;
  }
  return true;
}

std::unique_ptr<QueryNode> SelectNode::Copy() const {
  auto result = std::make_unique<SelectNode>();
  result->select_list.reserve(select_list.size());
  for (auto& child : select_list) {
    result->select_list.push_back(child->Copy());
  }
  result->from_table = from_table ? from_table->Copy() : nullptr;
  result->where_clause = where_clause ? where_clause->Copy() : nullptr;
  // groups
  result->groups.group_expressions.reserve(groups.group_expressions.size());
  for (auto& group : groups.group_expressions) {
    result->groups.group_expressions.push_back(group->Copy());
  }
  result->groups.grouping_sets = groups.grouping_sets;
  result->aggregate_handling = aggregate_handling;
  result->having = having ? having->Copy() : nullptr;
  result->qualify = qualify ? qualify->Copy() : nullptr;
  result->sample = sample ? sample->Copy() : nullptr;
  this->CopyProperties(*result);
  return std::move(result);
}

void SelectNode::FinishDeserialize(const Deserializer& deserializer) {
  if (!from_table) {
    from_table = std::make_unique<EmptyTableRef>();
  }
  const ProjectionIndex count(groups.group_expressions.size());
  if (absl::c_any_of(groups.grouping_sets, [&](const GroupingSet& set) {
        return !set.empty() && *set.rbegin() >= count;
      })) {
    deserializer.ThrowInvalid(
      "A grouping set names a group that doesn't exist");
  }
}

}  // namespace duckdb
