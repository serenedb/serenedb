#include "iresearch/parser/query_node/select_node.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/parser/expression_util.hpp"
#include "iresearch/common/serializer/serializer.hpp"

namespace duckdb {

SelectNode::SelectNode()
    : QueryNode(QueryNodeType::SELECT_NODE), aggregate_handling(AggregateHandling::STANDARD_HANDLING) {
}

string SelectNode::ToString() const {
	if (from_table && from_table->type == TableReferenceType::SHOW_REF) {
		D_ASSERT(select_list.size() == 1);
		return from_table->ToString();
	}
	auto result = absl::StrCat(cte_map.ToString(), "SELECT ");

	// search for a distinct modifier
	for (idx_t modifier_idx = 0; modifier_idx < modifiers.size(); modifier_idx++) {
		if (modifiers[modifier_idx]->type == ResultModifierType::DISTINCT_MODIFIER) {
			auto &distinct_modifier = modifiers[modifier_idx]->Cast<DistinctModifier>();
			result += "DISTINCT ";
			if (!distinct_modifier.distinct_on_targets.empty()) {
				absl::StrAppend(&result, "ON (",
				                absl::StrJoin(distinct_modifier.distinct_on_targets, ", ",
				                              [](std::string *out, const unique_ptr<ParsedExpression> &target) {
					                              out->append(target->ToString());
				                              }),
				                ") ");
			}
		}
	}
	result += SelectListToString(select_list);
	if (from_table && from_table->type != TableReferenceType::EMPTY_FROM) {
		absl::StrAppend(&result, " FROM ", from_table->ToString());
	}
	if (where_clause) {
		absl::StrAppend(&result, " WHERE ", where_clause->ToString());
	}
	if (!groups.grouping_sets.empty()) {
		// if we are dealing with multiple grouping sets, we have to add a few additional brackets
		const bool grouping_sets = groups.grouping_sets.size() > 1;
		const auto group_formatter = [&](std::string *out, const ProjectionIndex &grp) {
			out->append(groups.group_expressions[grp]->ToString());
		};
		const auto grouping_set_formatter = [&](std::string *out, const GroupingSet &grouping_set) {
			if (grouping_set.empty()) {
				out->append("()");
				return;
			}
			absl::StrAppend(out, grouping_sets ? "(" : "", absl::StrJoin(grouping_set, ", ", group_formatter),
			                grouping_sets ? ")" : "");
		};
		absl::StrAppend(&result, " GROUP BY ", grouping_sets ? "GROUPING SETS (" : "",
		                absl::StrJoin(groups.grouping_sets, ",", grouping_set_formatter), grouping_sets ? ")" : "");
	} else if (aggregate_handling == AggregateHandling::FORCE_AGGREGATES) {
		result += " GROUP BY ALL";
	}
	if (having) {
		absl::StrAppend(&result, " HAVING ", having->ToString());
	}
	if (qualify) {
		absl::StrAppend(&result, " QUALIFY ", qualify->ToString());
	}
	if (sample) {
		absl::StrAppend(&result, " USING SAMPLE ", sample->sample_size.ToString(), sample->is_percentage ? "%" : "",
		                " (", magic_enum::enum_name(sample->method));
		if (sample->seed.IsValid()) {
			absl::StrAppend(&result, ", ", sample->seed.GetIndex());
		}
		result += ")";
	}

	result += ResultModifiersToString();
	return result;
}

bool SelectNode::Equals(const QueryNode *other_p) const {
	if (!QueryNode::Equals(other_p)) {
		return false;
	}
	if (this == other_p) {
		return true;
	}
	auto &other = other_p->Cast<SelectNode>();

	// SELECT
	if (!ExpressionUtil::ListEquals(select_list, other.select_list)) {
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
	if (!ParsedExpression::ListEquals(groups.group_expressions, other.groups.group_expressions)) {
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

unique_ptr<QueryNode> SelectNode::Copy() const {
	auto result = make_uniq<SelectNode>();
	for (auto &child : select_list) {
		result->select_list.push_back(child->Copy());
	}
	result->from_table = from_table ? from_table->Copy() : nullptr;
	result->where_clause = where_clause ? where_clause->Copy() : nullptr;
	// groups
	for (auto &group : groups.group_expressions) {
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

} // namespace duckdb
