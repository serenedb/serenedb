#include "iresearch/parser/query_node.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/query_node/recursive_cte_node.hpp"
#include "iresearch/parser/query_node/cte_node.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/stack_depth.hpp"
namespace duckdb {

CommonTableExpressionMap::CommonTableExpressionMap() {
}

string CommonTableExpressionMap::ToString() const {
	if (map.empty()) {
		return string();
	}
	const bool has_recursive = absl::c_any_of(map, [](const auto &kv) {
		return kv.second->query_node && kv.second->query_node->type == QueryNodeType::RECURSIVE_CTE_NODE;
	});
	const auto alias_formatter = [](std::string *out, const Identifier &alias) {
		out->append(SQLIdentifier::ToString(alias));
	};
	const auto key_target_formatter = [](std::string *out, const unique_ptr<ParsedExpression> &target) {
		out->append(target->ToString());
		if (target->HasAlias()) {
			absl::StrAppend(out, " AS ", SQLIdentifier::ToString(target->GetAlias()));
		}
	};
	auto result = absl::StrJoin(map, ", ", [&](std::string *out, const auto &kv) {
		auto &cte = *kv.second;
		out->append(SQLIdentifier::ToString(kv.first));
		if (!cte.aliases.empty()) {
			absl::StrAppend(out, " (", absl::StrJoin(cte.aliases, ", ", alias_formatter), ")");
		}
		if (!cte.key_targets.empty()) {
			absl::StrAppend(out, " USING KEY (", absl::StrJoin(cte.key_targets, ", ", key_target_formatter), ") ");
		}
		if (cte.materialized == CTEMaterialize::CTE_MATERIALIZE_ALWAYS) {
			out->append(" AS MATERIALIZED (");
		} else if (cte.materialized == CTEMaterialize::CTE_MATERIALIZE_NEVER) {
			out->append(" AS NOT MATERIALIZED (");
		} else {
			out->append(" AS (");
		}
		D_ASSERT(cte.query_node);
		absl::StrAppend(out, cte.query_node->ToString(), ")");
	});
	return absl::StrCat(has_recursive ? "WITH RECURSIVE " : "WITH ", result, " ");
}

string QueryNode::SelectListToString(const vector<unique_ptr<ParsedExpression>> &select_list) {
	return absl::StrJoin(select_list, ", ", [](std::string *out, const unique_ptr<ParsedExpression> &expression) {
		out->append(expression->ToString());
		if (expression->HasAlias()) {
			absl::StrAppend(out, " AS ", SQLIdentifier::ToString(expression->GetAlias()));
		}
	});
}

string QueryNode::ResultModifiersToString() const {
	string result;
	for (idx_t modifier_idx = 0; modifier_idx < modifiers.size(); modifier_idx++) {
		auto &modifier = *modifiers[modifier_idx];
		if (modifier.type == ResultModifierType::ORDER_MODIFIER) {
			auto &order_modifier = modifier.Cast<OrderModifier>();
			absl::StrAppend(&result, " ORDER BY ",
			                absl::StrJoin(order_modifier.orders, ", ", [](std::string *out, const OrderByNode &order) {
				                out->append(order.ToString());
			                }));
		} else if (modifier.type == ResultModifierType::LIMIT_MODIFIER) {
			auto &limit_modifier = modifier.Cast<LimitModifier>();
			if (limit_modifier.limit) {
				if (limit_modifier.limit_type == LimitValueType::PERCENTAGE) {
					absl::StrAppend(&result, " LIMIT (", limit_modifier.limit->ToString(), ") %");
				} else {
					absl::StrAppend(&result, " LIMIT ", limit_modifier.limit->ToString());
				}
			}
			if (limit_modifier.offset) {
				absl::StrAppend(&result, " OFFSET ", limit_modifier.offset->ToString());
			}
		}
	}
	return result;
}

bool QueryNode::Equals(const QueryNode *other) const {
	StackDepth::Check();
	if (!other) {
		return false;
	}
	if (this == other) {
		return true;
	}
	if (other->type != this->type) {
		return false;
	}

	if (modifiers.size() != other->modifiers.size()) {
		return false;
	}
	for (idx_t i = 0; i < modifiers.size(); i++) {
		if (!modifiers[i]->Equals(*other->modifiers[i])) {
			return false;
		}
	}
	// WITH clauses (CTEs)
	if (cte_map.map.size() != other->cte_map.map.size()) {
		return false;
	}

	for (auto &entry : cte_map.map) {
		auto other_entry = other->cte_map.map.find(entry.first);
		if (other_entry == other->cte_map.map.end()) {
			return false;
		}

		if (entry.second->aliases != other->cte_map.map.at(entry.first)->aliases) {
			return false;
		}
		if (!ParsedExpression::ListEquals(entry.second->key_targets, other_entry->second->key_targets)) {
			return false;
		}
		if (!ParsedExpression::ListEquals(entry.second->payload_aggregates, other_entry->second->payload_aggregates)) {
			return false;
		}
		if (!entry.second->query_node ||
		    !entry.second->query_node->Equals(other->cte_map.map.at(entry.first)->query_node.get())) {
			return false;
		}
	}
	return true;
}

void QueryNode::CopyProperties(QueryNode &other) const {
	for (auto &modifier : modifiers) {
		other.modifiers.push_back(modifier->Copy());
	}
	for (auto &kv : cte_map.map) {
		other.cte_map.map[kv.first] = kv.second->Copy();
	}
}

} // namespace duckdb
