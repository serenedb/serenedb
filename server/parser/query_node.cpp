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

#include "server/parser/query_node.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/parser/keyword_helper.hpp"
#include "server/parser/query_node/recursive_cte.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/query_node/set_operation.hpp"

namespace duckdb {
namespace {

const RecursiveCTENode* RecursiveBody(const CommonTableExpressionInfo& cte) {
  const auto& body = cte.query_node;
  return body && body->type == QueryNodeType::RECURSIVE_CTE_NODE
           ? &downCast<RecursiveCTENode>(*body)
           : nullptr;
}

}  // namespace

void CommonTableExpressionMap::PutFirst(CommonTableExpressionMap others) {
  if (others.map.empty()) {
    return;
  }
  for (auto& cte : map) {
    others.map.insert(std::move(cte));
  }
  map = std::move(others.map);
}

std::string CommonTableExpressionMap::ToString() const {
  if (map.empty()) {
    return {};
  }
  const bool has_recursive = absl::c_any_of(
    map, [](const auto& kv) { return RecursiveBody(*kv.second) != nullptr; });
  auto result = absl::StrJoin(map, ", ", [](std::string* out, const auto& kv) {
    auto& cte = *kv.second;
    SQLIdentifierFormatter()(out, kv.first);
    if (!cte.aliases.empty()) {
      absl::StrAppend(
        out, " (", absl::StrJoin(cte.aliases, ", ", SQLIdentifierFormatter()),
        ")");
    }
    if (const auto* recursive = RecursiveBody(cte);
        recursive && !recursive->key_targets.empty()) {
      absl::StrAppend(out, " USING KEY (",
                      QueryNode::SelectListToString(recursive->key_targets),
                      ")");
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

std::string QueryNode::SelectListToString(
  const std::vector<std::unique_ptr<ParsedExpression>>& select_list) {
  return absl::StrJoin(
    select_list, ", ",
    [](std::string* out, const std::unique_ptr<ParsedExpression>& expression) {
      out->append(expression->ToString());
      if (expression->HasAlias()) {
        absl::StrAppend(out, " AS ",
                        SQLIdentifier::ToString(expression->GetAlias()));
      }
    });
}

std::string QueryNode::WithResultModifiers(std::string result) const {
  bool ordered = false;
  bool limited = false;
  for (idx_t modifier_idx = 0; modifier_idx < modifiers.size();
       modifier_idx++) {
    auto& modifier = *modifiers[modifier_idx];
    if (modifier.type == ResultModifierType::ORDER_MODIFIER) {
      auto& order_modifier = downCast<OrderModifier>(modifier);
      if (ordered || limited) {
        result = absl::StrCat("(", result, ")");
      }
      ordered = true;
      limited = false;
      absl::StrAppend(
        &result, " ORDER BY ",
        absl::StrJoin(order_modifier.orders, ", ", ToStringFormatter()));
    } else if (modifier.type == ResultModifierType::LIMIT_MODIFIER) {
      auto& limit_modifier = downCast<LimitModifier>(modifier);
      if (limited) {
        result = absl::StrCat("(", result, ")");
        ordered = false;
      }
      limited = true;
      if (limit_modifier.limit) {
        if (limit_modifier.limit_type == LimitValueType::PERCENTAGE) {
          absl::StrAppend(&result, " LIMIT (", limit_modifier.limit->ToString(),
                          ") %");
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

bool QueryNode::WritesInWith() const {
  return absl::c_any_of(cte_map.map, [](const auto& entry) {
    const auto& body = entry.second->query_node;
    if (!body) {
      return false;
    }
    switch (body->type) {
      case QueryNodeType::INSERT_QUERY_NODE:
      case QueryNodeType::UPDATE_QUERY_NODE:
      case QueryNodeType::DELETE_QUERY_NODE:
      case QueryNodeType::MERGE_QUERY_NODE:
        return true;
      default:
        return false;
    }
  });
}

bool QueryNode::Equals(const QueryNode* other) const {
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
  return absl::c_equal(
    cte_map.map, other->cte_map.map, [](const auto& left, const auto& right) {
      return left.first == right.first && left.second->Equals(*right.second);
    });
}

void QueryNode::CopyProperties(QueryNode& other) const {
  for (auto& modifier : modifiers) {
    other.modifiers.push_back(modifier->Copy());
  }
  for (auto& kv : cte_map.map) {
    other.cte_map.map[kv.first] = kv.second->Copy();
  }
}

}  // namespace duckdb
