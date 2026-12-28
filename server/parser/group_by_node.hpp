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

#pragma once

#include <set>
#include <vector>

#include "iresearch/types/projection_index.hpp"
#include "server/parser/parsed_expression.hpp"

namespace duckdb {

using GroupingSet = std::set<ProjectionIndex>;

class GroupByNode {
 public:
  //! The total set of all group expressions
  std::vector<std::unique_ptr<ParsedExpression>> group_expressions;
  //! The different grouping sets as they map to the group expressions
  std::vector<GroupingSet> grouping_sets;

 public:
  GroupByNode Copy() {
    GroupByNode node;
    node.group_expressions.reserve(group_expressions.size());
    for (auto& expr : group_expressions) {
      node.group_expressions.push_back(expr->Copy());
    }
    node.grouping_sets = grouping_sets;
    return node;
  }
};

}  // namespace duckdb
