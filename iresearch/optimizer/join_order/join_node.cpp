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

#include "iresearch/optimizer/join_order/join_node.hpp"

#include "iresearch/planner/expression/list.hpp"
#include "iresearch/planner/operator/list.hpp"

namespace duckdb {

DPJoinNode::DPJoinNode(JoinRelationSet &set)
    : set(set), join_operator(nullptr), generated_cross_product(false), is_leaf(true), left_set(set), right_set(set),
      cost(0) {
}

DPJoinNode::DPJoinNode(JoinRelationSet &set, optional_ptr<JoinOrderOperator> join_operator,
                       std::vector<std::reference_wrapper<JoinPredicate>> predicates, bool generated_cross_product, JoinRelationSet &left,
                       JoinRelationSet &right, double cost)
    : set(set), join_operator(join_operator), predicates(std::move(predicates)),
      generated_cross_product(generated_cross_product), is_leaf(false), left_set(left), right_set(right), cost(cost) {
}

} // namespace duckdb
