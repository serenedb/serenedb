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

#include "server/optimizer/column_binding_replacer.hpp"
#include "server/planner/operator/join.hpp"

namespace duckdb {

class Binder;

struct PairDependentJoinPlan {
  std::unique_ptr<LogicalOperator> plan;
  BindingReplacementGraph output_replacements;
};

//! Plans the match-domain rewrite for pair-dependent FULL OUTER JOIN
//! predicates.
class PairDependentFullOuterJoinPlanner {
 public:
  static PairDependentJoinPlan Plan(Binder& binder,
                                    std::unique_ptr<Expression> condition,
                                    std::unique_ptr<LogicalOperator> left,
                                    std::unique_ptr<LogicalOperator> right,
                                    const JoinTables& tables);
};

}  // namespace duckdb
