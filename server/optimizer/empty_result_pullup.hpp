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

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/optimizer/column_binding_replacer.hpp"

namespace duckdb {

//! The EmptyResultPullup Optimizer traverses the logical operator tree and
//! Pulls up empty operators when possible
class EmptyResultPullup : LogicalOperatorVisitor {
 public:
  EmptyResultPullup() {}

  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);

 private:
  std::unique_ptr<LogicalOperator> PullUpEmptyJoinChildren(
    std::unique_ptr<LogicalOperator> op);

  irs::containers::FlatHashSet<TableIndex> empty_ctes;
};

}  // namespace duckdb
