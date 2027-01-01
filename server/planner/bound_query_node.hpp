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

#include "iresearch/types/table_index.hpp"
#include "server/parser/query_node.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/result_modifier.hpp"

namespace duckdb {

//! Bound equivalent of QueryNode
class BoundQueryNode {
 public:
  virtual ~BoundQueryNode() = default;

  //! The result modifiers that should be applied to this query node
  std::vector<std::unique_ptr<BoundResultModifier>> modifiers;

  //! The names returned by this QueryNode.
  std::vector<Identifier> names;
  //! The types returned by this QueryNode.
  std::vector<LogicalType> types;

 public:
  virtual TableIndex GetRootIndex() = 0;
};

}  // namespace duckdb
