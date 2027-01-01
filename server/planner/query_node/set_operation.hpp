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

#include "server/parser/query_node/set_operation_type.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/bound_query_node.hpp"

namespace duckdb {

//! Bound equivalent of SetOperationNode
class BoundSetOperationNode : public BoundQueryNode {
 public:
  //! The type of set operation
  SetOperationType setop_type = SetOperationType::NONE;
  //! whether the ALL modifier was used or not
  bool setop_all = false;
  //! The bound children
  std::vector<BoundStatement> bound_children;
  //! Child binders
  std::vector<std::shared_ptr<Binder>> child_binders;

  //! Index used by the set operation
  TableIndex setop_index;

 public:
  TableIndex GetRootIndex() override { return setop_index; }
};

}  // namespace duckdb
