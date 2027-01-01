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

#include "iresearch/utils/meta/copy_of.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/parser/tableref/pivot.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

struct BoundPivotInfo {
  //! The number of group columns
  idx_t group_count;
  //! The set of types
  std::vector<LogicalType> types;
  //! The set of aggregate functions that is being executed
  std::vector<std::unique_ptr<Expression>> aggregates;

  BoundPivotInfo Copy() const {
    return {group_count, types, irs::utils::CopyOf(aggregates)};
  }

  void Serialize(Serializer& serializer) const;
};

class BoundPivotRef {
 public:
  TableIndex bind_index;
  //! The binder used to bind the child of the pivot
  std::shared_ptr<Binder> child_binder;
  //! The child node of the pivot
  BoundStatement child;
  //! The bound pivot info
  BoundPivotInfo bound_pivot;
};

}  // namespace duckdb
