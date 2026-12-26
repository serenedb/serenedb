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

#pragma once

#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/parser/tableref/pivotref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/utils/copy_of.hpp"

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
