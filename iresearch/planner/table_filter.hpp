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

#include "iresearch/common/column_index.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/filter_propagate_result.hpp"
#include "iresearch/planner/column_binding.hpp"

namespace duckdb {

class BaseStatistics;
class Expression;
class PhysicalOperator;
class PhysicalTableScan;

enum class TableFilterType : uint8_t {
  EXPRESSION_FILTER = 9,  // an arbitrary expression
};

//! TableFilter represents a filter pushed down into the table scan.
class TableFilter {
 public:
  explicit TableFilter(TableFilterType filter_type_p)
    : filter_type(filter_type_p) {}
  virtual ~TableFilter() = default;

  TableFilterType filter_type;

 public:
  virtual std::unique_ptr<Expression> ToExpression(
    const Expression& column) const = 0;
  virtual void Serialize(Serializer& serializer) const;

 public:
  template<typename TARGET>
  TARGET& Cast() {
    if (filter_type != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast to type - table filter type mismatch");
    }
    return reinterpret_cast<TARGET&>(*this);
  }

  template<typename TARGET>
  const TARGET& Cast() const {
    if (filter_type != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast to type - table filter type mismatch");
    }
    return reinterpret_cast<const TARGET&>(*this);
  }
};

}  // namespace duckdb
