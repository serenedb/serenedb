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

#include <vector>

#include "iresearch/types/column_index.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/planner/column_binding.hpp"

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
  template<typename T>
  bool AllowsDownCast() const {
    return filter_type == T::TYPE;
  }
};

}  // namespace duckdb
