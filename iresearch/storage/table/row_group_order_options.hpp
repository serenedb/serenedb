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

#include "iresearch/common/enums/order_type.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/storage/storage_index.hpp"

namespace duckdb {

class Serializer;
class Expression;

enum class OrderByStatistics : uint8_t {
  MIN,
  MAX,
};
enum class OrderByColumnType : uint8_t {
  NUMERIC,
  STRING,
};

struct RowGroupOrderOptions {
  RowGroupOrderOptions(
    const StorageIndex& column_idx_p, OrderByStatistics order_by_p,
    OrderType order_type_p, OrderByNullType null_order_p,
    OrderByColumnType column_type_p, optional_idx row_limit_p = optional_idx(),
    idx_t row_group_offset_p = 0, idx_t leading_null_group_offset_p = 0,
    bool single_order_key_p = true, optional_idx group_limit_p = optional_idx(),
    std::shared_ptr<const Expression> row_limit_expression_p = nullptr,
    std::shared_ptr<const Expression> row_offset_expression_p = nullptr)
    : column_idx(column_idx_p),
      order_by(order_by_p),
      order_type(order_type_p),
      null_order(null_order_p),
      column_type(column_type_p),
      row_limit(row_limit_p),
      row_group_offset(row_group_offset_p),
      leading_null_group_offset(leading_null_group_offset_p),
      single_order_key(single_order_key_p),
      group_limit(group_limit_p),
      row_limit_expression(std::move(row_limit_expression_p)),
      row_offset_expression(std::move(row_offset_expression_p)) {}

  const StorageIndex column_idx;
  const OrderByStatistics order_by;
  const OrderType order_type;
  const OrderByNullType null_order;
  const OrderByColumnType column_type;
  const optional_idx row_limit;
  const idx_t row_group_offset;
  const idx_t leading_null_group_offset;
  const bool single_order_key;
  const optional_idx group_limit;
  std::shared_ptr<const Expression> row_limit_expression;
  std::shared_ptr<const Expression> row_offset_expression;
  bool keeps_any_groups = false;
  idx_t cost_above = 0;
  double rows_per_group = 0;

  void Serialize(Serializer& serializer) const;
};

}  // namespace duckdb
