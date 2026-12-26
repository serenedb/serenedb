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

#include "iresearch/common/types/vector.hpp"
#include "iresearch/iceberg/core/expression/iceberg_transform.hpp"
#include "iresearch/iceberg/rest_catalog/objects/sort_field.hpp"
#include "iresearch/iceberg/rest_catalog/objects/sort_order.hpp"

namespace duckdb {

//! The Iceberg spec reserves sort order id 0 for the unsorted order
static constexpr int32_t UNSORTED_SORT_ORDER_ID = 0;
//! The first sort order id assigned to a table that is created sorted
static constexpr int32_t INITIAL_SORT_ORDER_ID = 1;

struct IcebergSortOrderField {
 public:
  static IcebergSortOrderField ParseFromJson(
    const rest_api_objects::SortField& field);

 public:
  //! the source id of the field (field_id)
  //! NOTE: v3 replaces 'source-id' with 'source-ids'
  int32_t source_id;
  //! used to produce values to be sorted on from the source column(s)
  //! The same as a transform for partition values
  IcebergTransform transform;
  //! "A sort direction that can either be ASC or DESC"
  std::string direction;
  //! "A null order that describes the order of null values when sorted, Can
  //! either be 'nulls-first' or 'nulls-last'"
  std::string null_order;
};

struct IcebergSortOrder {
 public:
  IcebergSortOrder(int32_t sort_order_id) : sort_order_id(sort_order_id) {}

 public:
  static IcebergSortOrder ParseFromJson(
    const rest_api_objects::SortOrder& sort_order_spec);
  bool IsSorted() const;
  rest_api_objects::SortOrder ToRESTObject() const;
  bool Equals(const IcebergSortOrder& other) const;

 public:
  int32_t sort_order_id;
  std::vector<IcebergSortOrderField> fields;
};

}  // namespace duckdb
