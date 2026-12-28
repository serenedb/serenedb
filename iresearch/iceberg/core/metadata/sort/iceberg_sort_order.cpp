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

#include "iresearch/iceberg/core/metadata/sort/iceberg_sort_order.hpp"

#include "iresearch/utils/containers/reserve.hpp"

namespace duckdb {

IcebergSortOrderField IcebergSortOrderField::ParseFromJson(
  const rest_api_objects::SortField& field) {
  IcebergSortOrderField result;
  result.source_id = field.source_id;
  result.transform = field.transform.value;
  result.direction = field.direction.value;
  result.null_order = field.null_order.value;
  return result;
}

IcebergSortOrder IcebergSortOrder::ParseFromJson(
  const rest_api_objects::SortOrder& sort_order_spec) {
  IcebergSortOrder result(sort_order_spec.order_id);
  irs::containers::ReserveMore(result.fields, sort_order_spec.fields.size());
  for (auto& field : sort_order_spec.fields) {
    result.fields.push_back(IcebergSortOrderField::ParseFromJson(field));
  }

  return result;
}

bool IcebergSortOrder::Equals(const IcebergSortOrder& other) const {
  if (other.fields.size() != fields.size()) {
    return false;
  }
  for (idx_t i = 0; i < other.fields.size(); i++) {
    //! Compare source ids
    if (other.fields[i].source_id != fields[i].source_id) {
      return false;
    }
    //! Compare transforms
    if (other.fields[i].transform.RawType() != fields[i].transform.RawType()) {
      return false;
    }
    //! Compare transforms
    if (other.fields[i].direction != fields[i].direction) {
      return false;
    }
    if (other.fields[i].null_order != fields[i].null_order) {
      return false;
    }
  }
  return true;
}

bool IcebergSortOrder::IsSorted() const { return !fields.empty(); }

rest_api_objects::SortOrder IcebergSortOrder::ToRESTObject() const {
  rest_api_objects::SortOrder result;
  result.order_id = sort_order_id;
  result.fields.reserve(fields.size());
  for (const auto& field : fields) {
    auto& added = result.fields.emplace_back();
    added.source_id = field.source_id;
    added.transform.value = field.transform.RawType();
    added.direction.value = field.direction;
    added.null_order.value = field.null_order;
  }
  return result;
}

}  // namespace duckdb
