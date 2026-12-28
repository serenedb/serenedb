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

#include "iresearch/types/storage_index.hpp"

namespace duckdb {

StorageIndex::StorageIndex()
  : has_index(true),
    index_type(StorageIndexType::FULL_READ),
    index(COLUMN_IDENTIFIER_ROW_ID) {}
StorageIndex::StorageIndex(idx_t index)
  : has_index(true), index_type(StorageIndexType::FULL_READ), index(index) {}
StorageIndex::StorageIndex(idx_t index,
                           std::vector<StorageIndex> child_indexes_p)
  : has_index(true),
    index_type(StorageIndexType::FULL_READ),
    index(index),
    child_indexes(std::move(child_indexes_p)) {}
StorageIndex::StorageIndex(const std::string& field,
                           std::vector<StorageIndex> child_indexes_p)
  : has_index(false),
    index_type(StorageIndexType::FULL_READ),
    field(field),
    child_indexes(std::move(child_indexes_p)) {}

StorageIndex StorageIndex::FromColumnIndex(const ColumnIndex& column_id) {
  std::vector<StorageIndex> result;
  for (auto& child_id : column_id.GetChildIndexes()) {
    result.push_back(StorageIndex::FromColumnIndex(child_id));
  }
  StorageIndex storage_index;
  if (column_id.HasPrimaryIndex()) {
    storage_index =
      StorageIndex(column_id.GetPrimaryIndex(), std::move(result));
  } else {
    storage_index = StorageIndex(column_id.GetFieldName(), std::move(result));
  }
  if (column_id.HasType()) {
    storage_index.SetType(column_id.GetType());
  }
  if (column_id.IsPushdownExtract()) {
    storage_index.SetPushdownExtract();
  }
  return storage_index;
}

bool StorageIndex::HasPrimaryIndex() const { return has_index; }
idx_t StorageIndex::GetPrimaryIndex() const {
  D_ASSERT(has_index);
  return index;
}
const std::string& StorageIndex::GetFieldName() const {
  D_ASSERT(!has_index);
  return field;
}
bool StorageIndex::HasType() const {
  return type.id() != LogicalTypeId::INVALID;
}
const LogicalType& StorageIndex::GetType() const { return type; }
bool StorageIndex::HasChildren() const { return !child_indexes.empty(); }
const StorageIndex& StorageIndex::GetChildIndex(idx_t idx) const {
  return child_indexes[idx];
}
const std::vector<StorageIndex>& StorageIndex::GetChildIndexes() const {
  return child_indexes;
}
void StorageIndex::SetType(const LogicalType& type_information) {
  type = type_information;
}
void StorageIndex::SetPushdownExtract() {
  D_ASSERT(!IsPushdownExtract());
  index_type = StorageIndexType::PUSHDOWN_EXTRACT;
}
bool StorageIndex::IsPushdownExtract() const {
  return index_type == StorageIndexType::PUSHDOWN_EXTRACT;
}
void StorageIndex::SetIndex(idx_t new_index) {
  D_ASSERT(has_index);
  index = new_index;
}

}  // namespace duckdb
