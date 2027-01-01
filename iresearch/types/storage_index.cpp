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

idx_t StorageIndex::GetPrimaryIndex() const {
  D_ASSERT(has_index);
  return index;
}
const std::string& StorageIndex::GetFieldName() const {
  D_ASSERT(!has_index);
  return field;
}

void StorageIndex::SetPushdownExtract() {
  D_ASSERT(!IsPushdownExtract());
  index_type = StorageIndexType::PUSHDOWN_EXTRACT;
}

void StorageIndex::SetIndex(idx_t new_index) {
  D_ASSERT(has_index);
  index = new_index;
}

}  // namespace duckdb
