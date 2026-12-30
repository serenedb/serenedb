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
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class StorageIndexType : uint8_t {
  FULL_READ,
  PUSHDOWN_EXTRACT,
};

struct StorageIndex {
 public:
  StorageIndex()
    : index_type(StorageIndexType::FULL_READ),
      index(COLUMN_IDENTIFIER_ROW_ID) {}
  explicit StorageIndex(idx_t index)
    : index_type(StorageIndexType::FULL_READ), index(index) {}
  StorageIndex(idx_t index, std::vector<StorageIndex> child_indexes_p)
    : index_type(StorageIndexType::FULL_READ),
      index(index),
      child_indexes(std::move(child_indexes_p)) {}
  StorageIndex(const std::string& field,
               std::vector<StorageIndex> child_indexes_p)
    : has_index(false),
      index_type(StorageIndexType::FULL_READ),
      field(field),
      child_indexes(std::move(child_indexes_p)) {}

  static StorageIndex FromColumnIndex(const ColumnIndex& column_id);

 public:
  bool HasPrimaryIndex() const { return has_index; }
  idx_t GetPrimaryIndex() const;
  const std::string& GetFieldName() const;
  bool HasType() const { return type.id() != LogicalTypeId::INVALID; }
  const LogicalType& GetType() const { return type; }
  bool HasChildren() const { return !child_indexes.empty(); }
  const StorageIndex& GetChildIndex(idx_t idx) const {
    return child_indexes[idx];
  }
  const std::vector<StorageIndex>& GetChildIndexes() const {
    return child_indexes;
  }
  void SetType(const LogicalType& type_information) { type = type_information; }
  void SetPushdownExtract();
  bool IsPushdownExtract() const {
    return index_type == StorageIndexType::PUSHDOWN_EXTRACT;
  }
  void SetIndex(idx_t new_index);

  void Serialize(Serializer& serializer) const;

 private:
  bool has_index = true;
  StorageIndexType index_type;
  idx_t index;
  std::string field;

  LogicalType type = LogicalType::INVALID;
  std::vector<StorageIndex> child_indexes;
};

}  // namespace duckdb
