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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

enum class ColumnIndexType : uint8_t {
  INVALID,
  //! Regular column index, refers to a column in its entirety
  FULL_READ,
  //! This index references a struct/variant field that MUST be extracted by the
  //! scan and emitted directly
  PUSHDOWN_EXTRACT,
};

struct ColumnIndex {
 public:
  //! FIXME: this initializes the index to COLUMN_IDENTIFIER_ROW_ID (same
  //! numeric representation as INVALID_INDEX)
  ColumnIndex()
    : index_type(ColumnIndexType::FULL_READ),
      index(DConstants::INVALID_INDEX) {}
  explicit ColumnIndex(idx_t index)
    : index_type(ColumnIndexType::FULL_READ),
      index(index),
      type(LogicalType::INVALID) {}
  explicit ColumnIndex(const std::string& field)
    : has_index(false),
      index_type(ColumnIndexType::FULL_READ),
      field(field),
      type(LogicalType::INVALID) {}

  ColumnIndex(idx_t index, std::vector<ColumnIndex> child_indexes_p)
    : index_type(ColumnIndexType::FULL_READ),
      index(index),
      child_indexes(std::move(child_indexes_p)) {}
  ColumnIndex(const std::string& field,
              std::vector<ColumnIndex> child_indexes_p)
    : has_index(false),
      index_type(ColumnIndexType::FULL_READ),
      field(field),
      child_indexes(std::move(child_indexes_p)) {}

 public:
  inline bool operator==(const ColumnIndex& rhs) const {
    if (has_index != rhs.has_index) {
      return false;
    }
    if (has_index) {
      if (index != rhs.index) {
        return false;
      }
    } else {
      if (field != rhs.field) {
        return false;
      }
    }
    if (type != rhs.type) {
      return false;
    }
    if (index_type != rhs.index_type) {
      return false;
    }

    if (child_indexes.size() != rhs.child_indexes.size()) {
      return false;
    }
    for (idx_t i = 0; i < child_indexes.size(); i++) {
      auto& a = child_indexes[i];
      auto& b = rhs.child_indexes[i];
      if (a != b) {
        return false;
      }
    }
    return true;
  }
  bool operator<(const ColumnIndex& rhs) const {
    //! FIXME: does it make sense to check children here?
    return index < rhs.index;
  }
  template<typename H>
  friend H AbslHashValue(H state, const ColumnIndex& value) {
    state = H::combine(std::move(state), value.type, value.index_type,
                       value.child_indexes, value.has_index);
    return value.has_index ? H::combine(std::move(state), value.index)
                           : H::combine(std::move(state), value.field);
  }

 public:
  bool HasPrimaryIndex() const { return has_index; }
  idx_t GetPrimaryIndex() const {
    if (!has_index) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Attempted to get the primary index (numeric) for an index "
                "that consists of a field identifier (string: ",
                field, ")"));
    }
    return index;
  }
  const std::string& GetFieldName() const {
    if (has_index) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Attempted to get the field identifier (string) for an index "
                "that consists of a primary index (numeric: ",
                index, ")"));
    }
    return field;
  }
  bool HasChildren() const { return !child_indexes.empty(); }
  bool HasType() const { return type.id() != LogicalTypeId::INVALID; }
  idx_t ChildIndexCount() const { return child_indexes.size(); }
  const ColumnIndex& GetChildIndex(idx_t idx) const {
    return child_indexes[idx];
  }
  ColumnIndex& GetChildIndex(idx_t idx) { return child_indexes[idx]; }
  const std::vector<ColumnIndex>& GetChildIndexes() const {
    return child_indexes;
  }
  std::vector<ColumnIndex>& GetChildIndexesMutable() { return child_indexes; }

  ColumnIndex RemapRootIndex(idx_t new_index) const {
    auto res = *this;
    if (!has_index) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Can't perform 'RemapRootIndex' on ColumnIndex "
                              "without a primary index!"));
    }
    res.index = new_index;
    return res;
  }

  bool IsPushdownExtract() const {
    return index_type == ColumnIndexType::PUSHDOWN_EXTRACT;
  }
  void SetType(const LogicalType& type_information) { type = type_information; }
  void SetPushdownExtract() {
    if (!HasType()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Can't set pushdown-extract on a ColumnIndex "
                              "without type information"));
    }
    if (child_indexes.size() != 1) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Can't set pushdown-extract on a ColumnIndex with ",
                child_indexes.size(), " children, expected 1"));
    }
    index_type = ColumnIndexType::PUSHDOWN_EXTRACT;
  }
  void SetPushdownExtractType(
    const LogicalType& type_information,
    optional_ptr<const LogicalType> cast_type = nullptr);
  const LogicalType& GetScanType() const;
  const LogicalType& GetType() const;
  void AddChildIndex(ColumnIndex new_index) {
    this->child_indexes.push_back(std::move(new_index));
  }
  bool IsRowIdColumn() const;
  bool IsRowNumberColumn() const;
  bool IsEmptyColumn() const;
  bool IsVirtualColumn() const {
    return has_index && index >= VIRTUAL_COLUMN_START;
  }
  void VerifySinglePath() const;
  bool IsChildPathOf(const ColumnIndex& path) const;

  std::string GetName(const std::string& column_name) const;

 public:
  void Serialize(Serializer& serializer) const;

 private:
  //! The column/field index (if structured type)
  bool has_index = true;
  //! The type of index, controlling how it's interpreted
  ColumnIndexType index_type;
  idx_t index;
  //! The column/field name (if semi-structured type)
  std::string field;

  //! The logical type of the column this references (if pushdown extract)
  LogicalType type = LogicalType::INVALID;
  std::vector<ColumnIndex> child_indexes;
};

}  // namespace duckdb
