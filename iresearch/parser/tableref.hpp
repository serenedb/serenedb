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

#include "iresearch/common/common.hpp"
#include "iresearch/common/enums/tableref_type.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/tree_delete.hpp"
#include "iresearch/parser/parsed_data/sample_options.hpp"

namespace duckdb {

//! Represents a generic expression that returns a table.
class TableRef {
 public:
  static constexpr const TableReferenceType TYPE = TableReferenceType::INVALID;

 public:
  explicit TableRef(TableReferenceType type) : type(type) {}
  virtual ~TableRef() = default;

  TableReferenceType type;
  uint32_t node = 0;
  Identifier alias;
  //! Sample options (if any)
  std::unique_ptr<SampleOptions> sample;
  //! The source location in the query (if any)
  QueryLocation query_location;
  //! Aliases for the column names
  std::vector<Identifier> column_name_alias;

 public:
  //! Convert the object to a string
  virtual std::string ToString() const = 0;

  virtual bool Equals(const TableRef& other) const;
  static bool Equals(const std::unique_ptr<TableRef>& left,
                     const std::unique_ptr<TableRef>& right);

  virtual std::unique_ptr<TableRef> Copy() = 0;

  //! Copy the properties of this table ref to the target
  void CopyProperties(TableRef& target) const;

  virtual void Serialize(Serializer& serializer) const;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& deserializer);

 public:
  template<typename TARGET>
  TARGET& Cast() {
    if (type != TARGET::TYPE && TARGET::TYPE != TableReferenceType::INVALID) {
      throw InternalException(
        "Failed to cast constraint to type - constraint type mismatch");
    }
    return reinterpret_cast<TARGET&>(*this);
  }

  template<typename TARGET>
  const TARGET& Cast() const {
    if (type != TARGET::TYPE && TARGET::TYPE != TableReferenceType::INVALID) {
      throw InternalException(
        "Failed to cast constraint to type - constraint type mismatch");
    }
    return reinterpret_cast<const TARGET&>(*this);
  }

 protected:
  std::string BaseToString(
    std::string result, const std::vector<Identifier>& column_name_alias) const;
  std::string AliasToString(
    const std::vector<Identifier>& column_name_alias) const;
  std::string SampleToString() const;
};

}  // namespace duckdb
