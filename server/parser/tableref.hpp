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

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/parser/info/sample_options.hpp"
#include "server/parser/tableref_type.hpp"
#include "server/parser/tree_delete.hpp"

namespace duckdb {

//! Represents a generic expression that returns a table.
class TableRef {
 public:
  static constexpr const TableReferenceType TYPE = TableReferenceType::INVALID;

 public:
  explicit TableRef(TableReferenceType type) : type(type) {}
  virtual ~TableRef() = default;

  QueryLocation GetQueryLocation() const { return query_location; }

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
  template<typename T>
  bool AllowsDownCast() const {
    return T::TYPE == TableReferenceType::INVALID || type == T::TYPE;
  }

 protected:
  std::string BaseToString(
    std::string result, const std::vector<Identifier>& column_name_alias) const;
  std::string AliasToString(
    const std::vector<Identifier>& column_name_alias) const;
  std::string SampleToString() const;
};

}  // namespace duckdb
