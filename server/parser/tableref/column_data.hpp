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

#include "iresearch/utils/memory/optionally_owned_ptr.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/parser/tableref.hpp"

namespace duckdb {

//! Represents a TableReference to a materialized result
class ColumnDataRef : public TableRef {
 public:
  static constexpr const TableReferenceType TYPE =
    TableReferenceType::COLUMN_DATA;

 public:
  explicit ColumnDataRef(
    optionally_owned_ptr<ColumnDataCollection> collection_p,
    std::vector<Identifier> expected_names = std::vector<Identifier>())
    : TableRef(TableReferenceType::COLUMN_DATA),
      expected_names(std::move(expected_names)),
      collection(std::move(collection_p)) {}

 public:
  //! The set of expected names
  std::vector<Identifier> expected_names;
  //! (Optionally) the owned collection
  optionally_owned_ptr<ColumnDataCollection> collection;

 public:
  std::string ToString() const override {
    return BaseToString(collection->ToString(), expected_names);
  }
  bool Equals(const TableRef& other_p) const override;

  std::unique_ptr<TableRef> Copy() const override;

  //! Deserializes a blob back into a ColumnDataRef
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& source);
  void VerifyCollection(const Deserializer& deserializer) const;
};

optionally_owned_ptr<ColumnDataCollection> CopyCollection(
  const optionally_owned_ptr<ColumnDataCollection>& collection);

}  // namespace duckdb
