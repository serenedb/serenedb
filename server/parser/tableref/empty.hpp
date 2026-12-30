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

#include "server/parser/tableref.hpp"

namespace duckdb {

class EmptyTableRef : public TableRef {
 public:
  static constexpr const TableReferenceType TYPE =
    TableReferenceType::EMPTY_FROM;

 public:
  EmptyTableRef() : TableRef(TableReferenceType::EMPTY_FROM) {}

 public:
  std::string ToString() const override { return ""; }
  bool Equals(const TableRef& other) const override {
    return TableRef::Equals(other);
  }

  std::unique_ptr<TableRef> Copy() override;

  //! Deserializes a blob back into a DummyTableRef
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& source);
};

}  // namespace duckdb
