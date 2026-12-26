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

#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {

//! Represents a subquery
class SubqueryRef : public TableRef {
 public:
  static constexpr const TableReferenceType TYPE = TableReferenceType::SUBQUERY;

 private:
  SubqueryRef();

 public:
  explicit SubqueryRef(std::unique_ptr<SelectStatement> subquery,
                       Identifier alias = Identifier());

  //! The subquery
  std::unique_ptr<SelectStatement> subquery;
  bool lateral = false;

 public:
  std::string ToString() const override;
  bool Equals(const TableRef& other_p) const override;

  std::unique_ptr<TableRef> Copy() override;

  //! Deserializes a blob back into a SubqueryRef
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& source);
};

}  // namespace duckdb
