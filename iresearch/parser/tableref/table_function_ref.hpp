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

#include "iresearch/common/enums/ordinality_request_type.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/reference.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref.hpp"

namespace duckdb {

struct TableFunctionInfo;

//! Represents a Table producing function
class TableFunctionRef : public TableRef {
 public:
  static constexpr const TableReferenceType TYPE =
    TableReferenceType::TABLE_FUNCTION;

 public:
  TableFunctionRef();

  SeenRelation seen;

  std::unique_ptr<ParsedExpression> function;

  //! Process-local input for this invocation, retained when copying the
  //! reference
  std::shared_ptr<TableFunctionInfo> bind_info;

  //! Whether or not WITH ORDINALITY has been invoked
  OrdinalityType with_ordinality = OrdinalityType::WITHOUT_ORDINALITY;

  bool in_select_list = false;

 public:
  std::string ToString() const override;

  bool Equals(const TableRef& other_p) const override;

  std::unique_ptr<TableRef> Copy() override;

  //! Deserializes a blob back into a BaseTableRef
  const std::unique_ptr<ParsedExpression>& SerializableFunction() const;
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& source);
  void VerifyFunction(const Deserializer& deserializer) const;
};

}  // namespace duckdb
