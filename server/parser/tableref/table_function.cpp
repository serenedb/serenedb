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

#include "server/parser/tableref/table_function.hpp"

#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "server/parser/expression/function.hpp"

namespace duckdb {

TableFunctionRef::TableFunctionRef()
  : TableRef(TableReferenceType::TABLE_FUNCTION) {}

std::string TableFunctionRef::ToString() const {
  auto result = function->ToString();
  if (with_ordinality == OrdinalityType::WITH_ORDINALITY) {
    result += " WITH ORDINALITY";
  }
  return BaseToString(std::move(result), column_name_alias);
}

bool TableFunctionRef::Equals(const TableRef& other_p) const {
  if (!TableRef::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<TableFunctionRef>(other_p);
  return bind_info == other.bind_info &&
         with_ordinality == other.with_ordinality &&
         function->Equals(*other.function);
}

void TableFunctionRef::VerifyFunction(const Deserializer& deserializer) const {
  deserializer.RequireKind<FunctionExpression>("function", *function);
}

const std::unique_ptr<ParsedExpression>&
TableFunctionRef::SerializableFunction() const {
  if (bind_info) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(
        "Cannot serialize a table function with process-local bind input"));
  }
  return function;
}

std::unique_ptr<TableRef> TableFunctionRef::Copy() {
  auto copy = std::make_unique<TableFunctionRef>();

  copy->seen = seen;
  copy->function = function->Copy();
  copy->bind_info = bind_info;
  copy->with_ordinality = with_ordinality;
  copy->in_select_list = in_select_list;
  CopyProperties(*copy);

  return std::move(copy);
}

}  // namespace duckdb
