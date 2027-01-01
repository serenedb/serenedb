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

#include "server/parser/tableref/bound_ref_wrapper.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

std::string BoundRefWrapper::ToString() const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Method not implemented for BoundRefWrapper"));
}

bool BoundRefWrapper::Equals(const TableRef& other_p) const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Method not implemented for BoundRefWrapper"));
}

std::unique_ptr<TableRef> BoundRefWrapper::Copy() const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Method not implemented for BoundRefWrapper"));
}

void BoundRefWrapper::Serialize(Serializer& serializer) const {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Method not implemented for BoundRefWrapper"));
}

}  // namespace duckdb
