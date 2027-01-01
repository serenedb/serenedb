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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/tableref/bound_ref_wrapper.hpp"

namespace duckdb {

BoundStatement Binder::Bind(BoundRefWrapper& ref) {
  if (!ref.binder || !ref.bound_ref.plan) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Rebinding bound ref that was already bound"));
  }
  MoveCorrelatedExpressions(*ref.binder);
  bind_context.AddContext(std::move(ref.binder->bind_context));
  return std::move(ref.bound_ref);
}

}  // namespace duckdb
