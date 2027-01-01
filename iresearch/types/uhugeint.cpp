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

#include "iresearch/types/uhugeint.hpp"

#include <absl/strings/str_format.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

std::string uhugeint_t::ToString() const {
  char buffer[NumberText::SLACK];
  return std::string(buffer, NumberText::WriteUnsigned(*this, buffer));
}

uhugeint_t::operator hugeint_t() const {
  return {static_cast<int64_t>(this->upper), this->lower};
}

void Uhugeint::ThrowConvertOutOfRange(double value, PhysicalType source) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
    ERR_MSG(absl::StrFormat(
      "Type %s with value %f can't be cast because the value is out of range "
      "for the destination type %s",
      magic_enum::enum_name(source), value,
      magic_enum::enum_name(PhysicalType::UINT128))));
}

void Uhugeint::ThrowOutOfRange(std::string_view what, uhugeint_t lhs,
                               std::string_view op, uhugeint_t rhs) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG(what, ": ", lhs, " ", op, " ", rhs));
}

}  // namespace duckdb
