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

#include "iresearch/types/hugeint.hpp"

#include <absl/strings/str_format.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

std::string hugeint_t::ToString() const {
  char buffer[NumberText::SLACK];
  return std::string(buffer, NumberText::WriteSigned(*this, buffer));
}

hugeint_t::operator uhugeint_t() const {
  return {static_cast<uint64_t>(this->upper), this->lower};
}

void Hugeint::ThrowConvertOutOfRange(double value, PhysicalType source) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
    ERR_MSG(absl::StrFormat(
      "Type %s with value %f can't be cast because the value is out of range "
      "for the destination type %s",
      magic_enum::enum_name(source), value,
      magic_enum::enum_name(PhysicalType::INT128))));
}

void Hugeint::ThrowNegateOutOfRange() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG("Negation of HUGEINT is out of range!"));
}

void Hugeint::ThrowOutOfRange(std::string_view what, hugeint_t lhs,
                              std::string_view op, hugeint_t rhs) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                  ERR_MSG(what, ": ", lhs, " ", op, " ", rhs));
}

}  // namespace duckdb
