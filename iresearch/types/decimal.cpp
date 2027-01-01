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

#include "iresearch/types/decimal.hpp"

#include "iresearch/types/text/number.hpp"

namespace duckdb {

std::string Decimal::ToString(hugeint_t value, uint8_t scale) {
  char buffer[NumberText::SLACK];
  return {buffer, NumberText::WriteDecimal(value, scale, buffer)};
}

}  // namespace duckdb
