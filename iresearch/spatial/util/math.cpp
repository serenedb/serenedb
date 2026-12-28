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

#include "iresearch/spatial/util/math.hpp"

#include <absl/strings/str_format.h>

#include <string>
#include <utility>

#include "iresearch/common/assert.hpp"

namespace duckdb {

static std::string WithoutNegativeZero(std::string number) {
  if (number.size() == 2 && number[0] == '-' && number[1] == '0') {
    number.erase(0, 1);
  }
  return number;
}

static std::string FormatTrimmed(double d, int32_t precision) {
  if (d == 0) {
    d = 0;
  }
  auto str = absl::StrFormat("%.*f", precision, d);
  const auto dot = str.find('.');
  if (dot == std::string::npos) {
    return WithoutNegativeZero(std::move(str));
  }
  auto last = str.find_last_not_of('0');
  if (last == dot) {
    last--;
  }
  str.erase(last + 1);
  return WithoutNegativeZero(std::move(str));
}

void MathUtil::format_coord(double x, double y, std::vector<char>& buffer,
                            int32_t precision) {
  format_coord(x, buffer, precision);
  buffer.push_back(' ');
  format_coord(y, buffer, precision);
}

void MathUtil::format_coord(double d, std::vector<char>& buffer,
                            int32_t precision) {
  D_ASSERT(precision >= 0 && precision <= 15);
  const auto str = FormatTrimmed(d, precision);
  buffer.insert(buffer.end(), str.c_str(), str.c_str() + str.size());
}

}  // namespace duckdb
