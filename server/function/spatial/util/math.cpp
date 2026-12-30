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

#include "server/function/spatial/util/math.hpp"

#include <absl/strings/str_format.h>

#include "iresearch/utils/debug/d_assert.hpp"

namespace duckdb {

static std::string FormatTrimmed(double d, int32_t precision) {
  if (d == 0) {
    d = 0;
  }
  auto str = absl::StrFormat("%.*f", precision, d);
  const auto dot = str.find('.');
  if (dot == std::string::npos) {
    return str;
  }
  auto last = str.find_last_not_of('0');
  if (last == dot) {
    last--;
  }
  str.erase(last + 1);
  return str;
}

void MathUtil::format_coord(double x, double y,
                            irs::TrackedVector<char>& buffer,
                            int32_t precision) {
  format_coord(x, buffer, precision);
  buffer.push_back(' ');
  format_coord(y, buffer, precision);
}

void MathUtil::format_coord(double d, irs::TrackedVector<char>& buffer,
                            int32_t precision) {
  D_ASSERT(precision >= 0 && precision <= 15);
  const auto str = FormatTrimmed(d, precision);
  buffer.insert(buffer.end(), str.c_str(), str.c_str() + str.size());
}

}  // namespace duckdb
