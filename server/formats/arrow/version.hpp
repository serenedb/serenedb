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

#pragma once

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/constants.hpp"

namespace duckdb {

enum class ArrowOffsetSize : uint8_t {
  REGULAR,
  LARGE,
};

enum class ArrowFormatVersion : uint8_t {
  //! Base Version
  V1_0 = 10,
  //! Added 256-bit Decimal type.
  V1_1 = 11,
  //! Added MonthDayNano interval type.
  V1_2 = 12,
  //! Added Run-End Encoded Layout.
  V1_3 = 13,
  //! Added Variable-size Binary View Layout and the associated BinaryView and
  //! Utf8View types.
  //! Added ListView Layout and the associated ListView and LargeListView types.
  //! Added Variadic buffers.
  V1_4 = 14,
  //! Expanded Decimal type bit widths to allow 32-bit and 64-bit types.
  V1_5 = 15,
};

}  // namespace duckdb
namespace magic_enum {

template<>
constexpr customize::customize_t
customize::enum_name<duckdb::ArrowFormatVersion>(
  duckdb::ArrowFormatVersion value) noexcept {
  switch (value) {
    case duckdb::ArrowFormatVersion::V1_0:
      return "1.0";
    case duckdb::ArrowFormatVersion::V1_1:
      return "1.1";
    case duckdb::ArrowFormatVersion::V1_2:
      return "1.2";
    case duckdb::ArrowFormatVersion::V1_3:
      return "1.3";
    case duckdb::ArrowFormatVersion::V1_4:
      return "1.4";
    case duckdb::ArrowFormatVersion::V1_5:
      return "1.5";
  }
  return default_tag;
}

}  // namespace magic_enum
