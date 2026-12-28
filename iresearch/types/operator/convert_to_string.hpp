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

#include <vector>

#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

struct ConvertToString {
  template<typename SRC>
  static std::string Operation(SRC input) = delete;
};

template<>
std::string ConvertToString::Operation(bool input);
template<>
std::string ConvertToString::Operation(int8_t input);
template<>
std::string ConvertToString::Operation(int16_t input);
template<>
std::string ConvertToString::Operation(int32_t input);
template<>
std::string ConvertToString::Operation(int64_t input);
template<>
std::string ConvertToString::Operation(uint8_t input);
template<>
std::string ConvertToString::Operation(uint16_t input);
template<>
std::string ConvertToString::Operation(uint32_t input);
template<>
std::string ConvertToString::Operation(uint64_t input);
template<>
std::string ConvertToString::Operation(hugeint_t input);
template<>
std::string ConvertToString::Operation(uhugeint_t input);
template<>
std::string ConvertToString::Operation(float input);
template<>
std::string ConvertToString::Operation(double input);
template<>
std::string ConvertToString::Operation(interval_t input);
template<>
std::string ConvertToString::Operation(date_t input);
template<>
std::string ConvertToString::Operation(dtime_t input);
template<>
std::string ConvertToString::Operation(dtime_ns_t input);
template<>
std::string ConvertToString::Operation(dtime_tz_t input);
template<>
std::string ConvertToString::Operation(timestamp_sec_t input);
template<>
std::string ConvertToString::Operation(timestamp_ms_t input);
template<>
std::string ConvertToString::Operation(timestamp_t input);
template<>
std::string ConvertToString::Operation(timestamp_ns_t input);
template<>
std::string ConvertToString::Operation(timestamp_tz_t input);
template<>
std::string ConvertToString::Operation(timestamp_tz_ns_t input);
template<>
std::string ConvertToString::Operation(string_t input);
template<>
std::string ConvertToString::Operation(bignum_t input);

}  // namespace duckdb
