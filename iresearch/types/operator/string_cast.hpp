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

#include "iresearch/types/date.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

struct date_t;

//! StringCast
class StringHeap;

struct StringCast {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unimplemented type for string cast!"));
  }
};

template<>
duckdb::string_t StringCast::Operation(bool input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(int8_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(int16_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(int32_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(int64_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(uint8_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(uint16_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(uint32_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(uint64_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(hugeint_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(uhugeint_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(float input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(double input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(interval_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(duckdb::string_t input,
                                       StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(date_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(dtime_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(dtime_ns_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(timestamp_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(timestamp_sec_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(timestamp_ms_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(timestamp_ns_t input, StringHeap& heap);

template<>
duckdb::string_t StringCast::Operation(dtime_tz_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(timestamp_tz_t input, StringHeap& heap);
template<>
duckdb::string_t StringCast::Operation(timestamp_tz_ns_t input,
                                       StringHeap& heap);

}  // namespace duckdb
