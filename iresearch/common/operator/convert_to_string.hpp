//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/operator/convert_to_string.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/type_util.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

struct ConvertToString {
	template <class SRC>
	static inline std::string Operation(SRC input) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Unrecognized type for ConvertToString ", magic_enum::enum_name(GetTypeId<SRC>())));
	}
};

template <>
DUCKDB_API std::string ConvertToString::Operation(bool input);
template <>
DUCKDB_API std::string ConvertToString::Operation(int8_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(int16_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(int32_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(int64_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(uint8_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(uint16_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(uint32_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(uint64_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(hugeint_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(uhugeint_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(float input);
template <>
DUCKDB_API std::string ConvertToString::Operation(double input);
template <>
DUCKDB_API std::string ConvertToString::Operation(interval_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(date_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(dtime_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(timestamp_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(timestamp_sec_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(timestamp_ms_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(timestamp_ns_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(timestamp_tz_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(timestamp_tz_ns_t input);
template <>
DUCKDB_API std::string ConvertToString::Operation(string_t input);

} // namespace duckdb
