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

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/double_na_equal.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/interval_exact.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uhugeint_t.hpp"

namespace duckdb {

struct bignum_t;

//! Returns the PhysicalType for the given type
template<typename T>
constexpr PhysicalType GetTypeId() {
  using TYPE = typename std::remove_cv<T>::type;

  if constexpr (std::is_same<TYPE, bool>::value) {
    return PhysicalType::BOOL;
  } else if constexpr (std::is_same<TYPE, int8_t>::value) {
    return PhysicalType::INT8;
  } else if constexpr (std::is_same<TYPE, int16_t>::value) {
    return PhysicalType::INT16;
  } else if constexpr (std::is_same<TYPE, int32_t>::value) {
    return PhysicalType::INT32;
  } else if constexpr (std::is_same<TYPE, int64_t>::value) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same<TYPE, uint8_t>::value) {
    return PhysicalType::UINT8;
  } else if constexpr (std::is_same<TYPE, uint16_t>::value) {
    return PhysicalType::UINT16;
  } else if constexpr (std::is_same<TYPE, uint32_t>::value) {
    return PhysicalType::UINT32;
  } else if constexpr (std::is_same<TYPE, uint64_t>::value) {
    return PhysicalType::UINT64;
  } else if constexpr (std::is_same<TYPE, idx_t>::value) {
    return PhysicalType::UINT64;
  } else if constexpr (std::is_same<TYPE, hugeint_t>::value) {
    return PhysicalType::INT128;
  } else if constexpr (std::is_same<TYPE, uhugeint_t>::value) {
    return PhysicalType::UINT128;
  } else if constexpr (std::is_same<TYPE, date_t>::value) {
    return PhysicalType::INT32;
  } else if constexpr (std::is_same<TYPE, dtime_t>::value) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same<TYPE, dtime_tz_t>::value) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same<TYPE, dtime_ns_t>::value) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same<TYPE, timestamp_t>::value) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same<TYPE, timestamp_sec_t>::value) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same<TYPE, timestamp_ms_t>::value) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same<TYPE, timestamp_ns_t>::value) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same<TYPE, timestamp_tz_t>::value) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same<TYPE, timestamp_tz_ns_t>::value) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same<TYPE, float>::value ||
                       std::is_same<TYPE, float_na_equal>::value) {
    return PhysicalType::FLOAT;
  } else if constexpr (std::is_same<TYPE, double>::value ||
                       std::is_same<TYPE, double_na_equal>::value) {
    return PhysicalType::DOUBLE;
  } else if constexpr (std::is_same<TYPE, const char*>::value ||
                       std::is_same<TYPE, char*>::value ||
                       std::is_same<TYPE, string_t>::value ||
                       std::is_same<TYPE, bignum_t>::value) {
    return PhysicalType::VARCHAR;
  } else if constexpr (std::is_same<TYPE, interval_t>::value ||
                       std::is_same<TYPE, interval_exact_t>::value) {
    return PhysicalType::INTERVAL;
  } else if constexpr (std::is_same<TYPE, list_entry_t>::value) {
    return PhysicalType::LIST;
  } else if constexpr (std::is_pointer<TYPE>::value ||
                       std::is_same<TYPE, uintptr_t>::value) {
    return PhysicalType::UINT64;
  } else {
    static_assert(false);
  }
}

template<typename T>
bool StorageTypeCompatible(PhysicalType type) {
  using TYPE = typename std::remove_cv<T>::type;

  if constexpr (std::is_same<TYPE, int8_t>::value) {
    return type == PhysicalType::INT8 || type == PhysicalType::BOOL;
  } else if constexpr (std::is_same<TYPE, uint8_t>::value) {
    return type == PhysicalType::UINT8 || type == PhysicalType::BOOL;
  } else {
    return type == GetTypeId<T>();
  }
}

template<typename T>
constexpr bool TypeIsNumber() {
  using TYPE = typename std::remove_cv<T>::type;

  return std::is_integral<TYPE>::value || std::is_floating_point<TYPE>::value ||
         std::is_same<TYPE, hugeint_t>::value ||
         std::is_same<TYPE, uhugeint_t>::value;
}

//! Returns the LogicalType corresponding to a C++ primitive type
template<typename T>
constexpr LogicalTypeId PrimitiveToLogicalType() {
  using TYPE = typename std::remove_cv<T>::type;
  if constexpr (std::is_same<TYPE, bool>::value) {
    return LogicalType::BOOLEAN;
  } else if constexpr (std::is_same<TYPE, int8_t>::value) {
    return LogicalType::TINYINT;
  } else if constexpr (std::is_same<TYPE, int16_t>::value) {
    return LogicalType::SMALLINT;
  } else if constexpr (std::is_same<TYPE, int32_t>::value) {
    return LogicalType::INTEGER;
  } else if constexpr (std::is_same<TYPE, int64_t>::value) {
    return LogicalType::BIGINT;
  } else if constexpr (std::is_same<TYPE, uint8_t>::value) {
    return LogicalType::UTINYINT;
  } else if constexpr (std::is_same<TYPE, uint16_t>::value) {
    return LogicalType::USMALLINT;
  } else if constexpr (std::is_same<TYPE, uint32_t>::value) {
    return LogicalType::UINTEGER;
  } else if constexpr (std::is_same<TYPE, uint64_t>::value ||
                       std::is_same<TYPE, idx_t>::value) {
    return LogicalType::UBIGINT;
  } else if constexpr (std::is_same<TYPE, hugeint_t>::value) {
    return LogicalType::HUGEINT;
  } else if constexpr (std::is_same<TYPE, uhugeint_t>::value) {
    return LogicalType::UHUGEINT;
  } else if constexpr (std::is_same<TYPE, float>::value) {
    return LogicalType::FLOAT;
  } else if constexpr (std::is_same<TYPE, double>::value) {
    return LogicalType::DOUBLE;
  } else if constexpr (std::is_same<TYPE, date_t>::value) {
    return LogicalType::DATE;
  } else if constexpr (std::is_same<TYPE, dtime_t>::value) {
    return LogicalType::TIME;
  } else if constexpr (std::is_same<TYPE, dtime_tz_t>::value) {
    return LogicalType::TIME_TZ;
  } else if constexpr (std::is_same<TYPE, dtime_ns_t>::value) {
    return LogicalType::TIME_NS;
  } else if constexpr (std::is_same<TYPE, timestamp_t>::value) {
    return LogicalType::TIMESTAMP;
  } else if constexpr (std::is_same<TYPE, timestamp_sec_t>::value) {
    return LogicalType::TIMESTAMP_S;
  } else if constexpr (std::is_same<TYPE, timestamp_ms_t>::value) {
    return LogicalType::TIMESTAMP_MS;
  } else if constexpr (std::is_same<TYPE, timestamp_ns_t>::value) {
    return LogicalType::TIMESTAMP_NS;
  } else if constexpr (std::is_same<TYPE, timestamp_tz_t>::value) {
    return LogicalType::TIMESTAMP_TZ;
  } else if constexpr (std::is_same<TYPE, timestamp_tz_ns_t>::value) {
    return LogicalType::TIMESTAMP_TZ_NS;
  } else if constexpr (std::is_same<TYPE, interval_t>::value) {
    return LogicalType::INTERVAL;
  } else if constexpr (std::is_same<TYPE, const char*>::value ||
                       std::is_same<TYPE, char*>::value ||
                       std::is_same<TYPE, string_t>::value ||
                       std::is_same<TYPE, bignum_t>::value) {
    return LogicalType::VARCHAR;
  } else {
    static_assert(false);
  }
}

}  // namespace duckdb
