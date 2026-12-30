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

#include "iresearch/types/bignum_t.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/double_na_equal.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/interval_exact.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

//! Returns the PhysicalType for the given type
template<typename T>
constexpr PhysicalType GetTypeId() {
  using TYPE = std::remove_cv_t<T>;

  if constexpr (std::is_same_v<TYPE, bool>) {
    return PhysicalType::BOOL;
  } else if constexpr (std::is_same_v<TYPE, int8_t>) {
    return PhysicalType::INT8;
  } else if constexpr (std::is_same_v<TYPE, int16_t>) {
    return PhysicalType::INT16;
  } else if constexpr (std::is_same_v<TYPE, int32_t>) {
    return PhysicalType::INT32;
  } else if constexpr (std::is_same_v<TYPE, int64_t>) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same_v<TYPE, uint8_t>) {
    return PhysicalType::UINT8;
  } else if constexpr (std::is_same_v<TYPE, uint16_t>) {
    return PhysicalType::UINT16;
  } else if constexpr (std::is_same_v<TYPE, uint32_t>) {
    return PhysicalType::UINT32;
  } else if constexpr (std::is_same_v<TYPE, uint64_t>) {
    return PhysicalType::UINT64;
  } else if constexpr (std::is_same_v<TYPE, idx_t>) {
    return PhysicalType::UINT64;
  } else if constexpr (std::is_same_v<TYPE, hugeint_t>) {
    return PhysicalType::INT128;
  } else if constexpr (std::is_same_v<TYPE, uhugeint_t>) {
    return PhysicalType::UINT128;
  } else if constexpr (std::is_same_v<TYPE, date_t>) {
    return PhysicalType::INT32;
  } else if constexpr (std::is_same_v<TYPE, dtime_t>) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same_v<TYPE, dtime_tz_t>) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same_v<TYPE, dtime_ns_t>) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same_v<TYPE, timestamp_t>) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same_v<TYPE, timestamp_sec_t>) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same_v<TYPE, timestamp_ms_t>) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same_v<TYPE, timestamp_ns_t>) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same_v<TYPE, timestamp_tz_t>) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same_v<TYPE, timestamp_tz_ns_t>) {
    return PhysicalType::INT64;
  } else if constexpr (std::is_same_v<TYPE, float> ||
                       std::is_same_v<TYPE, float_na_equal>) {
    return PhysicalType::FLOAT;
  } else if constexpr (std::is_same_v<TYPE, double> ||
                       std::is_same_v<TYPE, double_na_equal>) {
    return PhysicalType::DOUBLE;
  } else if constexpr (std::is_same_v<TYPE, const char*> ||
                       std::is_same_v<TYPE, char*> ||
                       std::is_same_v<TYPE, string_t> ||
                       std::is_same_v<TYPE, bignum_t>) {
    return PhysicalType::VARCHAR;
  } else if constexpr (std::is_same_v<TYPE, interval_t> ||
                       std::is_same_v<TYPE, interval_exact_t>) {
    return PhysicalType::INTERVAL;
  } else if constexpr (std::is_same_v<TYPE, list_entry_t>) {
    return PhysicalType::LIST;
  } else if constexpr (std::is_pointer_v<TYPE> ||
                       std::is_same_v<TYPE, uintptr_t>) {
    return PhysicalType::UINT64;
  } else {
    static_assert(false);
  }
}

template<typename T>
bool StorageTypeCompatible(PhysicalType type) {
  using TYPE = std::remove_cv_t<T>;

  if constexpr (std::is_same_v<TYPE, int8_t>) {
    return type == PhysicalType::INT8 || type == PhysicalType::BOOL;
  } else if constexpr (std::is_same_v<TYPE, uint8_t>) {
    return type == PhysicalType::UINT8 || type == PhysicalType::BOOL;
  } else {
    return type == GetTypeId<T>();
  }
}

template<typename T>
constexpr bool TypeIsNumber() {
  using TYPE = std::remove_cv_t<T>;

  return std::is_integral_v<TYPE> || std::is_floating_point_v<TYPE> ||
         std::is_same_v<TYPE, hugeint_t> || std::is_same_v<TYPE, uhugeint_t>;
}

//! Returns the LogicalType corresponding to a C++ primitive type
template<typename T>
constexpr LogicalTypeId PrimitiveToLogicalType() {
  using TYPE = std::remove_cv_t<T>;
  if constexpr (std::is_same_v<TYPE, bool>) {
    return LogicalType::BOOLEAN;
  } else if constexpr (std::is_same_v<TYPE, int8_t>) {
    return LogicalType::TINYINT;
  } else if constexpr (std::is_same_v<TYPE, int16_t>) {
    return LogicalType::SMALLINT;
  } else if constexpr (std::is_same_v<TYPE, int32_t>) {
    return LogicalType::INTEGER;
  } else if constexpr (std::is_same_v<TYPE, int64_t>) {
    return LogicalType::BIGINT;
  } else if constexpr (std::is_same_v<TYPE, uint8_t>) {
    return LogicalType::UTINYINT;
  } else if constexpr (std::is_same_v<TYPE, uint16_t>) {
    return LogicalType::USMALLINT;
  } else if constexpr (std::is_same_v<TYPE, uint32_t>) {
    return LogicalType::UINTEGER;
  } else if constexpr (std::is_same_v<TYPE, uint64_t> ||
                       std::is_same_v<TYPE, idx_t>) {
    return LogicalType::UBIGINT;
  } else if constexpr (std::is_same_v<TYPE, hugeint_t>) {
    return LogicalType::HUGEINT;
  } else if constexpr (std::is_same_v<TYPE, uhugeint_t>) {
    return LogicalType::UHUGEINT;
  } else if constexpr (std::is_same_v<TYPE, float>) {
    return LogicalType::FLOAT;
  } else if constexpr (std::is_same_v<TYPE, double>) {
    return LogicalType::DOUBLE;
  } else if constexpr (std::is_same_v<TYPE, date_t>) {
    return LogicalType::DATE;
  } else if constexpr (std::is_same_v<TYPE, dtime_t>) {
    return LogicalType::TIME;
  } else if constexpr (std::is_same_v<TYPE, dtime_tz_t>) {
    return LogicalType::TIME_TZ;
  } else if constexpr (std::is_same_v<TYPE, dtime_ns_t>) {
    return LogicalType::TIME_NS;
  } else if constexpr (std::is_same_v<TYPE, timestamp_t>) {
    return LogicalType::TIMESTAMP;
  } else if constexpr (std::is_same_v<TYPE, timestamp_sec_t>) {
    return LogicalType::TIMESTAMP_S;
  } else if constexpr (std::is_same_v<TYPE, timestamp_ms_t>) {
    return LogicalType::TIMESTAMP_MS;
  } else if constexpr (std::is_same_v<TYPE, timestamp_ns_t>) {
    return LogicalType::TIMESTAMP_NS;
  } else if constexpr (std::is_same_v<TYPE, timestamp_tz_t>) {
    return LogicalType::TIMESTAMP_TZ;
  } else if constexpr (std::is_same_v<TYPE, timestamp_tz_ns_t>) {
    return LogicalType::TIMESTAMP_TZ_NS;
  } else if constexpr (std::is_same_v<TYPE, interval_t>) {
    return LogicalType::INTERVAL;
  } else if constexpr (std::is_same_v<TYPE, const char*> ||
                       std::is_same_v<TYPE, char*> ||
                       std::is_same_v<TYPE, string_t> ||
                       std::is_same_v<TYPE, bignum_t>) {
    return LogicalType::VARCHAR;
  } else {
    static_assert(false);
  }
}

}  // namespace duckdb
