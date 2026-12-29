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
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

struct bignum_t;

//! Returns the PhysicalType for the given type
template<typename T>
PhysicalType GetTypeId() {
  using TYPE = typename std::remove_cv<T>::type;

  if (std::is_same<TYPE, bool>()) {
    return PhysicalType::BOOL;
  } else if (std::is_same<TYPE, int8_t>()) {
    return PhysicalType::INT8;
  } else if (std::is_same<TYPE, int16_t>()) {
    return PhysicalType::INT16;
  } else if (std::is_same<TYPE, int32_t>()) {
    return PhysicalType::INT32;
  } else if (std::is_same<TYPE, int64_t>()) {
    return PhysicalType::INT64;
  } else if (std::is_same<TYPE, uint8_t>()) {
    return PhysicalType::UINT8;
  } else if (std::is_same<TYPE, uint16_t>()) {
    return PhysicalType::UINT16;
  } else if (std::is_same<TYPE, uint32_t>()) {
    return PhysicalType::UINT32;
  } else if (std::is_same<TYPE, uint64_t>()) {
    return PhysicalType::UINT64;
  } else if (std::is_same<TYPE, idx_t>()) {
    return PhysicalType::UINT64;
  } else if (std::is_same<TYPE, hugeint_t>()) {
    return PhysicalType::INT128;
  } else if (std::is_same<TYPE, uhugeint_t>()) {
    return PhysicalType::UINT128;
  } else if (std::is_same<TYPE, date_t>()) {
    return PhysicalType::INT32;
  } else if (std::is_same<TYPE, dtime_t>()) {
    return PhysicalType::INT64;
  } else if (std::is_same<TYPE, dtime_tz_t>()) {
    return PhysicalType::INT64;
  } else if (std::is_same<TYPE, dtime_ns_t>()) {
    return PhysicalType::INT64;
  } else if (std::is_same<TYPE, timestamp_t>()) {
    return PhysicalType::INT64;
  } else if (std::is_same<TYPE, timestamp_sec_t>()) {
    return PhysicalType::INT64;
  } else if (std::is_same<TYPE, timestamp_ms_t>()) {
    return PhysicalType::INT64;
  } else if (std::is_same<TYPE, timestamp_ns_t>()) {
    return PhysicalType::INT64;
  } else if (std::is_same<TYPE, timestamp_tz_t>()) {
    return PhysicalType::INT64;
  } else if (std::is_same<TYPE, timestamp_tz_ns_t>()) {
    return PhysicalType::INT64;
  } else if (std::is_same<TYPE, float>() ||
             std::is_same<TYPE, float_na_equal>()) {
    return PhysicalType::FLOAT;
  } else if (std::is_same<TYPE, double>() ||
             std::is_same<TYPE, double_na_equal>()) {
    return PhysicalType::DOUBLE;
  } else if (std::is_same<TYPE, const char*>() || std::is_same<TYPE, char*>() ||
             std::is_same<TYPE, string_t>() || std::is_same<TYPE, bignum_t>()) {
    return PhysicalType::VARCHAR;
  } else if (std::is_same<TYPE, interval_t>() ||
             std::is_same<TYPE, interval_exact_t>()) {
    return PhysicalType::INTERVAL;
  } else if (std::is_same<TYPE, list_entry_t>()) {
    return PhysicalType::LIST;
  } else if (std::is_pointer<TYPE>() || std::is_same<TYPE, uintptr_t>()) {
    if (sizeof(uintptr_t) == sizeof(uint32_t)) {
      return PhysicalType::UINT32;
    } else if (sizeof(uintptr_t) == sizeof(uint64_t)) {
      return PhysicalType::UINT64;
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported pointer size in GetTypeId"));
    }
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported type in GetTypeId"));
  }
}

template<typename T>
bool StorageTypeCompatible(PhysicalType type) {
  using TYPE = typename std::remove_cv<T>::type;

  if (std::is_same<TYPE, int8_t>()) {
    return type == PhysicalType::INT8 || type == PhysicalType::BOOL;
  }
  if (std::is_same<TYPE, uint8_t>()) {
    return type == PhysicalType::UINT8 || type == PhysicalType::BOOL;
  }
  return type == GetTypeId<T>();
}

template<typename T>
constexpr bool TypeIsNumber() {
  using TYPE = typename std::remove_cv<T>::type;

  return std::is_integral<TYPE>() || std::is_floating_point<TYPE>() ||
         std::is_same<TYPE, hugeint_t>() || std::is_same<TYPE, uhugeint_t>();
}

template<typename T>
bool IsValidType() {
  return GetTypeId<T>() != PhysicalType::INVALID;
}

template<typename T>
bool IsIntegerType() {
  return TypeIsIntegral(GetTypeId<T>());
}

//! Returns the LogicalType corresponding to a C++ primitive type
template<typename T>
LogicalType PrimitiveToLogicalType() {
  using TYPE = typename std::remove_cv<T>::type;
  if (std::is_same<TYPE, bool>()) {
    return LogicalType::BOOLEAN;
  } else if (std::is_same<TYPE, int8_t>()) {
    return LogicalType::TINYINT;
  } else if (std::is_same<TYPE, int16_t>()) {
    return LogicalType::SMALLINT;
  } else if (std::is_same<TYPE, int32_t>()) {
    return LogicalType::INTEGER;
  } else if (std::is_same<TYPE, int64_t>()) {
    return LogicalType::BIGINT;
  } else if (std::is_same<TYPE, uint8_t>()) {
    return LogicalType::UTINYINT;
  } else if (std::is_same<TYPE, uint16_t>()) {
    return LogicalType::USMALLINT;
  } else if (std::is_same<TYPE, uint32_t>()) {
    return LogicalType::UINTEGER;
  } else if (std::is_same<TYPE, uint64_t>() || std::is_same<TYPE, idx_t>()) {
    return LogicalType::UBIGINT;
  } else if (std::is_same<TYPE, hugeint_t>()) {
    return LogicalType::HUGEINT;
  } else if (std::is_same<TYPE, uhugeint_t>()) {
    return LogicalType::UHUGEINT;
  } else if (std::is_same<TYPE, float>()) {
    return LogicalType::FLOAT;
  } else if (std::is_same<TYPE, double>()) {
    return LogicalType::DOUBLE;
  } else if (std::is_same<TYPE, date_t>()) {
    return LogicalType::DATE;
  } else if (std::is_same<TYPE, dtime_t>()) {
    return LogicalType::TIME;
  } else if (std::is_same<TYPE, dtime_tz_t>()) {
    return LogicalType::TIME_TZ;
  } else if (std::is_same<TYPE, dtime_ns_t>()) {
    return LogicalType::TIME_NS;
  } else if (std::is_same<TYPE, timestamp_t>()) {
    return LogicalType::TIMESTAMP;
  } else if (std::is_same<TYPE, timestamp_sec_t>()) {
    return LogicalType::TIMESTAMP_S;
  } else if (std::is_same<TYPE, timestamp_ms_t>()) {
    return LogicalType::TIMESTAMP_MS;
  } else if (std::is_same<TYPE, timestamp_ns_t>()) {
    return LogicalType::TIMESTAMP_NS;
  } else if (std::is_same<TYPE, timestamp_tz_t>()) {
    return LogicalType::TIMESTAMP_TZ;
  } else if (std::is_same<TYPE, timestamp_tz_ns_t>()) {
    return LogicalType::TIMESTAMP_TZ_NS;
  } else if (std::is_same<TYPE, interval_t>()) {
    return LogicalType::INTERVAL;
  } else if (std::is_same<TYPE, const char*>() || std::is_same<TYPE, char*>() ||
             std::is_same<TYPE, string_t>() || std::is_same<TYPE, bignum_t>()) {
    return LogicalType::VARCHAR;
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported type in PrimitiveToLogicalType"));
  }
}

template<bool STRINGS = false, typename OP>
auto VisitPhysicalType(PhysicalType type, OP&& op) {
  switch (type) {
    case PhysicalType::BOOL:
      return op.template operator()<bool>();
    case PhysicalType::INT8:
      return op.template operator()<int8_t>();
    case PhysicalType::INT16:
      return op.template operator()<int16_t>();
    case PhysicalType::INT32:
      return op.template operator()<int32_t>();
    case PhysicalType::INT64:
      return op.template operator()<int64_t>();
    case PhysicalType::UINT8:
      return op.template operator()<uint8_t>();
    case PhysicalType::UINT16:
      return op.template operator()<uint16_t>();
    case PhysicalType::UINT32:
      return op.template operator()<uint32_t>();
    case PhysicalType::UINT64:
      return op.template operator()<uint64_t>();
    case PhysicalType::INT128:
      return op.template operator()<hugeint_t>();
    case PhysicalType::UINT128:
      return op.template operator()<uhugeint_t>();
    case PhysicalType::FLOAT:
      return op.template operator()<float>();
    case PhysicalType::DOUBLE:
      return op.template operator()<double>();
    case PhysicalType::INTERVAL:
      return op.template operator()<interval_t>();
    case PhysicalType::VARCHAR:
      if constexpr (STRINGS) {
        return op.template operator()<string_t>();
      }
      break;
    default:
      break;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INTERNAL_ERROR),
    ERR_MSG("Unsupported physical type ", magic_enum::enum_name(type)));
}

}  // namespace duckdb
