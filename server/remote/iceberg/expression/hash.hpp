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

// Iceberg-compatible hashing functions for bucket partitioning
// Based on Apache Iceberg specification:
// https://iceberg.apache.org/spec/#appendix-b-32-bit-hash-requirements

#include <type_traits>

#include "iresearch/types/date.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

class IcebergHash {
 public:
  //! MurmurHash3 32-bit implementation
  //! Based on:
  //! https://github.com/aappleby/smhasher/blob/master/src/MurmurHash3.cpp
  static int32_t Murmur3Hash32(const uint8_t* data, idx_t len,
                               uint32_t seed = 0);

  //! Hash int32 value
  //! Iceberg spec: BucketUtil.hash(int) calls Guava's MURMUR3.hashLong(value),
  //! which sign-extends the int to a long (8 bytes) before hashing.
  //! So we must hash the int as a sign-extended int64 (8 bytes), not 4 bytes.
  //! Hash functions for different types (Iceberg spec compliant)
  static int32_t HashInt32(int32_t value) {
    return HashInt64(static_cast<int64_t>(value));
  }
  static int32_t HashInt64(int64_t value);
  static int32_t HashString(const string_t& value);
  //! Hash date (Iceberg spec: days since epoch as int32, hashed as int64)
  static int32_t HashDate(date_t date) { return HashInt32(date.days); }
  //! Iceberg spec: hash the minimum number of bytes required to hold the
  //! unscaled value as a two's complement big-endian signed integer
  template<typename T>
  static int32_t HashDecimal(T unscaled) {
    data_t bytes[sizeof(hugeint_t)];
    const auto size = Decimal::EncodeShortest(unscaled, bytes);
    return Murmur3Hash32(bytes, size, SEED);
  }
  //! Hash time value (Iceberg spec: int64 microseconds from midnight)
  static int32_t HashTime(dtime_t t) { return HashInt64(t.value); }
  static int32_t HashTimestampNs(timestamp_ns_t t);
  static int32_t HashTimestampTzNs(timestamp_tz_ns_t t);
  static int32_t HashUUID(hugeint_t uuid);

  //! Hash a DuckDB Value based on its type
  static int32_t HashValue(const Value& value);

  //! High-level Iceberg transform helpers (shared by ApplyTransform and scalar
  //! functions) BucketValue: returns Value::INTEGER(bucket_id), or null Value
  //! for null/unsupported input
  static Value BucketValue(const Value& v, int32_t num_buckets);
  //! TruncateValue: returns the truncated Value preserving type; throws for
  //! unsupported types
  static Value TruncateValue(const Value& v, idx_t width);
  static int32_t TruncateWidth(int64_t width) {
    if (width <= 0 || width > std::numeric_limits<int32_t>::max()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("iceberg_truncate: width must be a positive integer, got ",
                width));
    }
    return static_cast<int32_t>(width);
  }

  template<typename T>
  static T TruncateInteger(int64_t width, T value) {
    using UNSIGNED = std::make_unsigned_t<T>;
    const T w = TruncateWidth(width);
    const auto shifted = static_cast<T>(static_cast<UNSIGNED>(value % w) +
                                        static_cast<UNSIGNED>(w));
    return static_cast<T>(static_cast<UNSIGNED>(value) -
                          static_cast<UNSIGNED>(shifted % w));
  }

  template<typename T>
  static T TruncateDecimal(int64_t width, T value) {
    const int64_t w = TruncateWidth(width);
    const int64_t v = value;
    int64_t result;
    if (!TrySubtractOperator::Operation(v, ((v % w) + w) % w, result) ||
        result < NumericLimits<T>::Minimum()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
        ERR_MSG("iceberg_truncate: ", v, " truncated to a multiple of ", w,
                " is out of range"));
    }
    return static_cast<T>(result);
  }

  static hugeint_t TruncateDecimal(int64_t width, hugeint_t value) {
    const hugeint_t w(TruncateWidth(width));
    hugeint_t result;
    if (!TrySubtractOperator::Operation(value, ((value % w) + w) % w, result)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
        ERR_MSG("iceberg_truncate: ", value.ToString(),
                " truncated to a multiple of ", width, " is out of range"));
    }
    return result;
  }

 private:
  static constexpr uint32_t C1 = 0xcc9e2d51;
  static constexpr uint32_t C2 = 0x1b873593;
  static constexpr uint32_t SEED = 0;

  static inline uint32_t FMix32(uint32_t h) {
    h ^= h >> 16;
    h *= 0x85ebca6b;
    h ^= h >> 13;
    h *= 0xc2b2ae35;
    h ^= h >> 16;
    return h;
  }
};

}  // namespace duckdb
