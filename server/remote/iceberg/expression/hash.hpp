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

  //! Hash functions for different types (Iceberg spec compliant)
  static int32_t HashInt32(int32_t value);
  static int32_t HashInt64(int64_t value);
  static int32_t HashString(const string_t& value);
  static int32_t HashDate(date_t date);
  static int32_t HashDecimal(const Value& value);
  //! Hash raw unscaled decimal values (for vector execution without boxing to
  //! Value)
  static int32_t HashDecimalInt64(int64_t unscaled);
  static int32_t HashDecimalHugeInt(hugeint_t unscaled);
  static int32_t HashTime(dtime_t t);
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
  //! Byte length of the first `width` Unicode code points of a UTF-8 string
  //! (Iceberg truncate[L] on strings)
  static idx_t TruncatedStringLength(const char* data, idx_t size, idx_t width);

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
