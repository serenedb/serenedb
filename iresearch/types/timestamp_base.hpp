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

#include <compare>
#include <cstdint>
#include <functional>
#include <limits>

namespace duckdb {

template<int64_t P, bool Z>
struct timestamp_base_t {  // NOLINT
  // NOTE: The unit of value is microseconds for timestamp_t, but it can be
  // different for subclasses (e.g. it's nanos for timestamp_ns, etc).
  static constexpr int64_t PRECISION = P;
  static constexpr bool TIMEZONED = Z;
  static constexpr bool LOWEST_VALUE_IS_FINITE = P == 1000000000;

  int64_t value;

  timestamp_base_t() = default;
  explicit inline constexpr timestamp_base_t(int64_t value) : value(value) {}

  // Allow explicit conversion of same precision types
  using not_zone = timestamp_base_t<P, !Z>;
  explicit inline constexpr timestamp_base_t(const not_zone& nz)
    : value(nz.value) {}

  inline timestamp_base_t& operator=(int64_t input) {
    value = input;
    return *this;
  }

  // explicit conversion
  explicit inline operator int64_t() const { return value; }

  // comparison operators
  auto operator<=>(const timestamp_base_t& rhs) const = default;

  // special values
  static constexpr timestamp_base_t infinity() {  // NOLINT
    return timestamp_base_t(std::numeric_limits<int64_t>::max());
  }  // NOLINT
  static constexpr timestamp_base_t ninfinity() {  // NOLINT
    return timestamp_base_t(-std::numeric_limits<int64_t>::max());
  }  // NOLINT
  static constexpr inline timestamp_base_t epoch() {  // NOLINT
    return timestamp_base_t(0);
  }  // NOLINT

  //! True, if the timestamp is finite, else false.
  inline bool IsFinite() const {
    if constexpr (LOWEST_VALUE_IS_FINITE) {
      return *this != infinity() && *this != ninfinity();
    } else {
      return static_cast<int64_t>(static_cast<uint64_t>(value) + 1) >
             ninfinity().value + 1;
    }
  }
};

//! Type used to represent TIMESTAMP_S. timestamp_sec_t holds the seconds since
//! 1970-01-01.
using timestamp_sec_t = timestamp_base_t<1, false>;

//! Type used to represent TIMESTAMP_MS. timestamp_ms_t holds the milliseconds
//! since 1970-01-01.
using timestamp_ms_t = timestamp_base_t<1000, false>;

//! Type used to represent a TIMESTAMP. timestamp_t holds the microseconds since
//! 1970-01-01.
using timestamp_t = timestamp_base_t<1000000, false>;
using timestamp_us_t = timestamp_base_t<1000000, false>;

//! Type used to represent TIMESTAMP_NS. timestamp_ns_t holds the nanoseconds
//! since 1970-01-01.
using timestamp_ns_t = timestamp_base_t<1000000000, false>;

//! Type used to represent TIMESTAMPTZ. timestamp_tz_t holds the microseconds
//! since 1970-01-01 (UTC). It is physically the same as timestamp_t, both hold
//! microseconds since epoch.
using timestamp_tz_t = timestamp_base_t<1000000, true>;
using timestamp_tz_us_t = timestamp_base_t<1000000, true>;

//! Type used to represent TIMESTAMPTZ_NS. timestamp_tz_ns_t holds the
//! nanooseconds since 1970-01-01 (UTC). It is physically the same as
//! timestamp_ns_t, both hold nanoseconds since epoch.
using timestamp_tz_ns_t = timestamp_base_t<1000000000, true>;

}  // namespace duckdb
namespace std {

//! Timestamp
template<>
struct hash<duckdb::timestamp_t> {
  std::size_t operator()(const duckdb::timestamp_t& k) const {
    using std::hash;
    return hash<int64_t>()((int64_t)k);
  }
};
template<>
struct hash<duckdb::timestamp_ms_t> {
  std::size_t operator()(const duckdb::timestamp_ms_t& k) const {
    using std::hash;
    return hash<int64_t>()((int64_t)k);
  }
};
template<>
struct hash<duckdb::timestamp_ns_t> {
  std::size_t operator()(const duckdb::timestamp_ns_t& k) const {
    using std::hash;
    return hash<int64_t>()((int64_t)k);
  }
};
template<>
struct hash<duckdb::timestamp_sec_t> {
  std::size_t operator()(const duckdb::timestamp_sec_t& k) const {
    using std::hash;
    return hash<int64_t>()((int64_t)k);
  }
};
template<>
struct hash<duckdb::timestamp_tz_t> {
  std::size_t operator()(const duckdb::timestamp_tz_t& k) const {
    using std::hash;
    return hash<int64_t>()((int64_t)k);
  }
};
template<>
struct hash<duckdb::timestamp_tz_ns_t> {
  std::size_t operator()(const duckdb::timestamp_tz_ns_t& k) const {
    using std::hash;
    return hash<int64_t>()((int64_t)k);
  }
};

}  // namespace std
