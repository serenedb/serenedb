////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <array>
#include <cstdint>
#include <utility>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/timestamp_base.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace duckdb {

template<VariantLogicalType ID, typename T>
using VariantTypeEntry = irs::TypeEntry<ID, T>;

using FixedVariantTypes = irs::TypeAxis<
  VariantTypeEntry<VariantLogicalType::INT8, int8_t>,
  VariantTypeEntry<VariantLogicalType::INT16, int16_t>,
  VariantTypeEntry<VariantLogicalType::INT32, int32_t>,
  VariantTypeEntry<VariantLogicalType::INT64, int64_t>,
  VariantTypeEntry<VariantLogicalType::INT128, hugeint_t>,
  VariantTypeEntry<VariantLogicalType::UINT8, uint8_t>,
  VariantTypeEntry<VariantLogicalType::UINT16, uint16_t>,
  VariantTypeEntry<VariantLogicalType::UINT32, uint32_t>,
  VariantTypeEntry<VariantLogicalType::UINT64, uint64_t>,
  VariantTypeEntry<VariantLogicalType::UINT128, uhugeint_t>,
  VariantTypeEntry<VariantLogicalType::FLOAT, float>,
  VariantTypeEntry<VariantLogicalType::DOUBLE, double>,
  VariantTypeEntry<VariantLogicalType::UUID, hugeint_t>,
  VariantTypeEntry<VariantLogicalType::DATE, date_t>,
  VariantTypeEntry<VariantLogicalType::TIME_MICROS, dtime_t>,
  VariantTypeEntry<VariantLogicalType::TIME_NANOS, dtime_ns_t>,
  VariantTypeEntry<VariantLogicalType::TIMESTAMP_SEC, timestamp_sec_t>,
  VariantTypeEntry<VariantLogicalType::TIMESTAMP_MILIS, timestamp_ms_t>,
  VariantTypeEntry<VariantLogicalType::TIMESTAMP_MICROS, timestamp_t>,
  VariantTypeEntry<VariantLogicalType::TIMESTAMP_NANOS, timestamp_ns_t>,
  VariantTypeEntry<VariantLogicalType::TIME_MICROS_TZ, dtime_tz_t>,
  VariantTypeEntry<VariantLogicalType::TIMESTAMP_MICROS_TZ, timestamp_tz_t>,
  VariantTypeEntry<VariantLogicalType::TIMESTAMP_NANOS_TZ, timestamp_tz_ns_t>,
  VariantTypeEntry<VariantLogicalType::INTERVAL, interval_t>>;

using TextVariantTypes =
  irs::TypeAxis<VariantTypeEntry<VariantLogicalType::VARCHAR, string_t>,
                VariantTypeEntry<VariantLogicalType::BLOB, string_t>,
                VariantTypeEntry<VariantLogicalType::BIGNUM, string_t>,
                VariantTypeEntry<VariantLogicalType::BITSTRING, string_t>,
                VariantTypeEntry<VariantLogicalType::GEOMETRY, string_t>,
                VariantTypeEntry<VariantLogicalType::GEOGRAPHY, string_t>>;

class VariantTypes {
  using VARIANT = VariantLogicalType;
  using SQL = LogicalTypeId;

  static constexpr std::pair<VARIANT, SQL> PAIRS[] = {
    {VARIANT::VARIANT_NULL, SQL::SQLNULL},
    {VARIANT::BOOL_TRUE, SQL::BOOLEAN},
    {VARIANT::BOOL_FALSE, SQL::BOOLEAN},
    {VARIANT::INT8, SQL::TINYINT},
    {VARIANT::INT16, SQL::SMALLINT},
    {VARIANT::INT32, SQL::INTEGER},
    {VARIANT::INT64, SQL::BIGINT},
    {VARIANT::INT128, SQL::HUGEINT},
    {VARIANT::UINT8, SQL::UTINYINT},
    {VARIANT::UINT16, SQL::USMALLINT},
    {VARIANT::UINT32, SQL::UINTEGER},
    {VARIANT::UINT64, SQL::UBIGINT},
    {VARIANT::UINT128, SQL::UHUGEINT},
    {VARIANT::FLOAT, SQL::FLOAT},
    {VARIANT::DOUBLE, SQL::DOUBLE},
    {VARIANT::UUID, SQL::UUID},
    {VARIANT::DATE, SQL::DATE},
    {VARIANT::TIME_MICROS, SQL::TIME},
    {VARIANT::TIME_NANOS, SQL::TIME_NS},
    {VARIANT::TIMESTAMP_SEC, SQL::TIMESTAMP_SEC},
    {VARIANT::TIMESTAMP_MILIS, SQL::TIMESTAMP_MS},
    {VARIANT::TIMESTAMP_MICROS, SQL::TIMESTAMP},
    {VARIANT::TIMESTAMP_NANOS, SQL::TIMESTAMP_NS},
    {VARIANT::TIME_MICROS_TZ, SQL::TIME_TZ},
    {VARIANT::TIMESTAMP_MICROS_TZ, SQL::TIMESTAMP_TZ},
    {VARIANT::TIMESTAMP_NANOS_TZ, SQL::TIMESTAMP_TZ_NS},
    {VARIANT::INTERVAL, SQL::INTERVAL},
    {VARIANT::VARCHAR, SQL::VARCHAR},
    {VARIANT::BLOB, SQL::BLOB},
    {VARIANT::BIGNUM, SQL::BIGNUM},
    {VARIANT::BITSTRING, SQL::BIT},
    {VARIANT::GEOMETRY, SQL::GEOMETRY},
    {VARIANT::GEOGRAPHY, SQL::GEOGRAPHY},
    {VARIANT::DECIMAL, SQL::DECIMAL},
    {VARIANT::OBJECT, SQL::STRUCT},
    {VARIANT::ARRAY, SQL::LIST},
  };
  static_assert(std::size(PAIRS) == size_t(VARIANT::ENUM_SIZE));

  static constexpr auto SQL_TYPES = [] {
    std::array<SQL, std::size(PAIRS)> types{};
    for (const auto& [variant, sql] : PAIRS) {
      types[static_cast<uint8_t>(variant)] = sql;
    }
    return types;
  }();

  static constexpr auto FIXED_SIZES = [] {
    std::array<uint8_t, size_t(VARIANT::ENUM_SIZE) + 1> sizes{};
    constexpr auto& KEYS = FixedVariantTypes::kKeys;
    [&]<size_t... I>(std::index_sequence<I...>) {
      ((sizes[static_cast<uint8_t>(KEYS[I])] =
          sizeof(FixedVariantTypes::TypeOf<KEYS[I]>)),
       ...);
    }(std::make_index_sequence<std::size(KEYS)>{});
    return sizes;
  }();

  static constexpr auto VARIANT_TYPES = [] {
    std::array<VARIANT, 256> types;
    types.fill(VARIANT::ENUM_SIZE);
    for (const auto& [variant, sql] : PAIRS) {
      auto& type = types[static_cast<uint8_t>(sql)];
      type = type == VARIANT::ENUM_SIZE ? variant : type;
    }
    return types;
  }();

 public:
  using Set = uint64_t;

  static constexpr SQL ToSQL(VARIANT type) {
    return SQL_TYPES[static_cast<uint8_t>(type)];
  }
  //! BOOL_TRUE for BOOLEAN, ENUM_SIZE for a type that VARIANT doesn't have
  static constexpr VARIANT FromSQL(SQL type) {
    return VARIANT_TYPES[static_cast<uint8_t>(type)];
  }
  static constexpr bool Has(SQL type) {
    return FromSQL(type) != VARIANT::ENUM_SIZE && type != SQL::SQLNULL;
  }

  template<typename... TYPES>
  static constexpr Set SetOf(TYPES... types) {
    return ((Set{1} << static_cast<uint8_t>(types)) | ... | Set{0});
  }
  static constexpr idx_t FixedSize(VARIANT type) {
    return FIXED_SIZES[static_cast<uint8_t>(type)];
  }
  static constexpr Set SetFromSQL(SQL type) {
    if (type == SQL::BOOLEAN) {
      return SetOf(VARIANT::BOOL_TRUE, VARIANT::BOOL_FALSE);
    }
    return Has(type) ? SetOf(FromSQL(type)) : Set{0};
  }
};

}  // namespace duckdb
