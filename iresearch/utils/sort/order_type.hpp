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

#include <magic_enum/magic_enum.hpp>
#include <string_view>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/meta/enum_util.hpp"

namespace duckdb {

enum class OrderType : uint8_t {
  INVALID = 0,
  ORDER_DEFAULT = 1,
  ASCENDING = 2,
  DESCENDING = 3,
};

inline constexpr EnumAlias<OrderType> kOrderTypeAliases[] = {
  {"DEFAULT", OrderType::ORDER_DEFAULT},
  {"ASC", OrderType::ASCENDING},
  {"DESC", OrderType::DESCENDING},
};

template<>
inline constexpr std::span<const EnumAlias<OrderType>> kEnumAliases<OrderType> =
  kOrderTypeAliases;

enum class OrderByNullType : uint8_t {
  INVALID = 0,
  ORDER_DEFAULT = 1,
  NULLS_FIRST = 2,
  NULLS_LAST = 3,
};

inline constexpr EnumAlias<OrderByNullType> kOrderByNullTypeAliases[] = {
  {"DEFAULT", OrderByNullType::ORDER_DEFAULT},
  {"NULLS_FIRST", OrderByNullType::NULLS_FIRST},
  {"NULLS_LAST", OrderByNullType::NULLS_LAST},
};

template<>
inline constexpr std::span<const EnumAlias<OrderByNullType>>
  kEnumAliases<OrderByNullType> = kOrderByNullTypeAliases;

constexpr std::string_view OrderSuffix(OrderType type) noexcept {
  switch (type) {
    case OrderType::ASCENDING:
      return " ASC";
    case OrderType::DESCENDING:
      return " DESC";
    default:
      return {};
  }
}

constexpr std::string_view OrderSuffix(OrderByNullType nulls) noexcept {
  switch (nulls) {
    case OrderByNullType::NULLS_FIRST:
      return " NULLS FIRST";
    case OrderByNullType::NULLS_LAST:
      return " NULLS LAST";
    default:
      return {};
  }
}

enum class DefaultOrderByNullType : uint8_t {
  INVALID = 0,
  NULLS_FIRST = 2,
  NULLS_LAST = 3,
  NULLS_FIRST_ON_ASC_LAST_ON_DESC = 4,
  NULLS_LAST_ON_ASC_FIRST_ON_DESC = 5,
};

}  // namespace duckdb
namespace magic_enum {

template<>
constexpr customize::customize_t customize::enum_name<duckdb::OrderByNullType>(
  duckdb::OrderByNullType value) noexcept {
  switch (value) {
    case duckdb::OrderByNullType::NULLS_FIRST:
      return "NULLS FIRST";
    case duckdb::OrderByNullType::NULLS_LAST:
      return "NULLS LAST";
    default:
      return default_tag;
  }
}

}  // namespace magic_enum
