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

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_replace.h>

#include <span>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/sort/order_type.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct OrderModifiers {
  OrderModifiers() = default;
  constexpr OrderModifiers(OrderType order_type, OrderByNullType null_type)
    : order_type(order_type), null_type(null_type) {}

  OrderType order_type = OrderType::ASCENDING;
  OrderByNullType null_type = OrderByNullType::NULLS_LAST;

  bool operator==(const OrderModifiers& other) const = default;

  static OrderModifiers Parse(const std::string& val) {
    auto lcase = absl::StrReplaceAll(absl::AsciiStrToLower(val), {{"_", " "}});
    OrderType order_type;
    if (absl::StartsWith(lcase, "asc")) {
      order_type = OrderType::ASCENDING;
    } else if (absl::StartsWith(lcase, "desc")) {
      order_type = OrderType::DESCENDING;
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("create_sort_key modifier must start with either ASC or DESC"));
    }
    OrderByNullType null_type;
    if (absl::EndsWith(lcase, "nulls first")) {
      null_type = OrderByNullType::NULLS_FIRST;
    } else if (absl::EndsWith(lcase, "nulls last")) {
      null_type = OrderByNullType::NULLS_LAST;
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("create_sort_key modifier must end with either "
                              "NULLS FIRST or NULLS LAST"));
    }
    return OrderModifiers(order_type, null_type);
  }
};

struct CreateSortKeyHelpers {
  static idx_t FixedWidth(PhysicalType type);
  static void CreateSortKey(DataChunk& input,
                            std::span<const OrderModifiers> modifiers,
                            Vector& result);
  static idx_t CreateSortKey(const LogicalType& type, const_data_ptr_t value,
                             OrderModifiers modifiers, data_ptr_t result);
  static void AppendSortKey(const LogicalType& type, const_data_ptr_t value,
                            OrderModifiers modifiers, std::string& key);
  static void CreateSortKey(const Vector& input, OrderModifiers modifiers,
                            Vector& result) {
    CreateSortKey(input, input.size(), modifiers, result);
  }
  static void CreateSortKey(const Vector& input, idx_t count,
                            OrderModifiers modifiers, Vector& result);
  static bool CreateCheckedSortKey(const Vector& input, idx_t count,
                                   OrderModifiers modifiers, Vector& result);
  static bool IsNullSortKey(const_data_ptr_t data, OrderByNullType null_order);
  static idx_t DecodeSortKey(string_t sort_key, Vector& result,
                             idx_t result_idx, OrderModifiers modifiers);
  static void DecodeSortKeys(std::span<const string_t> sort_keys,
                             Vector& result, OrderModifiers modifiers);
  static void DecodeSortKey(string_t sort_key, DataChunk& result,
                            idx_t result_idx,
                            std::span<const OrderModifiers> modifiers);
  static void CreateSortKeyWithValidity(const Vector& input, Vector& result,
                                        const OrderModifiers& modifiers,
                                        idx_t count);
  static void CopyValidity(const Vector& input, idx_t count, Vector& result);
  static void CreateSortKeyOfArguments(
    DataChunk& arguments, std::span<const OrderModifiers> modifiers,
    Vector& result);

  static void CreateExactSortKey(const Vector& input, idx_t count,
                                 OrderModifiers modifiers, Vector& result);
  static void CreateExactSortKey(DataChunk& input,
                                 std::span<const OrderModifiers> modifiers,
                                 Vector& result);
};

}  // namespace duckdb
