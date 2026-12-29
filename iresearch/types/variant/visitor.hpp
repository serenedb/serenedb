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

#include <absl/algorithm/container.h>

#include <magic_enum/magic_enum.hpp>
#include <ranges>
#include <type_traits>
#include <vector>

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/variant/iterator.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

template<typename Visitor, typename ReturnType = typename Visitor::result_type>
class VariantVisitor {
  struct PlainValue {
    const UnifiedVariantVectorData& variant;
    idx_t row;
    uint32_t values_idx;

    const_data_ptr_t GetData() const {
      return VariantUtils::GetValueData(variant, row, values_idx);
    }
    string_t GetString() const {
      return VariantUtils::DecodeStringData(variant, row, values_idx);
    }
    VariantDecimalData GetDecimal() const {
      return VariantUtils::DecodeDecimalData(variant, row, values_idx);
    }

    template<typename... Args>
    ReturnType VisitNested(bool is_object, idx_t depth, Args&&... args) const {
      const auto nested =
        VariantUtils::DecodeNestedData(variant, row, values_idx);
      return is_object ? Visitor::VisitObject(variant, row, nested, depth,
                                              std::forward<Args>(args)...)
                       : Visitor::VisitArray(variant, row, nested, depth,
                                             std::forward<Args>(args)...);
    }
  };

  struct NodeValue {
    const VariantNode& node;

    const_data_ptr_t GetData() const { return node.GetDataPointer(); }
    string_t GetString() const { return node.GetString(); }
    VariantDecimalData GetDecimal() const { return node.GetDecimal(); }

    template<typename... Args>
    ReturnType VisitNested(bool is_object, idx_t depth, Args&&... args) const {
      return is_object
               ? Visitor::VisitObject(node, depth, std::forward<Args>(args)...)
               : Visitor::VisitArray(node, depth, std::forward<Args>(args)...);
    }
  };

 public:
  //! Root visits start at depth zero; child visits increment the parent depth.
  template<typename... Args>
  static ReturnType Visit(const UnifiedVariantVectorData& variant, idx_t row,
                          uint32_t values_idx, idx_t depth, Args&&... args) {
    CheckDepth(depth);
    if (!variant.RowIsValid(row)) {
      VisitMetadata(VariantLogicalType::VARIANT_NULL, args...);
      return Visitor::VisitNull(std::forward<Args>(args)...);
    }

    return VisitValue(PlainValue{variant, row, values_idx},
                      variant.GetTypeId(row, values_idx), depth,
                      std::forward<Args>(args)...);
  }

  template<typename... Args>
  static ReturnType Visit(const VariantNode& node, idx_t depth,
                          Args&&... args) {
    CheckDepth(depth);
    if (node.IsNull() || node.IsMissing()) {
      VisitMetadata(VariantLogicalType::VARIANT_NULL, args...);
      return Visitor::VisitNull(std::forward<Args>(args)...);
    }
    return VisitValue(NodeValue{node}, node.GetTypeId(), depth,
                      std::forward<Args>(args)...);
  }

  template<typename... Args>
  static auto VisitArrayItems(const UnifiedVariantVectorData& variant,
                              idx_t row, const VariantNestedData& array_data,
                              idx_t depth, Args&&... args) {
    return VisitItems(
      std::views::iota(uint32_t{0}, array_data.child_count), [&](uint32_t i) {
        const auto values_index =
          variant.GetValuesIndex(row, array_data.children_idx + i);
        return Visit(variant, row, values_index, depth + 1, args...);
      });
  }

  template<typename... Args>
  static auto VisitArrayItems(const VariantNode& array, idx_t depth,
                              Args&&... args) {
    return VisitItems(array.GetArrayChildren(), [&](const VariantNode& child) {
      return Visit(child, depth + 1, args...);
    });
  }

  template<typename... Args>
  static child_list_t<ReturnType> VisitObjectItems(
    const UnifiedVariantVectorData& variant, idx_t row,
    const VariantNestedData& object_data, idx_t depth, Args&&... args) {
    child_list_t<ReturnType> object_items;
    object_items.reserve(object_data.child_count);
    for (idx_t i = 0; i < object_data.child_count; i++) {
      auto values_index =
        variant.GetValuesIndex(row, object_data.children_idx + i);
      auto val = Visit(variant, row, values_index, depth + 1, args...);

      auto keys_index = variant.GetKeysIndex(row, object_data.children_idx + i);
      auto& key = variant.GetKey(row, keys_index);

      object_items.emplace_back(key.GetString(), std::move(val));
    }
    absl::c_stable_sort(
      object_items, [](const std::pair<Identifier, ReturnType>& lhs,
                       const std::pair<Identifier, ReturnType>& rhs) {
        return lhs.first.GetIdentifierName() < rhs.first.GetIdentifierName();
      });
    return object_items;
  }

 private:
  static constexpr idx_t MAX_RECURSION_DEPTH = 128;

  static void CheckDepth(idx_t depth) {
    if (depth >= MAX_RECURSION_DEPTH) {
      throw InvalidInputException(
        "VARIANT exceeds maximum recursion depth of %d", MAX_RECURSION_DEPTH);
    }
  }

 private:
  template<typename ITEMS, typename F>
  static auto VisitItems(const ITEMS& items, F&& visit) {
    if constexpr (std::is_void_v<ReturnType>) {
      for (const auto item : items) {
        visit(item);
      }
    } else {
      std::vector<ReturnType> results;
      results.reserve(items.size());
      for (const auto item : items) {
        results.emplace_back(visit(item));
      }
      return results;
    }
  }

  template<typename... Args>
  static void VisitMetadata(VariantLogicalType type_id, Args&&... args) {
    if constexpr (requires { Visitor::VisitMetadata(type_id, args...); }) {
      Visitor::VisitMetadata(type_id, args...);
    }
  }

  template<typename VALUE, typename... Args>
  IRS_FORCE_INLINE static ReturnType VisitValue(const VALUE& value,
                                                VariantLogicalType type_id,
                                                idx_t depth, Args&&... args) {
    VisitMetadata(type_id, args...);
    return irs::ResolveOr<FixedVariantTypes>(
      type_id,
      [&]<typename T, VariantLogicalType ID> IRS_FORCE_INLINE {
        return VisitFixed<ID>(Load<T>(value.GetData()),
                              std::forward<Args>(args)...);
      },
      [&] IRS_FORCE_INLINE {
        return VisitOther(value, type_id, depth, std::forward<Args>(args)...);
      });
  }

  template<VariantLogicalType ID, typename T, typename... Args>
  IRS_FORCE_INLINE static ReturnType VisitFixed(T value, Args&&... args) {
    if constexpr (ID == VariantLogicalType::UUID) {
      return Visitor::VisitUUID(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, float>) {
      return Visitor::VisitFloat(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, double>) {
      return Visitor::VisitDouble(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, date_t>) {
      return Visitor::VisitDate(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, interval_t>) {
      return Visitor::VisitInterval(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, dtime_t>) {
      return Visitor::VisitTime(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, dtime_ns_t>) {
      return Visitor::VisitTimeNanos(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, dtime_tz_t>) {
      return Visitor::VisitTimeTZ(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, timestamp_sec_t>) {
      return Visitor::VisitTimestampSec(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, timestamp_ms_t>) {
      return Visitor::VisitTimestampMs(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, timestamp_t>) {
      return Visitor::VisitTimestamp(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, timestamp_ns_t>) {
      return Visitor::VisitTimestampNanos(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, timestamp_tz_t>) {
      return Visitor::VisitTimestampTZ(value, std::forward<Args>(args)...);
    } else if constexpr (std::is_same_v<T, timestamp_tz_ns_t>) {
      return Visitor::VisitTimestampTZNanos(value, std::forward<Args>(args)...);
    } else {
      return Visitor::template VisitInteger<T>(value,
                                               std::forward<Args>(args)...);
    }
  }

  template<typename VALUE, typename... Args>
  IRS_FORCE_INLINE static ReturnType VisitOther(const VALUE& value,
                                                VariantLogicalType type_id,
                                                idx_t depth, Args&&... args) {
    switch (type_id) {
      case VariantLogicalType::VARIANT_NULL:
        return Visitor::VisitNull(std::forward<Args>(args)...);
      case VariantLogicalType::BOOL_TRUE:
      case VariantLogicalType::BOOL_FALSE:
        return Visitor::VisitBoolean(type_id == VariantLogicalType::BOOL_TRUE,
                                     std::forward<Args>(args)...);
      case VariantLogicalType::VARCHAR:
        return Visitor::VisitString(value.GetString(),
                                    std::forward<Args>(args)...);
      case VariantLogicalType::BLOB:
        return Visitor::VisitBlob(value.GetString(),
                                  std::forward<Args>(args)...);
      case VariantLogicalType::BIGNUM:
        return Visitor::VisitBignum(value.GetString(),
                                    std::forward<Args>(args)...);
      case VariantLogicalType::GEOMETRY:
        return Visitor::VisitGeometry(value.GetString(),
                                      std::forward<Args>(args)...);
      case VariantLogicalType::BITSTRING:
        return Visitor::VisitBitstring(value.GetString(),
                                       std::forward<Args>(args)...);
      case VariantLogicalType::DECIMAL: {
        const auto decimal = value.GetDecimal();
        if (decimal.width > DecimalWidth<hugeint_t>::max) {
          throw InternalException("Can't handle decimal of width: %d",
                                  decimal.width);
        }
        return irs::Resolve<DecimalTypes>(
          decimal.GetPhysicalType(), [&]<typename T> IRS_FORCE_INLINE {
            return Visitor::template VisitDecimal<T>(
              Load<T>(decimal.value_ptr), decimal.width, decimal.scale,
              std::forward<Args>(args)...);
          });
      }
      case VariantLogicalType::OBJECT:
      case VariantLogicalType::ARRAY:
        return value.VisitNested(type_id == VariantLogicalType::OBJECT, depth,
                                 std::forward<Args>(args)...);
      default:
        throw InternalException("VariantLogicalType(%s) not handled",
                                magic_enum::enum_name(type_id));
    }
  }
};

}  // namespace duckdb
