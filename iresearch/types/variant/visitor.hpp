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
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

template<typename Visitor, typename ReturnType = Visitor::result_type>
class VariantVisitor {
 public:
  //! Root visits start at depth zero; child visits increment the parent depth.
  template<typename... Args>
  static ReturnType Visit(PlainVariantNode node, idx_t depth, Args&&... args) {
    CheckDepth(depth);
    return VisitValue(node, depth, std::forward<Args>(args)...);
  }

  template<typename... Args>
  static ReturnType Visit(const VariantNode& node, idx_t depth,
                          Args&&... args) {
    CheckDepth(depth);
    if (node.IsNull() || node.IsMissing()) {
      VisitMetadata(VariantLogicalType::VARIANT_NULL, args...);
      return Visitor::VisitNull(std::forward<Args>(args)...);
    }
    return VisitValue(node, depth, std::forward<Args>(args)...);
  }

  template<typename... Args>
  static auto VisitArrayItems(PlainVariantNode array, idx_t depth,
                              Args&&... args) {
    const auto array_data = array.GetNestedData();
    return VisitItems(
      std::views::iota(uint32_t{0}, array_data.child_count), [&](uint32_t i) {
        return Visit(array.GetChild(idx_t{array_data.children_idx} + i),
                     depth + 1, args...);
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
  static child_list_t<ReturnType> VisitObjectItems(PlainVariantNode object,
                                                   idx_t depth,
                                                   Args&&... args) {
    const auto object_data = object.GetNestedData();
    child_list_t<ReturnType> object_items;
    object_items.reserve(object_data.child_count);
    for (idx_t i = 0; i < object_data.child_count; i++) {
      const auto child = object_data.children_idx + i;
      auto val = Visit(object.GetChild(child), depth + 1, args...);
      object_items.emplace_back(object.GetChildKey(child).GetString(),
                                std::move(val));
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
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("VARIANT exceeds maximum recursion depth of ",
                              MAX_RECURSION_DEPTH));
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

  template<typename NODE, typename... Args>
  IRS_FORCE_INLINE static ReturnType VisitValue(const NODE& node, idx_t depth,
                                                Args&&... args) {
    const auto type_id = node.GetTypeId();
    VisitMetadata(type_id, args...);
    return irs::ResolveOr<FixedVariantTypes::Join<TextVariantTypes>>(
      type_id,
      [&]<typename T, VariantLogicalType ID> IRS_FORCE_INLINE {
        if constexpr (std::is_same_v<T, string_t>) {
          return Visitor::template VisitText<ID>(node.GetString(),
                                                 std::forward<Args>(args)...);
        } else {
          return Visitor::template VisitFixed<ID>(
            Load<T>(node.GetDataPointer()), std::forward<Args>(args)...);
        }
      },
      [&] IRS_FORCE_INLINE {
        return VisitOther(node, type_id, depth, std::forward<Args>(args)...);
      });
  }

  template<typename NODE, typename... Args>
  static ReturnType VisitNested(const NODE& node, bool is_object, idx_t depth,
                                Args&&... args) {
    if constexpr (std::is_same_v<NODE, VariantNode>) {
      if (const auto* unshredded = node.GetUnshredded()) {
        return VisitNested(*unshredded, is_object, depth,
                           std::forward<Args>(args)...);
      }
    }
    return is_object
             ? Visitor::VisitObject(node, depth, std::forward<Args>(args)...)
             : Visitor::VisitArray(node, depth, std::forward<Args>(args)...);
  }

  template<typename NODE, typename... Args>
  IRS_FORCE_INLINE static ReturnType VisitOther(const NODE& node,
                                                VariantLogicalType type_id,
                                                idx_t depth, Args&&... args) {
    switch (type_id) {
      case VariantLogicalType::VARIANT_NULL:
        return Visitor::VisitNull(std::forward<Args>(args)...);
      case VariantLogicalType::BOOL_TRUE:
      case VariantLogicalType::BOOL_FALSE:
        return Visitor::VisitBoolean(type_id == VariantLogicalType::BOOL_TRUE,
                                     std::forward<Args>(args)...);
      case VariantLogicalType::DECIMAL: {
        const auto decimal = node.GetDecimal();
        if (decimal.width > DecimalWidth<hugeint_t>::max) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("Can't handle decimal of width: ", decimal.width));
        }
        return irs::Resolve<DecimalTypes>(
          decimal.GetPhysicalType(), [&]<typename T> IRS_FORCE_INLINE {
            return Visitor::template VisitDecimal<T>(
              decimal.template GetValue<T>(), decimal.width, decimal.scale,
              std::forward<Args>(args)...);
          });
      }
      case VariantLogicalType::OBJECT:
      case VariantLogicalType::ARRAY:
        return VisitNested(node, type_id == VariantLogicalType::OBJECT, depth,
                           std::forward<Args>(args)...);
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("VariantLogicalType(", magic_enum::enum_name(type_id),
                  ") not handled"));
    }
  }
};

}  // namespace duckdb
