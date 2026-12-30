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

#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct VariantColumnStatsData {
 public:
  void AddDecimal(const VariantDecimalData& decimal);

  idx_t& CountOf(VariantLogicalType type) {
    return type_counts[static_cast<uint8_t>(type)];
  }
  idx_t CountOf(VariantLogicalType type) const {
    return type_counts[static_cast<uint8_t>(type)];
  }
  idx_t TotalCount() const { return absl::c_accumulate(type_counts, idx_t{0}); }
  std::pair<VariantLogicalType, idx_t> MostFrequentType(
    std::span<const VariantLogicalType> types) const;

 public:
  //! Count of each variant type encountered
  idx_t type_counts[static_cast<uint8_t>(VariantLogicalType::ENUM_SIZE)] = {0};
  uint32_t decimal_width = 0;
  uint32_t decimal_scale = 0;
  bool decimal_consistent = false;

  std::string name;
  irs::TrackedVector<VariantColumnStatsData*> fields;
  irs::TrackedFlatHashMap<std::string, size_t> field_positions;
  VariantColumnStatsData* element = nullptr;
};

struct VariantShreddingStats {
 public:
  static constexpr idx_t MAX_DEPTH = 128;

  explicit VariantShreddingStats(idx_t max_depth = MAX_DEPTH)
    : max_depth(max_depth), columns(1) {}
  VariantShreddingStats(const VariantShreddingStats&) = delete;
  VariantShreddingStats& operator=(const VariantShreddingStats&) = delete;

 public:
  void Update(const Vector& input, idx_t count);
  //! If force_partial is set, every level keeps its 'untyped_value_index'
  //! (overlay) column even when the sampled values are fully consistent -
  //! allowing later inconsistent values to be partially shredded.
  LogicalType GetShreddedType(bool force_partial = false) const;

  template<typename TYPES>
  std::optional<LogicalType> BuildType(const TYPES& types) const {
    return BuildType(types, columns[0], columns[0].TotalCount(), 0);
  }

 private:
  void Add(const UnifiedVariantVectorData& variant, idx_t row,
           uint32_t values_idx, VariantColumnStatsData& column, idx_t depth);
  void AddDetails(const UnifiedVariantVectorData& variant, idx_t row,
                  uint32_t values_idx, VariantLogicalType type_id,
                  VariantColumnStatsData& column, idx_t depth);
  VariantColumnStatsData& GetOrCreateField(VariantColumnStatsData& column,
                                           std::string_view name, size_t& next);

  template<typename TYPES>
  std::optional<LogicalType> BuildType(const TYPES& types,
                                       const VariantColumnStatsData& column,
                                       idx_t total_count, idx_t depth) const {
    const auto column_count = column.TotalCount();
    if (column_count > total_count) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Column count is larger than parent count - this "
                              "should not be possible"));
    }
    const auto null_count = column.CountOf(VariantLogicalType::VARIANT_NULL);
    if (null_count == column_count) {
      //! All NULL, emit INT32
      return types.Typed(LogicalType::INTEGER, null_count == total_count);
    }
    const auto [type_id, type_count] = column.MostFrequentType(types.kTypes);
    if (!type_count) {
      return std::nullopt;
    }
    const bool is_consistent = type_count + null_count == total_count;
    switch (type_id) {
      case VariantLogicalType::OBJECT: {
        if (depth >= max_depth) {
          return types.TooDeep();
        }
        child_list_t<LogicalType> fields;
        for (const auto* field : column.fields) {
          if (field->name.empty()) {
            //! Do not include empty field names in the shredded type!
            continue;
          }
          if (auto type = BuildType(types, *field, total_count, depth + 1)) {
            fields.emplace_back(field->name, std::move(*type));
          }
        }
        if (fields.empty()) {
          return std::nullopt;
        }
        absl::c_sort(fields, [](const auto& a, const auto& b) {
          return a.first.GetIdentifierName() < b.first.GetIdentifierName();
        });
        // always set objects as not being fully consistent
        return types.Typed(LogicalType::STRUCT(std::move(fields)), false);
      }
      case VariantLogicalType::ARRAY: {
        if (depth >= max_depth) {
          return types.TooDeep();
        }
        const auto& element = *column.element;
        auto type = BuildType(types, element, element.TotalCount(), depth + 1);
        if (!type) {
          return std::nullopt;
        }
        return types.Typed(LogicalType::LIST(*type), is_consistent);
      }
      case VariantLogicalType::DECIMAL:
        return types.Typed(
          LogicalType::DECIMAL(static_cast<uint8_t>(column.decimal_width),
                               static_cast<uint8_t>(column.decimal_scale)),
          is_consistent);
      default:
        return types.Typed(types.Primitive(type_id), is_consistent);
    }
  }

 private:
  idx_t max_depth;
  //! Nested type analysis
  irs::TrackedDeque<VariantColumnStatsData> columns;
};

}  // namespace duckdb
