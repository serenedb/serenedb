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

#include "iresearch/types/variant/shredding_stats.hpp"

#include <array>
#include <utility>

#include "iresearch/types/variant/shredding.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace duckdb {
namespace {

struct ShreddedTypes {
  static constexpr auto kTypes = [] {
    //! Skip the 'VARIANT_NULL' type, we can't shred on NULL
    std::array<VariantLogicalType,
               static_cast<uint8_t>(VariantLogicalType::ENUM_SIZE) - 1>
      types;
    for (uint8_t i = 0; i < types.size(); i++) {
      types[i] = static_cast<VariantLogicalType>(i + 1);
    }
    return types;
  }();

  static LogicalType Primitive(VariantLogicalType type) {
    return VariantTypes::ToSQL(type);
  }

  LogicalType Typed(LogicalType type, bool is_consistent) const {
    const bool fully_consistent = is_consistent && !force_partial;
    if (fully_consistent && !type.IsNested()) {
      // fully consistent and this is a primitive type - we can flatten the type
      // entirely
      return type;
    }
    child_list_t<LogicalType> child_types;
    child_types.emplace_back("typed_value", std::move(type));
    if (!fully_consistent) {
      child_types.emplace_back("untyped_value_index", LogicalType::UINTEGER);
    }
    return LogicalType::STRUCT(std::move(child_types));
  }

  static std::optional<LogicalType> TooDeep() { return std::nullopt; }

  bool force_partial;
};

}  // namespace

void VariantColumnStatsData::AddDecimal(const VariantDecimalData& decimal) {
  if (CountOf(VariantLogicalType::DECIMAL) == 1) {
    decimal_width = decimal.width;
    decimal_scale = decimal.scale;
    decimal_consistent = true;
  } else if (decimal.width != decimal_width || decimal.scale != decimal_scale) {
    decimal_consistent = false;
  }
}

std::pair<VariantLogicalType, idx_t> VariantColumnStatsData::MostFrequentType(
  std::span<const VariantLogicalType> types) const {
  std::pair<VariantLogicalType, idx_t> result{};
  for (const auto type : types) {
    if (type == VariantLogicalType::DECIMAL && !decimal_consistent) {
      //! Can't shred on DECIMAL, not consistent
      continue;
    }
    auto count = CountOf(type);
    if (type == VariantLogicalType::BOOL_TRUE) {
      count += CountOf(VariantLogicalType::BOOL_FALSE);
    }
    if (count > result.second) {
      result = {type, count};
    }
  }
  return result;
}

VariantColumnStatsData& VariantShreddingStats::GetOrCreateField(
  VariantColumnStatsData& column, std::string_view name, size_t& next) {
  if (next == column.fields.size() || column.fields[next]->name != name) {
    const auto [position, is_new] =
      column.field_positions.try_emplace(name, column.fields.size());
    next = position->second;
    if (is_new) {
      auto& field = columns.emplace_back();
      field.name = name;
      column.fields.push_back(&field);
    }
  }
  return *column.fields[next++];
}

IRS_FORCE_INLINE void VariantShreddingStats::Add(
  const UnifiedVariantVectorData& variant, idx_t row, uint32_t values_idx,
  VariantColumnStatsData& column, idx_t depth) {
  constexpr auto kDetailed =
    VariantTypes::SetOf(VariantLogicalType::DECIMAL, VariantLogicalType::OBJECT,
                        VariantLogicalType::ARRAY);
  const auto type_id = variant.GetTypeId(row, values_idx);
  column.CountOf(type_id)++;
  if (kDetailed & VariantTypes::SetOf(type_id)) {
    AddDetails(variant, row, values_idx, type_id, column, depth);
  }
}

void VariantShreddingStats::AddDetails(const UnifiedVariantVectorData& variant,
                                       idx_t row, uint32_t values_idx,
                                       VariantLogicalType type_id,
                                       VariantColumnStatsData& column,
                                       idx_t depth) {
  if (type_id == VariantLogicalType::DECIMAL) {
    column.AddDecimal(
      VariantUtils::DecodeDecimalData(variant, row, values_idx));
    return;
  }
  if (depth >= max_depth) {
    return;
  }
  const auto nested = VariantUtils::DecodeNestedData(variant, row, values_idx);
  if (type_id == VariantLogicalType::OBJECT) {
    size_t next = 0;
    for (uint32_t i = 0; i < nested.child_count; i++) {
      const auto child = nested.children_idx + i;
      const auto& key = variant.GetKey(row, variant.GetKeysIndex(row, child));
      Add(variant, row, variant.GetValuesIndex(row, child),
          GetOrCreateField(column, key.AsView(), next), depth + 1);
    }
    return;
  }
  if (!column.element) {
    column.element = &columns.emplace_back();
  }
  for (uint32_t i = 0; i < nested.child_count; i++) {
    Add(variant, row, variant.GetValuesIndex(row, nested.children_idx + i),
        *column.element, depth + 1);
  }
}

void VariantShreddingStats::Update(const Vector& input, idx_t count) {
  RecursiveUnifiedVectorFormat recursive_format;
  Vector::RecursiveToUnifiedFormat(input, recursive_format);
  UnifiedVariantVectorData variant(recursive_format);

  for (idx_t i = 0; i < count; i++) {
    if (variant.RowIsValid(i)) {
      Add(variant, i, 0, columns[0], 0);
    } else {
      columns[0].CountOf(VariantLogicalType::VARIANT_NULL)++;
    }
  }
}

LogicalType VariantShreddingStats::GetShreddedType(bool force_partial) const {
  child_list_t<LogicalType> child_types;
  child_types.emplace_back("unshredded", VariantShredding::GetUnshreddedType());
  if (auto type = BuildType(ShreddedTypes{force_partial})) {
    child_types.emplace_back("shredded", std::move(*type));
  }
  return LogicalType::STRUCT(std::move(child_types));
}

}  // namespace duckdb
