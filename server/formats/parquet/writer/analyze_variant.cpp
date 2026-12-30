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

#include <stdint.h>

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/containers/entries_by_key.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/column_writer.hpp"
#include "server/formats/parquet/writer.hpp"
#include "server/formats/parquet/writer/variant.hpp"

namespace duckdb {

static constexpr idx_t kMaxShreddingDepth = 32;

std::unique_ptr<ParquetAnalyzeSchemaState>
VariantColumnWriter::AnalyzeSchemaInit() {
  if (child_writers.size() == 2 && !is_analyzed) {
    return std::make_unique<VariantAnalyzeSchemaState>();
  }
  //! Variant is already shredded explicitly, no need to analyze
  return nullptr;
}

static void AnalyzeSchemaInternal(VariantAnalyzeData& state,
                                  UnifiedVariantVectorData& variant, idx_t row,
                                  uint32_t values_index, idx_t depth) {
  state.total_count++;
  if (!variant.RowIsValid(row)) {
    state.type_map[static_cast<uint8_t>(VariantLogicalType::VARIANT_NULL)]++;
    return;
  }

  auto type_id = variant.GetTypeId(row, values_index);
  state.type_map[static_cast<uint8_t>(type_id)]++;

  if (depth == kMaxShreddingDepth && (type_id == VariantLogicalType::OBJECT ||
                                      type_id == VariantLogicalType::ARRAY)) {
    return;
  }
  if (type_id == VariantLogicalType::OBJECT) {
    if (!state.object_data) {
      state.object_data = std::make_unique<ObjectAnalyzeData>();
    }
    auto& object_data = *state.object_data;

    auto nested_data =
      VariantUtils::DecodeNestedData(variant, row, values_index);
    for (idx_t i = 0; i < nested_data.child_count; i++) {
      auto child_values_index =
        variant.GetValuesIndex(row, i + nested_data.children_idx);
      auto child_key_index =
        variant.GetKeysIndex(row, i + nested_data.children_idx);

      auto& key = variant.GetKey(row, child_key_index);
      auto& child_state = object_data.fields[key.AsView()];
      AnalyzeSchemaInternal(child_state, variant, row, child_values_index,
                            depth + 1);
    }
  } else if (type_id == VariantLogicalType::ARRAY) {
    if (!state.array_data) {
      state.array_data = std::make_unique<ArrayAnalyzeData>();
    }
    auto& array_data = *state.array_data;
    auto nested_data =
      VariantUtils::DecodeNestedData(variant, row, values_index);
    for (idx_t i = 0; i < nested_data.child_count; i++) {
      auto child_values_index =
        variant.GetValuesIndex(row, i + nested_data.children_idx);
      auto& child_state = array_data.child;
      AnalyzeSchemaInternal(child_state, variant, row, child_values_index,
                            depth + 1);
    }
  } else if (type_id == VariantLogicalType::DECIMAL) {
    auto decimal_data =
      VariantUtils::DecodeDecimalData(variant, row, values_index);
    auto decimal_count =
      state.type_map[static_cast<uint8_t>(VariantLogicalType::DECIMAL)];
    decimal_count--;
    if (!decimal_count) {
      state.decimal_width = decimal_data.width;
      state.decimal_scale = decimal_data.scale;
      state.decimal_consistent = true;
      return;
    }
    if (!state.decimal_consistent) {
      return;
    }
    if (decimal_data.width != state.decimal_width ||
        decimal_data.scale != state.decimal_scale) {
      state.decimal_consistent = false;
    }
  } else if (type_id == VariantLogicalType::BOOL_FALSE) {
    //! Move it to bool_true to have the counts all in one place
    state.type_map[static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE)]++;
    state.type_map[static_cast<uint8_t>(VariantLogicalType::BOOL_FALSE)]--;
  }
}

void VariantColumnWriter::AnalyzeSchema(ParquetAnalyzeSchemaState& state_p,
                                        Vector& input, idx_t count) {
  auto& state = downCast<VariantAnalyzeSchemaState>(state_p);

  RecursiveUnifiedVectorFormat recursive_format;
  Vector::RecursiveToUnifiedFormat(input, recursive_format);
  UnifiedVariantVectorData variant(recursive_format);

  for (idx_t i = 0; i < count; i++) {
    AnalyzeSchemaInternal(state.analyze_data, variant, i, 0, 0);
  }
}

namespace {

struct ShredAnalysisState {
  idx_t highest_count = 0;
  LogicalType type = LogicalType::INVALID;
};

}  // namespace

template<VariantLogicalType VARIANT_TYPE, LogicalTypeId SHREDDED_TYPE>
static void CheckPrimitive(const VariantAnalyzeData& state,
                           ShredAnalysisState& result) {
  auto count = state.type_map[static_cast<uint8_t>(VARIANT_TYPE)];
  if (count <= result.highest_count) {
    return;
  }
  if (VARIANT_TYPE == VariantLogicalType::DECIMAL) {
    D_ASSERT(count);
    if (!state.decimal_consistent) {
      return;
    }
    result.highest_count = count;
    result.type =
      LogicalType::DECIMAL(state.decimal_width, state.decimal_scale);
  } else {
    result.highest_count = count;
    result.type = SHREDDED_TYPE;
  }
}

static bool ConstructShreddedType(const VariantAnalyzeData& state,
                                  LogicalType& out, idx_t depth) {
  ShredAnalysisState result;

  if (state.type_map[0] == state.total_count) {
    //! All NULL, emit INT32
    out = LogicalType::INTEGER;
    return true;
  }

  CheckPrimitive<VariantLogicalType::BOOL_TRUE, LogicalTypeId::BOOLEAN>(state,
                                                                        result);
  CheckPrimitive<VariantLogicalType::INT8, LogicalTypeId::TINYINT>(state,
                                                                   result);
  CheckPrimitive<VariantLogicalType::INT16, LogicalTypeId::SMALLINT>(state,
                                                                     result);
  CheckPrimitive<VariantLogicalType::INT32, LogicalTypeId::INTEGER>(state,
                                                                    result);
  CheckPrimitive<VariantLogicalType::INT64, LogicalTypeId::BIGINT>(state,
                                                                   result);
  CheckPrimitive<VariantLogicalType::FLOAT, LogicalTypeId::FLOAT>(state,
                                                                  result);
  CheckPrimitive<VariantLogicalType::DOUBLE, LogicalTypeId::DOUBLE>(state,
                                                                    result);
  CheckPrimitive<VariantLogicalType::DECIMAL, LogicalTypeId::DECIMAL>(state,
                                                                      result);
  CheckPrimitive<VariantLogicalType::DATE, LogicalTypeId::DATE>(state, result);
  CheckPrimitive<VariantLogicalType::TIME_MICROS, LogicalTypeId::TIME>(state,
                                                                       result);
  CheckPrimitive<VariantLogicalType::TIMESTAMP_MICROS,
                 LogicalTypeId::TIMESTAMP>(state, result);
  CheckPrimitive<VariantLogicalType::TIMESTAMP_NANOS,
                 LogicalTypeId::TIMESTAMP_NS>(state, result);
  CheckPrimitive<VariantLogicalType::TIMESTAMP_MICROS_TZ,
                 LogicalTypeId::TIMESTAMP_TZ>(state, result);
  CheckPrimitive<VariantLogicalType::TIMESTAMP_NANOS_TZ,
                 LogicalTypeId::TIMESTAMP_TZ_NS>(state, result);
  CheckPrimitive<VariantLogicalType::BLOB, LogicalTypeId::BLOB>(state, result);
  CheckPrimitive<VariantLogicalType::VARCHAR, LogicalTypeId::VARCHAR>(state,
                                                                      result);
  CheckPrimitive<VariantLogicalType::UUID, LogicalTypeId::UUID>(state, result);
  // these types are not natively supported in Parquet - we convert them during
  // write during analysis map them to the type we convert them into
  CheckPrimitive<VariantLogicalType::UINT8, LogicalTypeId::SMALLINT>(state,
                                                                     result);
  CheckPrimitive<VariantLogicalType::UINT16, LogicalTypeId::INTEGER>(state,
                                                                     result);
  CheckPrimitive<VariantLogicalType::UINT32, LogicalTypeId::BIGINT>(state,
                                                                    result);
  CheckPrimitive<VariantLogicalType::UINT64, LogicalTypeId::BIGINT>(state,
                                                                    result);
  CheckPrimitive<VariantLogicalType::UINT128, LogicalTypeId::BIGINT>(state,
                                                                     result);
  CheckPrimitive<VariantLogicalType::INT128, LogicalTypeId::BIGINT>(state,
                                                                    result);

  auto array_count =
    state.type_map[static_cast<uint8_t>(VariantLogicalType::ARRAY)];
  auto object_count =
    state.type_map[static_cast<uint8_t>(VariantLogicalType::OBJECT)];
  if (array_count > object_count) {
    if (array_count > result.highest_count) {
      if (depth >= kMaxShreddingDepth) {
        out = LogicalType::VARIANT();
        return true;
      }
      auto& array_data = *state.array_data;
      LogicalType child_type;
      if (!ConstructShreddedType(array_data.child, child_type, depth + 1)) {
        return false;
      }
      out = LogicalType::LIST(child_type);
      return true;
    }
  } else {
    if (object_count > result.highest_count) {
      if (depth >= kMaxShreddingDepth) {
        out = LogicalType::VARIANT();
        return true;
      }
      auto& object_data = *state.object_data;

      //! TODO: implement some logic to determine which fields are worth
      //! shredding, considering the overhead when only 10% of rows make use of
      //! the field
      child_list_t<LogicalType> field_types;
      for (const auto* field :
           irs::containers::EntriesByKey(object_data.fields)) {
        if (field->first.empty()) {
          continue;
        }
        LogicalType child_type;
        if (!ConstructShreddedType(field->second, child_type, depth + 1)) {
          // cannot shred on this field - skip
          continue;
        }
        field_types.emplace_back(field->first, child_type);
      }
      if (field_types.empty()) {
        // no field types to shred on - avoid shredding
        return false;
      }
      out = LogicalType::STRUCT(field_types);
      return true;
    }
  }
  if (result.type.id() == LogicalTypeId::INVALID) {
    return false;
  }
  out = result.type;
  return true;
}

void VariantColumnWriter::AnalyzeSchemaFinalize(
  const ParquetAnalyzeSchemaState& state_p) {
  auto& state = downCast<VariantAnalyzeSchemaState>(state_p);
  LogicalType shredded_type;
  if (!ConstructShreddedType(state.analyze_data, shredded_type, 0)) {
    //! Can't shred, keep the original children
    //! Mark as analyzed to prevent re-analysis from modifying child_writers
    //! after InitializeSchemaElements has already locked in the schema
    is_analyzed = true;
    return;
  }
  is_analyzed = true;
  analyzed_shredding_type = ShreddingType(shredded_type);
  auto typed_value = TransformTypedValueRecursive(shredded_type);
  auto& schema = Schema();
  auto& context = writer.GetContext();
  D_ASSERT(child_writers.size() == 2);
  child_writers.pop_back();
  //! Recreate the column writer for 'value' because this is now "optional"
  child_writers.push_back(ColumnWriter::CreateWriterRecursive(
    context, writer, schema_path, LogicalType::BLOB, "value", false, nullptr,
    nullptr, schema.max_repeat, schema.max_define + 1, true));
  child_writers.push_back(ColumnWriter::CreateWriterRecursive(
    context, writer, schema_path, typed_value, "typed_value", false, nullptr,
    nullptr, schema.max_repeat, schema.max_define + 1, true));
}

bool VariantColumnWriter::TryExportPreparedShreddingType(
  ShreddingType& result) const {
  if (analyzed_shredding_type.set) {
    result = analyzed_shredding_type.Copy();
    return true;
  }
  return StructColumnWriter::TryExportPreparedShreddingType(result);
}

}  // namespace duckdb
