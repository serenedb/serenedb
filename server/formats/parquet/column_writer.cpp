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

#include "server/formats/parquet/column_writer.hpp"

#include <algorithm>
#include <bit>
#include <limits>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/types/datetime.hpp"
#include "iresearch/types/double_na_equal.hpp"
#include "iresearch/types/hash.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/validity_range.hpp"
#include "parquet_types.h"
#include "server/formats/field_ids.hpp"
#include "server/formats/parquet/codecs.hpp"
#include "server/formats/parquet/shredding.hpp"
#include "server/formats/parquet/timestamp.hpp"
#include "server/formats/parquet/writer.hpp"
#include "server/formats/parquet/writer/array.hpp"
#include "server/formats/parquet/writer/boolean.hpp"
#include "server/formats/parquet/writer/decimal.hpp"
#include "server/formats/parquet/writer/enum.hpp"
#include "server/formats/parquet/writer/list.hpp"
#include "server/formats/parquet/writer/operators.hpp"
#include "server/formats/parquet/writer/stats.hpp"
#include "server/formats/parquet/writer/struct.hpp"
#include "server/formats/parquet/writer/templated.hpp"
#include "server/formats/parquet/writer/variant.hpp"

namespace duckdb {

class ClientContext;
struct GeometryStatsData;

using namespace duckdb_parquet;  // NOLINT

using duckdb_parquet::CompressionCodec;
using duckdb_parquet::ConvertedType;
using duckdb_parquet::Encoding;
using duckdb_parquet::FieldRepetitionType;
using duckdb_parquet::FileMetaData;
using duckdb_parquet::PageType;
using ParquetRowGroup = duckdb_parquet::RowGroup;
using duckdb_parquet::Type;

//===--------------------------------------------------------------------===//
// ColumnWriterStatistics
//===--------------------------------------------------------------------===//
ColumnWriterStatistics::~ColumnWriterStatistics() = default;

bool ColumnWriterStatistics::HasStats() { return false; }

std::string ColumnWriterStatistics::GetMin() { return {}; }

std::string ColumnWriterStatistics::GetMax() { return {}; }

std::string ColumnWriterStatistics::GetMinValue() { return {}; }

std::string ColumnWriterStatistics::GetMaxValue() { return {}; }

bool ColumnWriterStatistics::CanHaveNaN() { return false; }

bool ColumnWriterStatistics::HasNaN() { return false; }

idx_t ColumnWriterStatistics::GetNaNCount() { return 0; }

bool ColumnWriterStatistics::MinIsExact() { return true; }

bool ColumnWriterStatistics::MaxIsExact() { return true; }

bool ColumnWriterStatistics::HasGeoStats() { return false; }

optional_ptr<GeometryStatsData> ColumnWriterStatistics::GetGeoStats() {
  return nullptr;
}

void ColumnWriterStatistics::WriteGeoStats(
  ParquetWriter& writer, duckdb_parquet::GeospatialStatistics& stats) {
  D_ASSERT(false);  // this should never be called
}

void GeoStatisticsState::WriteGeoStats(
  ParquetWriter& writer, duckdb_parquet::GeospatialStatistics& stats) {
  const auto& types = geo_stats.types;
  const auto& bbox = geo_stats.extent;

  if (bbox.HasXY()) {
    stats.__isset.bbox = true;
    stats.bbox.xmin = bbox.x_min;
    stats.bbox.xmax = bbox.x_max;
    stats.bbox.ymin = bbox.y_min;
    stats.bbox.ymax = bbox.y_max;

    if (bbox.HasZ()) {
      stats.bbox.__isset.zmin = true;
      stats.bbox.__isset.zmax = true;
      stats.bbox.zmin = bbox.z_min;
      stats.bbox.zmax = bbox.z_max;
    }
    if (bbox.HasM()) {
      stats.bbox.__isset.mmin = true;
      stats.bbox.__isset.mmax = true;
      stats.bbox.mmin = bbox.m_min;
      stats.bbox.mmax = bbox.m_max;
    }
  }

  stats.__set_geospatial_types(writer.KeepList(types.ToWKBList()));
}

//===--------------------------------------------------------------------===//
// ColumnWriter
//===--------------------------------------------------------------------===//
ColumnWriter::ColumnWriter(ParquetWriter& writer,
                           ParquetColumnSchema&& column_schema_p,
                           std::vector<Identifier> schema_path_p)
  : writer(writer),
    column_schema(std::move(column_schema_p)),
    schema_path(std::move(schema_path_p)) {
  can_have_nulls = column_schema.repetition_type ==
                   duckdb_parquet::FieldRepetitionType::OPTIONAL;
}
ColumnWriter::~ColumnWriter() = default;

void ColumnWriter::MarkRepetitionRequired() {
  if (column_schema.repetition_type ==
      duckdb_parquet::FieldRepetitionType::REQUIRED) {
    return;
  }
  D_ASSERT(column_schema.repetition_type ==
           duckdb_parquet::FieldRepetitionType::OPTIONAL);
  D_ASSERT(can_have_nulls);
  column_schema.repetition_type = duckdb_parquet::FieldRepetitionType::REQUIRED;
  can_have_nulls = false;
  DecrementMaxDefineRecursive();
}

void ColumnWriter::DecrementMaxDefineRecursive() {
  D_ASSERT(column_schema.max_define > 0);
  column_schema.max_define--;
  for (auto& child : child_writers) {
    child->DecrementMaxDefineRecursive();
  }
}

bool ColumnWriter::TryExportPreparedShreddingType(ShreddingType& result) const {
  bool has_shredding = false;
  auto writer_shredding_type = ShreddingType(Type());
  for (auto& child_writer : ChildWriters()) {
    ShreddingType child_shredding_type;
    if (!child_writer->TryExportPreparedShreddingType(child_shredding_type)) {
      continue;
    }
    writer_shredding_type.AddChild(Identifier(child_writer->Schema().name),
                                   std::move(child_shredding_type));
    has_shredding = true;
  }
  if (!has_shredding) {
    return false;
  }
  result = std::move(writer_shredding_type);
  return true;
}

ColumnWriterState::~ColumnWriterState() = default;

void ColumnWriter::CompressPage(MemoryStream& temp_writer,
                                size_t& compressed_size,
                                data_ptr_t& compressed_data,
                                AllocatedData& compressed_buf) {
  const auto codec = writer.GetCodec();
  BlockCodec block_codec;
  if (codec == CompressionCodec::UNCOMPRESSED) {
    compressed_size = temp_writer.GetPosition();
    compressed_data = temp_writer.GetData();
  } else if (TryGetParquetBlockCodec(codec, block_codec)) {
    auto compressor = writer.Compressors().Take();
    const auto bound = compressor->MaxCompressedSize(temp_writer.GetPosition());
    compressed_buf = BufferAllocator::Get(writer.GetContext()).Allocate(bound);
    compressed_size =
      compressor->Compress(temp_writer.GetData(), temp_writer.GetPosition(),
                           compressed_buf.get(), bound);
    compressed_data = compressed_buf.get();
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported codec for Parquet Writer"));
  }

  if (compressed_size > idx_t(std::numeric_limits<int32_t>::max())) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Parquet writer: ", temp_writer.GetPosition(),
              " compressed page size out of range for type integer"));
  }
}

void ColumnWriter::HandleRepeatLevels(ColumnWriterState& state,
                                      ColumnWriterState* parent,
                                      idx_t count) const {
  if (!parent) {
    // no repeat levels without a parent node
    return;
  }
  if (state.repetition_levels.size() >= parent->repetition_levels.size()) {
    return;
  }
  auto repetition_offset =
    NumericCast<ptrdiff_t>(state.repetition_levels.size());
  state.repetition_levels.insert(
    state.repetition_levels.end(),
    parent->repetition_levels.begin() + repetition_offset,
    parent->repetition_levels.end());
}

void ColumnWriter::HandleDefineLevels(ColumnWriterState& state,
                                      ColumnWriterState* parent,
                                      const ValidityMask& validity,
                                      const idx_t count,
                                      const uint16_t define_value,
                                      const uint16_t null_value) const {
  if (parent) {
    // parent node: inherit definition level from the parent
    const auto offset = NumericCast<ptrdiff_t>(state.definition_levels.size());
    state.definition_levels.insert(state.definition_levels.end(),
                                   parent->definition_levels.begin() + offset,
                                   parent->definition_levels.end());
    const auto levels = std::span(state.definition_levels).subspan(offset);
    const std::span<const uint8_t> is_empty = parent->is_empty;
    D_ASSERT(is_empty.empty() ||
             is_empty.size() == state.definition_levels.size());
    idx_t vector_index = 0;
    idx_t parent_null_count = 0;
    idx_t null_count = 0;
    for (idx_t i = 0; i < levels.size(); i++) {
      if (levels[i] != PARQUET_DEFINE_VALID) {
        parent_null_count++;
      } else if (validity.RowIsValid(vector_index)) {
        //! Produce a non-null define
        levels[i] = define_value;
      } else {
        //! Produce a null define
        if (!can_have_nulls) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
            ERR_MSG("Parquet writer: a REQUIRED column (a map key, or a field "
                    "FIELD_IDS marks as not nullable) is not allowed to "
                    "contain NULL values"));
        }
        null_count++;
        levels[i] = null_value;
      }
      vector_index += is_empty.empty() || !is_empty[offset + i];
    }
    state.parent_null_count += parent_null_count;
    state.null_count += null_count;
    return;
  }

  // no parent: set definition levels only from this validity mask
  const auto offset = state.definition_levels.size();
  state.definition_levels.resize(offset + count);
  auto* const levels = state.definition_levels.data() + offset;
  if (validity.CannotHaveNull()) {
    std::fill_n(levels, count, define_value);
  } else {
    idx_t null_count = 0;
    for (const auto [row, rows, valid] : ValidityWords{validity, 0, count}) {
      for (idx_t i = 0; i < rows; i++) {
        levels[row + i] = (valid >> i) & 1 ? define_value : null_value;
      }
      null_count += rows - std::popcount(valid);
    }
    state.null_count += null_count;
  }
  if (!can_have_nulls && state.null_count != 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
      ERR_MSG(
        "Parquet writer: a REQUIRED column (a map key, or a field FIELD_IDS "
        "marks as not nullable) is not allowed to contain NULL values"));
  }
}

//===--------------------------------------------------------------------===//
// Create Column Writer
//===--------------------------------------------------------------------===//

std::unique_ptr<ColumnWriter> ColumnWriter::CreateWriterRecursive(
  ClientContext& context, ParquetWriter& writer,
  std::vector<Identifier> path_in_schema, const LogicalType& type,
  const Identifier& name, bool allow_geometry,
  optional_ptr<const ChildFieldIDs> field_ids,
  optional_ptr<const ShreddingType> shredding_types, idx_t max_repeat,
  idx_t max_define, bool can_have_nulls) {
  const bool parquet_write_timestamp_as_int96 = writer.WriteTimestampAsInt96();
  path_in_schema.emplace_back(name);

  optional_ptr<const FieldID> field_id =
    field_ids ? field_ids->Find(name) : nullptr;
  optional_ptr<const ChildFieldIDs> child_field_ids =
    field_id ? &field_id->child_field_ids : nullptr;
  optional_ptr<const ShreddingType> shredding_type;
  if (field_id && !field_id->nullable) {
    can_have_nulls = false;
  }
  if (!can_have_nulls) {
    max_define--;
  }
  auto null_type = can_have_nulls ? FieldRepetitionType::OPTIONAL
                                  : FieldRepetitionType::REQUIRED;
  if (shredding_types) {
    shredding_type = shredding_types->GetChild(name);
  }

  if (type.id() == LogicalTypeId::VARIANT) {
    const bool is_shredded =
      shredding_type && shredding_type->type.id() != LogicalTypeId::SQLNULL &&
      shredding_type->type.id() != LogicalTypeId::ANY;

    //! Build the child types for the Parquet VARIANT
    child_list_t<LogicalType> child_types;
    child_types.emplace_back("metadata", LogicalType::BLOB);
    child_types.emplace_back("value", LogicalType::BLOB);
    if (is_shredded) {
      auto& typed_value_type = shredding_type->type;
      child_types.emplace_back(
        "typed_value",
        VariantColumnWriter::TransformTypedValueRecursive(typed_value_type));
    }

    //! Construct the column schema
    auto variant_column = ParquetColumnSchema::FromLogicalType(
      name, type, max_define, max_repeat, 0, null_type, allow_geometry);
    if (field_id && field_id->set) {
      variant_column.field_id = field_id->field_id;
    }
    std::vector<std::unique_ptr<ColumnWriter>> child_writers;
    child_writers.reserve(child_types.size());

    //! Then construct the child writers for the Parquet VARIANT
    for (auto& entry : child_types) {
      auto& child_name = entry.first;
      auto& child_type = entry.second;
      optional_ptr<const ShreddingType> child_shredding;
      bool is_optional;
      if (child_name == "metadata") {
        is_optional = false;
      } else if (child_name == "value") {
        if (is_shredded) {
          //! When shredding the variant, the 'value' becomes optional
          is_optional = true;
        } else {
          is_optional = false;
        }
      } else {
        D_ASSERT(child_name == "typed_value");
        //! Only set shredding for the 'typed_value', just in case there's a
        //! child by the name of 'metadata' or 'value'
        child_shredding = shredding_type;
        is_optional = true;
      }

      child_writers.push_back(CreateWriterRecursive(
        context, writer, path_in_schema, child_type, child_name, allow_geometry,
        child_field_ids, child_shredding, max_repeat, max_define + 1,
        is_optional));
    }
    return std::make_unique<VariantColumnWriter>(
      writer, std::move(variant_column), path_in_schema,
      std::move(child_writers), !shredding_type);
  }

  if (StructType::IsStruct(type.id()) || type.id() == LogicalTypeId::UNION) {
    if (StructType::IsStruct(type.id()) &&
        StructType::GetChildTypes(type).empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG(
          "Empty STRUCT columns are not supported in the Parquet format"));
    }
    auto struct_column = ParquetColumnSchema::FromLogicalType(
      name, type, max_define, max_repeat, 0, null_type, allow_geometry);
    if (field_id && field_id->set) {
      struct_column.field_id = field_id->field_id;
    }

    // construct the child schemas recursively
    // TUPLE children have empty names - NamedChildren synthesizes positional
    // ones for a valid Parquet schema
    auto child_types = TupleType::NamedChildren(type);
    std::vector<std::unique_ptr<ColumnWriter>> child_writers;
    child_writers.reserve(child_types.size());
    for (idx_t child_idx = 0; child_idx < child_types.size(); child_idx++) {
      auto& child_name = child_types[child_idx].first;
      auto& child_type = child_types[child_idx].second;
      child_writers.push_back(CreateWriterRecursive(
        context, writer, path_in_schema, child_type, child_name, allow_geometry,
        child_field_ids, shredding_type, max_repeat, max_define + 1, true));
    }
    return std::make_unique<StructColumnWriter>(
      writer, std::move(struct_column), path_in_schema,
      std::move(child_writers));
  }

  if (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY) {
    auto& child_type = ListOrArrayChildType(type);

    path_in_schema.push_back("list");
    auto child_writer = CreateWriterRecursive(
      context, writer, path_in_schema, child_type, "element", allow_geometry,
      child_field_ids, shredding_type, max_repeat + 1, max_define + 2, true);

    auto list_column = ParquetColumnSchema::FromLogicalType(
      name, type, max_define, max_repeat, 0, null_type, allow_geometry);
    if (field_id && field_id->set) {
      list_column.field_id = field_id->field_id;
    }

    if (type.id() == LogicalTypeId::LIST) {
      return std::make_unique<ListColumnWriter>(writer, std::move(list_column),
                                                path_in_schema,
                                                std::move(child_writer));
    } else {
      return std::make_unique<ArrayColumnWriter>(writer, std::move(list_column),
                                                 path_in_schema,
                                                 std::move(child_writer));
    }
  }

  if (type.id() == LogicalTypeId::MAP) {
    path_in_schema.push_back("key_value");

    // construct the child types recursively
    auto key_value = LogicalType::GetNamedChildTypes(type);
    auto key_value_type = LogicalType::STRUCT(key_value);

    auto map_column = ParquetColumnSchema::FromLogicalType(
      name, type, max_define, max_repeat, 0, null_type, allow_geometry);
    if (field_id && field_id->set) {
      map_column.field_id = field_id->field_id;
    }

    std::vector<std::unique_ptr<ColumnWriter>> child_writers;
    child_writers.reserve(2);
    for (idx_t i = 0; i < 2; i++) {
      // key needs to be marked as REQUIRED
      bool is_key = i == 0;
      auto& child_name = key_value[i].first;
      auto& child_type = key_value[i].second;
      auto child_writer = CreateWriterRecursive(
        context, writer, path_in_schema, child_type, child_name, allow_geometry,
        child_field_ids, shredding_type, max_repeat + 1, max_define + 2,
        !is_key);

      child_writers.push_back(std::move(child_writer));
    }

    auto key_value_schema = ParquetColumnSchema::FromLogicalType(
      "key_value", key_value_type, max_define + 1, max_repeat + 1, 0,
      FieldRepetitionType::REPEATED, allow_geometry);
    auto struct_writer = std::make_unique<StructColumnWriter>(
      writer, std::move(key_value_schema), path_in_schema,
      std::move(child_writers));
    return std::make_unique<ListColumnWriter>(
      writer, std::move(map_column), path_in_schema, std::move(struct_writer));
  }

  auto schema = ParquetColumnSchema::FromLogicalType(
    name, type, max_define, max_repeat, 0, null_type, allow_geometry);
  if (field_id && field_id->set) {
    schema.field_id = field_id->field_id;
  }

  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return std::make_unique<BooleanColumnWriter>(writer, std::move(schema),
                                                   path_in_schema);
    case LogicalTypeId::TINYINT:
      return std::make_unique<StandardColumnWriter<int8_t, int32_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::SMALLINT:
      return std::make_unique<StandardColumnWriter<int16_t, int32_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::DATE:
      return std::make_unique<StandardColumnWriter<int32_t, int32_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
      return std::make_unique<StandardColumnWriter<int64_t, int64_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      if (parquet_write_timestamp_as_int96) {
        return std::make_unique<
          StandardColumnWriter<int64_t, Int96, ParquetTimestampInt96Operator>>(
          writer, std::move(schema), path_in_schema);
      }
      return std::make_unique<StandardColumnWriter<int64_t, int64_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::TIMESTAMP_MS:
      if (parquet_write_timestamp_as_int96) {
        return std::make_unique<StandardColumnWriter<
          int64_t, Int96, ParquetTimestampMSInt96Operator>>(
          writer, std::move(schema), path_in_schema);
      }
      return std::make_unique<StandardColumnWriter<int64_t, int64_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::TIME_TZ:
      return std::make_unique<
        StandardColumnWriter<dtime_tz_t, int64_t, ParquetTimeTZOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::HUGEINT:
      return std::make_unique<
        StandardColumnWriter<hugeint_t, double, ParquetHugeintOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::UHUGEINT:
      return std::make_unique<
        StandardColumnWriter<uhugeint_t, double, ParquetUhugeintOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      if (parquet_write_timestamp_as_int96) {
        return std::make_unique<StandardColumnWriter<
          int64_t, Int96, ParquetTimestampNSInt96Operator>>(
          writer, std::move(schema), path_in_schema);
      }
      return std::make_unique<StandardColumnWriter<int64_t, int64_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::TIMESTAMP_SEC:
      if (parquet_write_timestamp_as_int96) {
        return std::make_unique<
          StandardColumnWriter<int64_t, Int96, ParquetTimestampSInt96Operator>>(
          writer, std::move(schema), path_in_schema);
      }
      return std::make_unique<
        StandardColumnWriter<int64_t, int64_t, ParquetTimestampSOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::UTINYINT:
      return std::make_unique<StandardColumnWriter<uint8_t, int32_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::USMALLINT:
      return std::make_unique<StandardColumnWriter<uint16_t, int32_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::UINTEGER:
      return std::make_unique<StandardColumnWriter<uint32_t, uint32_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::UBIGINT:
      return std::make_unique<StandardColumnWriter<uint64_t, uint64_t>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::FLOAT:
      return std::make_unique<
        StandardColumnWriter<float_na_equal, float, FloatingPointOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::DOUBLE:
      return std::make_unique<
        StandardColumnWriter<double_na_equal, double, FloatingPointOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::DECIMAL:
      switch (type.InternalType()) {
        case PhysicalType::INT16:
          return std::make_unique<StandardColumnWriter<int16_t, int32_t>>(
            writer, std::move(schema), path_in_schema);
        case PhysicalType::INT32:
          return std::make_unique<StandardColumnWriter<int32_t, int32_t>>(
            writer, std::move(schema), path_in_schema);
        case PhysicalType::INT64:
          return std::make_unique<StandardColumnWriter<int64_t, int64_t>>(
            writer, std::move(schema), path_in_schema);
        default:
          return std::make_unique<FixedDecimalColumnWriter>(
            writer, std::move(schema), path_in_schema);
      }
    case LogicalTypeId::BLOB:
      return std::make_unique<
        StandardColumnWriter<string_t, string_t, ParquetBlobOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::GEOMETRY:
      return std::make_unique<
        StandardColumnWriter<string_t, string_t, ParquetGeometryOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::VARCHAR:
      return std::make_unique<
        StandardColumnWriter<string_t, string_t, ParquetStringOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::UUID:
      return std::make_unique<StandardColumnWriter<
        hugeint_t, ParquetUUIDTargetType, ParquetUUIDOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::INTERVAL:
      return std::make_unique<StandardColumnWriter<
        interval_exact_t, ParquetIntervalTargetType, ParquetIntervalOperator>>(
        writer, std::move(schema), path_in_schema);
    case LogicalTypeId::ENUM:
      return std::make_unique<EnumColumnWriter>(writer, std::move(schema),
                                                path_in_schema);
    case LogicalTypeId::SQLNULL:
      // All values are NULL - use INT32 as physical type (values are never
      // read, only definition levels matter)
      return std::make_unique<StandardColumnWriter<int32_t, int32_t>>(
        writer, std::move(schema), path_in_schema);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported type \"", type.ToString(),
                              "\" in Parquet writer"));
  }
}

template<>
struct NumericLimits<float_na_equal> {
  static constexpr float Minimum() { return NumericLimits<float>::Minimum(); }
  static constexpr float Maximum() { return NumericLimits<float>::Maximum(); }
  static constexpr bool IsSigned() { return std::is_signed<float>::value; }
  static constexpr bool IsIntegral() { return std::is_integral<float>::value; }
};

template<>
struct NumericLimits<double_na_equal> {
  static constexpr double Minimum() { return NumericLimits<double>::Minimum(); }
  static constexpr double Maximum() { return NumericLimits<double>::Maximum(); }
  static constexpr bool IsSigned() { return std::is_signed<double>::value; }
  static constexpr bool IsIntegral() { return std::is_integral<double>::value; }
};

template<>
hash_t Hash(interval_exact_t val) {
  const auto months_and_days =
    static_cast<uint64_t>(static_cast<uint32_t>(val.months)) << 32 |
    static_cast<uint32_t>(val.days);
  return CombineHash(Hash<uint64_t>(months_and_days),
                     Hash<int64_t>(val.micros));
}

template<>
hash_t Hash(ParquetIntervalTargetType val) {
  return Hash(const_char_ptr_cast(val.bytes),
              ParquetIntervalTargetType::PARQUET_INTERVAL_SIZE);
}

template<>
hash_t Hash(ParquetUUIDTargetType val) {
  return Hash(const_char_ptr_cast(val.bytes),
              ParquetUUIDTargetType::PARQUET_UUID_SIZE);
}

template<>
hash_t Hash(float_na_equal val) {
  return Hash(std::bit_cast<uint32_t>(val.val));
}

template<>
hash_t Hash(double_na_equal val) {
  return Hash(std::bit_cast<uint64_t>(val.val));
}

}  // namespace duckdb
