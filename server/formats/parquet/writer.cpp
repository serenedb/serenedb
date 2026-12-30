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

#include "server/formats/parquet/writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/str_cat.h>

#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <vector>

#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/build_info.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/collection/column_data_collection_iterators.hpp"
#include "server/formats/copy/async_file_writer.hpp"
#include "server/formats/parquet/codecs.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/crypto.hpp"
#include "server/formats/parquet/decimal_utils.hpp"
#include "server/formats/parquet/geometry.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"
#include "server/formats/parquet/shredding.hpp"
#include "server/formats/parquet/statistics.hpp"
#include "server/formats/parquet/timestamp.hpp"
#include "server/formats/parquet/writer/variant.hpp"
#include "server/parser/keyword_helper.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

using duckdb_parquet::CompressionCodec;
using duckdb_parquet::ConvertedType;
using duckdb_parquet::FieldRepetitionType;
using duckdb_parquet::FileCryptoMetaData;
using ParquetRowGroup = duckdb_parquet::RowGroup;
using duckdb_parquet::Type;

class ParquetStringWriteBuffer : public AsyncWriteBuffer {
 public:
  explicit ParquetStringWriteBuffer(std::string bytes_p)
    : bytes(std::move(bytes_p)) {}

  data_ptr_t Ptr() override { return data_ptr_cast(bytes.data()); }

  idx_t Size() const override { return bytes.size(); }

 private:
  std::string bytes;
};

class ParquetEncryptedWriteBuffer : public AsyncWriteBuffer {
 public:
  ParquetEncryptedWriteBuffer(ClientContext& context_p,
                              std::unique_ptr<AsyncWriteBuffer> plain_p,
                              std::shared_ptr<ParquetEncryptionConfig> config_p,
                              std::string authenticated_data_p)
    : context(context_p),
      plain(std::move(plain_p)),
      config(std::move(config_p)),
      authenticated_data(std::move(authenticated_data_p)),
      size(plain->Size() + ParquetCrypto::FRAMING_BYTES) {}

  data_ptr_t Ptr() override {
    if (plain) {
      encrypted = BufferAllocator::Get(context).Allocate(size);
      ParquetCrypto::Encrypt({plain->Ptr(), plain->Size()},
                             config->GetFooterKey(), authenticated_data,
                             encrypted.get());
      plain.reset();
    }
    return encrypted.get();
  }

  idx_t Size() const override { return size; }

 private:
  ClientContext& context;
  std::unique_ptr<AsyncWriteBuffer> plain;
  std::shared_ptr<ParquetEncryptionConfig> config;
  std::string authenticated_data;
  idx_t size;
  AllocatedData encrypted;
};

bool ParquetWriter::TryGetParquetType(const LogicalType& duckdb_type,
                                      optional_ptr<Type::type> parquet_type_ptr,
                                      bool write_timestamp_as_int96) {
  Type::type parquet_type;
  switch (duckdb_type.id()) {
    case LogicalTypeId::BOOLEAN:
      parquet_type = Type::BOOLEAN;
      break;
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::DATE:
      parquet_type = Type::INT32;
      break;
    case LogicalTypeId::BIGINT:
      parquet_type = Type::INT64;
      break;
    case LogicalTypeId::FLOAT:
      parquet_type = Type::FLOAT;
      break;
    case LogicalTypeId::DOUBLE:
      parquet_type = Type::DOUBLE;
      break;
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::HUGEINT:
      parquet_type = Type::DOUBLE;
      break;
    case LogicalTypeId::ENUM:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY:
      parquet_type = Type::BYTE_ARRAY;
      break;
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
    case LogicalTypeId::TIME_TZ:
      parquet_type = Type::INT64;
      break;
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
      parquet_type = write_timestamp_as_int96 ? Type::INT96 : Type::INT64;
      break;
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
      parquet_type = Type::INT32;
      break;
    case LogicalTypeId::UBIGINT:
      parquet_type = Type::INT64;
      break;
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::UUID:
      parquet_type = Type::FIXED_LEN_BYTE_ARRAY;
      break;
    case LogicalTypeId::SQLNULL:
      parquet_type = Type::INT32;
      break;
    case LogicalTypeId::DECIMAL:
      switch (duckdb_type.InternalType()) {
        case PhysicalType::INT16:
        case PhysicalType::INT32:
          parquet_type = Type::INT32;
          break;
        case PhysicalType::INT64:
          parquet_type = Type::INT64;
          break;
        case PhysicalType::INT128:
          parquet_type = Type::FIXED_LEN_BYTE_ARRAY;
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Unsupported internal decimal type"));
      }
      break;
    default:
      // Anything that is not supported
      return false;
  }
  if (parquet_type_ptr) {
    *parquet_type_ptr = parquet_type;
  }
  return true;
}

Type::type ParquetWriter::DuckDBTypeToParquetType(
  const LogicalType& duckdb_type, bool write_timestamp_as_int96) {
  Type::type result;
  if (TryGetParquetType(duckdb_type, &result, write_timestamp_as_int96)) {
    return result;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("Unimplemented type for Parquet \"", duckdb_type.ToString(), "\""));
}

static bool GetTimestampIsAdjustedToUTC(
  const LogicalTypeId type_id, const TimeStampIsAdjustedToUTC setting) {
  switch (setting) {
    case TimeStampIsAdjustedToUTC::AUTO:
      return type_id == LogicalTypeId::TIMESTAMP_TZ ||
             type_id == LogicalTypeId::TIMESTAMP_TZ_NS;
    case TimeStampIsAdjustedToUTC::ALWAYS_TRUE:
      return true;
    case TimeStampIsAdjustedToUTC::ALWAYS_FALSE:
      return false;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unhandled TimeStampIsAdjustedToUTC setting"));
  }
}

void ParquetWriter::SetSchemaProperties(
  const LogicalType& duckdb_type, duckdb_parquet::SchemaElement& schema_ele,
  bool allow_geometry, ClientContext& context, bool write_timestamp_as_int96,
  TimeStampIsAdjustedToUTC timestamp_is_adjusted_to_utc) {
  if (duckdb_type.IsJSONType()) {
    schema_ele.converted_type = ConvertedType::JSON;
    schema_ele.__isset.converted_type = true;
    schema_ele.__isset.logicalType = true;
    schema_ele.logicalType.__set_JSON(duckdb_parquet::JsonType());
    return;
  }
  switch (duckdb_type.id()) {
    case LogicalTypeId::TINYINT:
      schema_ele.converted_type = ConvertedType::INT_8;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::SMALLINT:
      schema_ele.converted_type = ConvertedType::INT_16;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::INTEGER:
      schema_ele.converted_type = ConvertedType::INT_32;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::BIGINT:
      schema_ele.converted_type = ConvertedType::INT_64;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::UTINYINT:
      schema_ele.converted_type = ConvertedType::UINT_8;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::USMALLINT:
      schema_ele.converted_type = ConvertedType::UINT_16;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::UINTEGER:
      schema_ele.converted_type = ConvertedType::UINT_32;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::UBIGINT:
      schema_ele.converted_type = ConvertedType::UINT_64;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::DATE:
      schema_ele.converted_type = ConvertedType::DATE;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::TIME:
      schema_ele.converted_type = ConvertedType::TIME_MICROS;
      schema_ele.__isset.converted_type = true;
      schema_ele.__isset.logicalType = true;
      schema_ele.logicalType.__isset.TIME = true;
      schema_ele.logicalType.TIME.isAdjustedToUTC =
        (duckdb_type.id() == LogicalTypeId::TIME_TZ);
      schema_ele.logicalType.TIME.unit.__isset.MICROS = true;
      break;
    case LogicalTypeId::TIME_NS:
      schema_ele.__isset.logicalType = true;
      schema_ele.logicalType.__isset.TIME = true;
      schema_ele.logicalType.TIME.isAdjustedToUTC = false;
      schema_ele.logicalType.TIME.unit.__isset.NANOS = true;
      break;
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_SEC:
      if (write_timestamp_as_int96) {
        return;
      }
      schema_ele.converted_type = ConvertedType::TIMESTAMP_MICROS;
      schema_ele.__isset.converted_type = true;
      schema_ele.__isset.logicalType = true;
      schema_ele.logicalType.__isset.TIMESTAMP = true;
      schema_ele.logicalType.TIMESTAMP.isAdjustedToUTC =
        GetTimestampIsAdjustedToUTC(duckdb_type.id(),
                                    timestamp_is_adjusted_to_utc);
      schema_ele.logicalType.TIMESTAMP.unit.__isset.MICROS = true;
      break;
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      if (write_timestamp_as_int96) {
        return;
      }
      schema_ele.__isset.converted_type = false;
      schema_ele.__isset.logicalType = true;
      schema_ele.logicalType.__isset.TIMESTAMP = true;
      schema_ele.logicalType.TIMESTAMP.isAdjustedToUTC =
        GetTimestampIsAdjustedToUTC(duckdb_type.id(),
                                    timestamp_is_adjusted_to_utc);
      schema_ele.logicalType.TIMESTAMP.unit.__isset.NANOS = true;
      break;
    case LogicalTypeId::TIMESTAMP_MS:
      if (write_timestamp_as_int96) {
        return;
      }
      schema_ele.converted_type = ConvertedType::TIMESTAMP_MILLIS;
      schema_ele.__isset.converted_type = true;
      schema_ele.__isset.logicalType = true;
      schema_ele.logicalType.__isset.TIMESTAMP = true;
      schema_ele.logicalType.TIMESTAMP.isAdjustedToUTC =
        GetTimestampIsAdjustedToUTC(duckdb_type.id(),
                                    timestamp_is_adjusted_to_utc);
      schema_ele.logicalType.TIMESTAMP.unit.__isset.MILLIS = true;
      break;
    case LogicalTypeId::ENUM:
    case LogicalTypeId::VARCHAR:
      schema_ele.converted_type = ConvertedType::UTF8;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::INTERVAL:
      schema_ele.type_length = 12;
      schema_ele.converted_type = ConvertedType::INTERVAL;
      schema_ele.__isset.type_length = true;
      schema_ele.__isset.converted_type = true;
      break;
    case LogicalTypeId::UUID:
      schema_ele.type_length = 16;
      schema_ele.__isset.type_length = true;
      schema_ele.__isset.logicalType = true;
      schema_ele.logicalType.__isset.UUID = true;
      break;
    case LogicalTypeId::DECIMAL:
      schema_ele.converted_type = ConvertedType::DECIMAL;
      schema_ele.precision = DecimalType::GetWidth(duckdb_type);
      schema_ele.scale = DecimalType::GetScale(duckdb_type);
      schema_ele.__isset.converted_type = true;
      schema_ele.__isset.precision = true;
      schema_ele.__isset.scale = true;
      if (duckdb_type.InternalType() == PhysicalType::INT128) {
        schema_ele.type_length = 16;
        schema_ele.__isset.type_length = true;
      }
      schema_ele.__isset.logicalType = true;
      schema_ele.logicalType.__isset.DECIMAL = true;
      schema_ele.logicalType.DECIMAL.precision = schema_ele.precision;
      schema_ele.logicalType.DECIMAL.scale = schema_ele.scale;
      break;
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY: {
      if (!allow_geometry) {  // Don't set this if we write GeoParquet V1
        break;
      }
      const auto set_crs = [&](auto& geo_type) {
        if (duckdb_type.id() == LogicalTypeId::GEOGRAPHY &&
            !GeoType::NamesCRS(duckdb_type)) {
          return;
        }
        geo_type.__isset.crs = true;
        if (!GeoType::NamesCRS(duckdb_type)) {
          geo_type.crs = CoordinateReferenceSystem::kUnknownInFiles;
          return;
        }
        const auto& crs = *GeoType::GetCRS(duckdb_type);
        const auto projjson = crs.ToProjJson();
        geo_type.crs = KeepString(projjson ? projjson->GetDefinition()
                                           : crs.GetDefinition());
      };
      auto& logical_type = schema_ele.logicalType;
      schema_ele.__isset.logicalType = true;
      if (duckdb_type.id() == LogicalTypeId::GEOGRAPHY) {
        logical_type.__isset.GEOGRAPHY = true;
        logical_type.GEOGRAPHY.__isset.algorithm = true;
        logical_type.GEOGRAPHY.algorithm =
          duckdb_parquet::EdgeInterpolationAlgorithm::SPHERICAL;
        set_crs(logical_type.GEOGRAPHY);
      } else {
        logical_type.__isset.GEOMETRY = true;
        set_crs(logical_type.GEOMETRY);
      }
      break;
    }
    case LogicalTypeId::SQLNULL:
      schema_ele.__isset.logicalType = true;
      schema_ele.logicalType.__set_UNKNOWN(duckdb_parquet::NullType());
      break;
    default:
      break;
  }
}

std::unique_ptr<AsyncWriteBuffer> ParquetWriter::PrepareWriteBytes(
  std::string bytes) {
  return std::make_unique<ParquetStringWriteBuffer>(std::move(bytes));
}

uint32_t ParquetWriter::WriteModule(std::unique_ptr<AsyncWriteBuffer> buffer,
                                    const ParquetModule& written) {
  if (crypto) {
    buffer = std::make_unique<ParquetEncryptedWriteBuffer>(
      context, std::move(buffer), options.encryption_config,
      crypto->AuthenticatedData(written));
  }
  auto buffer_size = NumericCast<uint32_t>(buffer->Size());
  batch->WriteData(std::move(buffer));
  return buffer_size;
}

static void VerifyUniqueNames(std::span<const std::string> names) {
#ifdef DEBUG
  irs::containers::FlatHashSet<std::string> name_set;
  name_set.reserve(names.size());
  for (auto& column : names) {
    auto res = name_set.insert(column);
    D_ASSERT(res.second == true);
  }
  // If there would be duplicates, these sizes would differ
  D_ASSERT(name_set.size() == names.size());
#endif
}

struct ColumnStatsUnifier {
  explicit ColumnStatsUnifier(LogicalType type) : type(std::move(type)) {}

  void UnifyMinMax(std::string_view new_min, std::string_view new_max);
  void UnifyGeoStats(const GeometryStatsData& other, GeometryModel model);

  LogicalType type;
  std::string column_name;
  Value min;
  Value max;
  //! Only set by the 'metadata' of the VARIANT column
  std::string variant_type;
  idx_t null_count = 0;
  idx_t num_values = 0;
  bool all_min_max_set = true;
  bool all_nulls_set = true;
  bool min_is_exact = true;
  bool max_is_exact = true;
  bool can_have_nan = false;
  bool has_nan = false;
  idx_t column_size_bytes = 0;
  idx_t nan_count = 0;
  std::optional<GeometryStatsData> geo_stats;
};

class ParquetStatsAccumulator {
 public:
  struct NestedColumnStats {
    std::string column_name;
    idx_t null_count = 0;
    idx_t num_values = 0;
  };

  std::vector<ColumnStatsUnifier> stats_unifiers;
  irs::containers::FlatHashMap<idx_t, NestedColumnStats> nested_stats;
};

ParquetWriteTransformData::ParquetWriteTransformData(
  ClientContext& context, const std::vector<LogicalType>& types,
  std::vector<std::unique_ptr<Expression>> expressions_p)
  : buffer(context, types, ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR),
    expressions(std::move(expressions_p)),
    executor(context, expressions) {
  chunk.Initialize(buffer.GetAllocator(), types);
}

ColumnDataCollection& ParquetWriteTransformData::ApplyTransform(
  ColumnDataCollection& input) {
  buffer.Reset();
  for (auto& input_chunk : input.Chunks()) {
    chunk.Reset();
    executor.Execute(input_chunk, chunk);
    buffer.Append(chunk);
  }
  return buffer;
}

ParquetWriter::ParquetWriter(
  ClientContext& context, FileSystem& fs, ParquetWriterOptions&& options_p,
  std::span<const std::pair<std::string, std::string>> kv_metadata)
  : context(context),
    options(std::move(options_p)),
    arena(std::make_shared<ArenaAllocator>(BufferAllocator::Get(context))) {
  BlockCodec block_codec;
  if (TryGetParquetBlockCodec(options.codec, block_codec)) {
    compressors = std::make_unique<BlockCompressorPool>(
      block_codec, NumericCast<int>(options.compression_level));
  }
  // initialize the file writer
  file = std::make_unique<CopyFileWriter>(context, fs, options.file_name,
                                          FileCompressionType::UNCOMPRESSED, "",
                                          std::nullopt, true);
  if (options.encryption_config) {
    // encrypted parquet files start with the string "PARE"
    file->WriteFrame(const_data_ptr_cast("PARE"), 4);
    crypto.emplace(BufferAllocator::Get(context));
    crypto->Initialize(ParquetCrypto::NewFileIdentifier());
  } else {
    // parquet files start with the string "PAR1"
    file->WriteFrame(const_data_ptr_cast("PAR1"), 4);
  }

  file_meta_data.num_rows = 0;
  file_meta_data.version = static_cast<int32_t>(options.parquet_version);

  file_meta_data.__set_created_by(
    KeepString(absl::StrCat("SereneDB version ", irs::build::Version(),
                            " (build ", irs::build::Commit(), ")")));

  irs::containers::ReserveMore(key_values, kv_metadata.size());
  for (auto& kv_pair : kv_metadata) {
    duckdb_parquet::KeyValue kv;
    kv.__set_key(KeepString(kv_pair.first));
    kv.__set_value(KeepString(kv_pair.second));
    key_values.push_back(kv);
  }

  if (options.enable_bloom_filters) {
    for (const auto& type : options.sql_types) {
      if (!TypeVisitor::Contains(type, LogicalTypeId::INTERVAL)) {
        continue;
      }
      duckdb_parquet::KeyValue kv;
      kv.__set_key(ParquetStatisticsUtils::INTERVAL_BLOOM_FILTER_KEY);
      kv.__set_value(ParquetStatisticsUtils::INTERVAL_BLOOM_FILTER_VALUE);
      // Readers require this capability before probing the additional
      // normalized hashes.
      key_values.push_back(kv);
      break;
    }
  }

  InitializeColumnWriters();
}

void ParquetWriter::InitializeColumnWriters() {
  auto& unique_names = options.column_names;
  VerifyUniqueNames(unique_names);

  auto& types = options.sql_types;

  // V1 GeoParquet stores geometries as blobs, no logical type
  auto allow_geometry = options.geoparquet_version != GeoParquetVersion::V1;

  if (options.geoparquet_version != GeoParquetVersion::NONE &&
      absl::c_any_of(types,
                     [](const auto& type) { return GeoType::IsGeo(type); }) &&
      GeoParquetFileMetadata::IsConversionEnabled(context)) {
    geoparquet_data =
      std::make_unique<GeoParquetMetadataWriter>(options.geoparquet_version);
    for (idx_t i = 0; i < types.size(); i++) {
      if (GeoType::IsGeo(types[i])) {
        geoparquet_data->AddColumn(unique_names[i], types[i]);
      }
    }
  }

  // construct the column writers
  column_writers.clear();
  D_ASSERT(options.sql_types.size() == unique_names.size());
  irs::containers::ReserveMore(column_writers, options.sql_types.size());
  for (idx_t i = 0; i < options.sql_types.size(); i++) {
    std::vector<Identifier> path_in_schema;
    const bool can_have_nulls =
      options.not_null_columns.empty() || !options.not_null_columns[i];
    column_writers.push_back(ColumnWriter::CreateWriterRecursive(
      context, *this, path_in_schema, types[i], Identifier(unique_names[i]),
      allow_geometry, &options.field_ids, &options.shredding_types, 0, 1,
      can_have_nulls));
  }
}

ParquetWriter::~ParquetWriter() = default;

void ParquetWriter::AnalyzeSchema(
  ColumnDataCollection& buffer,
  std::span<std::unique_ptr<ColumnWriter>> column_writers) {
  D_ASSERT(buffer.ColumnCount() == column_writers.size());
  std::vector<std::unique_ptr<ParquetAnalyzeSchemaState>> states;
  bool needs_analyze = false;
  absl::MutexLock glock(lock);

  std::vector<column_t> column_ids;
  for (idx_t i = 0; i < column_writers.size(); i++) {
    auto& writer = column_writers[i];
    auto state = writer->AnalyzeSchemaInit();
    if (state) {
      needs_analyze = true;
      states.push_back(std::move(state));
      column_ids.push_back(i);
    } else {
      states.push_back(nullptr);
    }
  }

  if (!needs_analyze) {
    return;
  }

  for (auto& chunk : buffer.Chunks(column_ids)) {
    idx_t index = 0;
    for (idx_t i = 0; i < column_writers.size(); i++) {
      auto& state = states[i];
      if (!state) {
        continue;
      }
      auto& writer = column_writers[i];
      writer->AnalyzeSchema(*state, chunk.data[index++], chunk.size());
    }
  }

  for (idx_t i = 0; i < column_writers.size(); i++) {
    auto& writer = column_writers[i];
    auto& state = states[i];
    if (!state) {
      continue;
    }
    writer->AnalyzeSchemaFinalize(*state);
  }
}

PreparedParquetLayout ParquetWriter::ExportPreparedLayout() const {
  PreparedParquetLayout result;
  result.schema = schema;
  for (auto& column_writer : column_writers) {
    ShreddingType column_shredding_type;
    if (!column_writer->TryExportPreparedShreddingType(column_shredding_type)) {
      continue;
    }
    result.shredding_types.AddChild(Identifier(column_writer->Schema().name),
                                    std::move(column_shredding_type));
  }
  return result;
}

#ifdef DEBUG
static idx_t CountLeafColumnWritersRecursiveVerification(
  const ColumnWriter& writer) {
  if (writer.ChildWriters().empty()) {
    return 1;
  }
  idx_t result = 0;
  for (auto& child_writer : writer.ChildWriters()) {
    result += CountLeafColumnWritersRecursiveVerification(*child_writer);
  }
  return result;
}

idx_t ParquetWriter::LeafColumnWriterCounts() const {
  idx_t result = 0;
  for (auto& column_writer : column_writers) {
    result += CountLeafColumnWritersRecursiveVerification(*column_writer);
  }
  return result;
}
#endif

void ParquetWriter::VerifyPreparedRowGroup(
  const PreparedRowGroup& prepared) const {
#ifdef DEBUG
  D_ASSERT(prepared.row_group.columns.size() == LeafColumnWriterCounts());
  D_ASSERT(prepared.states.size() == column_writers.size());
#endif
}

std::unique_ptr<ParquetWriteTransformData>
ParquetWriter::InitializePreprocessing() {
  std::vector<LogicalType> transformed_types;
  for (idx_t col_idx = 0; col_idx < column_writers.size(); col_idx++) {
    auto& column_writer = *column_writers[col_idx];
    auto& original_type = options.sql_types[col_idx];
    if (!column_writer.HasTransform()) {
      transformed_types.push_back(original_type);
      continue;
    }
    transformed_types.push_back(column_writer.TransformedType());
  }

  std::vector<std::unique_ptr<Expression>> transform_expressions;
  for (idx_t col_idx = 0; col_idx < column_writers.size(); col_idx++) {
    auto& column_writer = *column_writers[col_idx];
    auto expr = std::make_unique<BoundReferenceExpression>(
      options.sql_types[col_idx], col_idx);
    if (!column_writer.HasTransform()) {
      transform_expressions.push_back(std::move(expr));
      continue;
    }
    transform_expressions.push_back(
      column_writer.TransformExpression(std::move(expr)));
  }
  return std::make_unique<ParquetWriteTransformData>(
    context, transformed_types, std::move(transform_expressions));
}

void ParquetWriter::PrepareRowGroup(ColumnDataCollection& raw_buffer,
                                    PreparedRowGroup& result) {
  AnalyzeSchema(raw_buffer, column_writers);

  bool requires_transform = false;
  for (auto& col_writer_p : column_writers) {
    auto& col_writer = *col_writer_p;

    if (col_writer.HasTransform()) {
      requires_transform = true;
      break;
    }
  }

  std::unique_ptr<ParquetWriteTransformData> transform_data;
  std::reference_wrapper<ColumnDataCollection> buffer_ref(raw_buffer);
  if (requires_transform) {
    transform_data = InitializePreprocessing();
    buffer_ref = transform_data->ApplyTransform(raw_buffer);
  }
  auto& buffer = buffer_ref.get();

  // We want these to be buffer-managed
  D_ASSERT(buffer.GetAllocatorType() ==
           ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);

  // set up a new row group for this chunk collection
  auto& row_group = result.row_group;
  row_group.num_rows = NumericCast<int64_t>(buffer.Count());
  row_group.__isset.file_offset = true;

  InitializeSchemaElements();
  {
    absl::MutexLock glock(lock);
    result.layout = ExportPreparedLayout();
  }
  result.arena = arena;

  auto& states = result.states;
  D_ASSERT(buffer.ColumnCount() == column_writers.size());
  irs::containers::ReserveMore(states, buffer.ColumnCount());
  for (idx_t col_idx = 0; col_idx < buffer.ColumnCount(); col_idx++) {
    states.push_back(column_writers[col_idx]->InitializeWriteState(row_group));
  }
  const auto write_column = [&](idx_t col_idx) {
    auto& col_writer = *column_writers[col_idx];
    auto& write_state = *states[col_idx];
    const std::vector<column_t> column_ids{col_idx};
    if (col_writer.HasAnalyze()) {
      for (auto& chunk : buffer.Chunks(column_ids)) {
        col_writer.Analyze(write_state, nullptr, chunk.data[0], chunk.size());
      }
      col_writer.FinalizeAnalyze(write_state);
    }
    write_state.definition_levels.reserve(buffer.Count());
    for (auto& chunk : buffer.Chunks(column_ids)) {
      col_writer.Prepare(write_state, nullptr, chunk.data[0], chunk.size(),
                         true);
    }
    col_writer.BeginWrite(write_state);
    for (auto& chunk : buffer.Chunks(column_ids)) {
      col_writer.Write(write_state, chunk.data[0], chunk.size());
    }
    col_writer.PrepareWrite(write_state);
  };
  std::vector<idx_t> order(buffer.ColumnCount());
  absl::c_iota(order, idx_t(0));
  const auto codec = GetCodec();
  if (codec == CompressionCodec::GZIP || codec == CompressionCodec::ZSTD ||
      codec == CompressionCodec::BROTLI) {
    const auto width = [&](idx_t col_idx) {
      const auto physical = buffer.Types()[col_idx].InternalType();
      return TypeIsConstantSize(physical) ? GetTypeIdSize(physical)
                                          : std::numeric_limits<idx_t>::max();
    };
    absl::c_stable_sort(order,
                        [&](idx_t a, idx_t b) { return width(a) > width(b); });
  }
  std::atomic<idx_t> next{0};
  const auto write_columns = [&] {
    for (auto i = next.fetch_add(1, std::memory_order_relaxed);
         i < order.size(); i = next.fetch_add(1, std::memory_order_relaxed)) {
      write_column(order[i]);
    }
  };
  const auto workers =
    std::min<idx_t>(TaskScheduler::QueryThreads(context), order.size());
  TaskExecutor executor(context);
  for (idx_t worker = 1; worker < workers; worker++) {
    executor.ScheduleTask(write_columns, "ParquetColumnTask");
  }
  TaskExecutor::JoinGuard join(executor);
  write_columns();
  executor.WorkOnTasks();
}

// Validation code adapted from Impala
static void ValidateOffsetInFile(const std::string& filename, idx_t col_idx,
                                 idx_t file_length, idx_t offset,
                                 const std::string& offset_name) {
  if (offset >= file_length) {
    // LCOV_EXCL_START
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("File '", filename, "': metadata is corrupt. Column ", col_idx,
              " has invalid ", offset_name, " (offset=", offset,
              " file_size=", file_length, ")."));
    // LCOV_EXCL_STOP
  }
}

static void ValidateColumnOffsets(const std::string& filename,
                                  idx_t file_length,
                                  const ParquetRowGroup& row_group) {
  for (idx_t i = 0; i < row_group.columns.size(); ++i) {
    const auto& col_chunk = row_group.columns[i];
    ValidateOffsetInFile(filename, i, file_length,
                         col_chunk.meta_data.data_page_offset,
                         "data page offset");
    auto col_start = NumericCast<idx_t>(col_chunk.meta_data.data_page_offset);
    // The file format requires that if a dictionary page exists, it be before
    // data pages.
    if (col_chunk.meta_data.__isset.dictionary_page_offset) {
      ValidateOffsetInFile(filename, i, file_length,
                           col_chunk.meta_data.dictionary_page_offset,
                           "dictionary page offset");
      if (NumericCast<idx_t>(col_chunk.meta_data.dictionary_page_offset) >=
          col_start) {
        // LCOV_EXCL_START
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Parquet file '", filename,
                  "': metadata is corrupt. Dictionary page (offset=",
                  col_chunk.meta_data.dictionary_page_offset,
                  ") must come before any data pages (offset=", col_start,
                  ")."));
        // LCOV_EXCL_STOP
      }
      col_start = col_chunk.meta_data.dictionary_page_offset;
    }
    auto col_len =
      NumericCast<idx_t>(col_chunk.meta_data.total_compressed_size);
    auto col_end = col_start + col_len;
    if (col_end <= 0 || col_end > file_length) {
      // LCOV_EXCL_START
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Parquet file '", filename, "': metadata is corrupt. Column ",
                i, " has invalid column offsets (offset=", col_start,
                ", size=", col_len, ", file_size=", file_length, ")."));
      // LCOV_EXCL_STOP
    }
  }
}

void ParquetWriter::FlushRowGroup(PreparedRowGroup& prepared) {
  batch = std::make_unique<CopyFileWriter::Batch>(*file);
  try {
    absl::MutexLock glock(lock);
    auto& row_group = prepared.row_group;
    auto& states = prepared.states;
    if (states.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Attempting to flush a row group with no rows"));
    }
    if (prepared.arena != arena) {
      flushed_arenas.push_back(prepared.arena);
    }
    InitializeSchemaFromPreparedRowGroup(prepared);
    VerifyPreparedRowGroup(prepared);
    row_group.file_offset = NumericCast<int64_t>(batch->GetTotalWritten());
    for (idx_t col_idx = 0; col_idx < states.size(); col_idx++) {
      const auto& col_writer = column_writers[col_idx];
      auto write_state = std::move(states[col_idx]);
      col_writer->FinalizeWrite(*write_state);
    }
    // let's make sure all offsets are ay-okay
    ValidateColumnOffsets(options.file_name, batch->GetTotalWritten(),
                          row_group);

    row_group.total_compressed_size =
      NumericCast<int64_t>(batch->GetTotalWritten()) - row_group.file_offset;
    row_group.__isset.total_compressed_size = true;

    if (crypto) {
      row_group.ordinal = NumericCast<int16_t>(row_groups.size());
      row_group.__isset.ordinal = true;
    }

    // append the row group to the file metadata
    row_groups.push_back(row_group);
    file_meta_data.num_rows += row_group.num_rows;
    file->AddRows(NumericCast<idx_t>(row_group.num_rows));
    batch->Finish();
  } catch (...) {
    batch.reset();
    throw;
  }
  batch.reset();
}

void ParquetWriter::Flush(ColumnDataCollection& buffer) {
  if (buffer.Count() == 0) {
    return;
  }

  PreparedRowGroup prepared_row_group;
  PrepareRowGroup(buffer, prepared_row_group);
  buffer.Reset();

  FlushRowGroup(prepared_row_group);
}

template<typename T>
static T LoadStats(std::string_view stats) {
  if (stats.size() != sizeof(T)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Incorrect size for stats in UnifyMinMax"));
  }
  return Load<T>(const_data_ptr_cast(stats.data()));
}

static Value ValueOfStats(const LogicalType& type, std::string_view stats) {
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return Value::TINYINT(LoadStats<int8_t>(stats));
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
      return Value::INTEGER(LoadStats<int32_t>(stats));
    case LogicalTypeId::UINTEGER:
      return Value::UINTEGER(LoadStats<uint32_t>(stats));
    case LogicalTypeId::BIGINT:
      return Value::BIGINT(LoadStats<int64_t>(stats));
    case LogicalTypeId::UBIGINT:
      return Value::UBIGINT(LoadStats<uint64_t>(stats));
    case LogicalTypeId::FLOAT:
      return Value::FLOAT(LoadStats<float>(stats));
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::DOUBLE:
      return Value::DOUBLE(LoadStats<double>(stats));
    case LogicalTypeId::DATE:
      return Value::DATE(LoadStats<date_t>(stats));
    case LogicalTypeId::TIME:
      return Value::TIME(LoadStats<dtime_t>(stats));
    case LogicalTypeId::TIME_NS:
      return Value::TIME_NS(LoadStats<dtime_ns_t>(stats));
    case LogicalTypeId::TIME_TZ:
      return Value::TIMETZ(ParquetIntToTimeTZ(LoadStats<int64_t>(stats)));
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP:
      return Value::TIMESTAMP(LoadStats<timestamp_t>(stats));
    case LogicalTypeId::TIMESTAMP_MS:
      return Value::TIMESTAMPMS(LoadStats<timestamp_ms_t>(stats));
    case LogicalTypeId::TIMESTAMP_NS:
      return Value::TIMESTAMPNS(LoadStats<timestamp_ns_t>(stats));
    case LogicalTypeId::TIMESTAMP_TZ:
      return Value::TIMESTAMPTZ(LoadStats<timestamp_tz_t>(stats));
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return Value::TIMESTAMPTZNS(LoadStats<timestamp_tz_ns_t>(stats));
    case LogicalTypeId::DECIMAL: {
      const auto width = DecimalType::GetWidth(type);
      const auto scale = DecimalType::GetScale(type);
      switch (type.InternalType()) {
        case PhysicalType::INT64:
          return Value::DECIMAL(LoadStats<int64_t>(stats), width, scale);
        case PhysicalType::INT128:
          return Value::DECIMAL(
            ParquetDecimalUtils::ReadDecimalValue<hugeint_t>(
              const_data_ptr_cast(stats.data()), stats.size(),
              ParquetColumnSchema()),
            width, scale);
        default:
          return Value::DECIMAL(LoadStats<int32_t>(stats), width, scale);
      }
    }
    case LogicalTypeId::BLOB:
      return Value::BLOB_RAW(stats);
    case LogicalTypeId::VARCHAR:
      return Value(stats);
    case LogicalTypeId::UUID:
      return Value::UUID(UUID::FromBlob(const_data_ptr_cast(stats.data())));
    default:
      return Value();
  }
}

static std::string TextOfStats(const Value& value) {
  return value.type().id() == LogicalTypeId::BLOB
           ? absl::BytesToHexString<true>(StringValue::Get(value))
           : value.ToString();
}

void ColumnStatsUnifier::UnifyMinMax(std::string_view new_min,
                                     std::string_view new_max) {
  auto lowest = ValueOfStats(type, new_min);
  if (min.IsNull() || ValueOperations::LessThan(lowest, min)) {
    min = std::move(lowest);
  }
  auto highest = ValueOfStats(type, new_max);
  if (max.IsNull() || ValueOperations::GreaterThan(highest, max)) {
    max = std::move(highest);
  }
}

void ColumnStatsUnifier::UnifyGeoStats(const GeometryStatsData& other,
                                       GeometryModel model) {
  if (geo_stats) {
    geo_stats->Merge(other, model);
  } else {
    geo_stats = other;
  }
}

static bool IsVariantMetadataField(const ColumnWriter& writer) {
  if (!writer.parent) {
    //! Not a nested column
    return false;
  }
  auto& parent = *writer.parent;
  if (parent.Type().id() != LogicalTypeId::VARIANT) {
    //! (direct) parent is not a VARIANT
    return false;
  }
  auto& name = writer.Schema().name;
  return name == "metadata";
}

static void GetStatsUnifier(const ColumnWriter& column_writer,
                            ParquetStatsAccumulator& accumulator,
                            std::string base_name = {}) {
  auto& schema = column_writer.Schema();
  if (schema.repetition_type != duckdb_parquet::FieldRepetitionType::REPEATED) {
    absl::StrAppend(&base_name, base_name.empty() ? "" : ".",
                    SQLQuotedIdentifier::ToString(schema.name));
  }

  auto& children = column_writer.ChildWriters();
  if (children.empty()) {
    auto& unifier = accumulator.stats_unifiers.emplace_back(schema.type);
    unifier.column_name = std::move(base_name);

    if (IsVariantMetadataField(column_writer)) {
      //! Stamp the 'metadata' field of the VARIANT with the internal layout of
      //! the VARIANT
      auto& variant_writer =
        downCast<VariantColumnWriter>(*column_writer.parent);
      unifier.variant_type = variant_writer.TransformedType().ToString();
    }
    return;
  }
  if (schema.repetition_type != duckdb_parquet::FieldRepetitionType::REPEATED) {
    accumulator.nested_stats[column_writer.SchemaIndex()].column_name =
      base_name;
  }
  for (auto& child_writer : children) {
    GetStatsUnifier(*child_writer, accumulator, base_name);
  }
}

void ParquetWriter::FlushNestedColumnStats(idx_t schema_idx, idx_t null_count,
                                           idx_t num_values) {
  if (!stats_accumulator) {
    return;
  }
  auto entry = stats_accumulator->nested_stats.find(schema_idx);
  if (entry != stats_accumulator->nested_stats.end()) {
    entry->second.null_count += null_count;
    entry->second.num_values += num_values;
  }
}

void ParquetWriter::FlushColumnStats(
  idx_t col_idx, duckdb_parquet::ColumnChunk& column,
  optional_ptr<ColumnWriterStatistics> writer_stats) {
  if (!stats_accumulator) {
    return;
  }

  // push the stats of this column into the unifier
  auto& stats_unifier = stats_accumulator->stats_unifiers[col_idx];
  bool has_nan = false;
  if (writer_stats) {
    stats_unifier.can_have_nan = writer_stats->CanHaveNaN();
    has_nan = writer_stats->HasNaN();
    // this is called once per row group: accumulate, so NaNs in earlier row
    // groups are not lost
    stats_unifier.has_nan = stats_unifier.has_nan || has_nan;
    stats_unifier.nan_count += writer_stats->GetNaNCount();
  }
  if (column.meta_data.__isset.statistics) {
    if (has_nan && writer_stats->HasStats()) {
      // if we have NaN values we have not written the min/max to the Parquet
      // file BUT we can return them as part of RETURN STATS by fetching them
      // from the stats directly
      stats_unifier.UnifyMinMax(writer_stats->GetMin(), writer_stats->GetMax());
      stats_unifier.min_is_exact =
        stats_unifier.min_is_exact && writer_stats->MinIsExact();
      stats_unifier.max_is_exact =
        stats_unifier.max_is_exact && writer_stats->MaxIsExact();
    } else if (column.meta_data.statistics.__isset.min_value &&
               column.meta_data.statistics.__isset.max_value) {
      stats_unifier.UnifyMinMax(column.meta_data.statistics.min_value,
                                column.meta_data.statistics.max_value);
      stats_unifier.min_is_exact =
        stats_unifier.min_is_exact &&
        column.meta_data.statistics.__isset.is_min_value_exact &&
        column.meta_data.statistics.is_min_value_exact;
      stats_unifier.max_is_exact =
        stats_unifier.max_is_exact &&
        column.meta_data.statistics.__isset.is_max_value_exact &&
        column.meta_data.statistics.is_max_value_exact;
    } else {
      stats_unifier.all_min_max_set = false;
    }
    if (column.meta_data.statistics.__isset.null_count) {
      stats_unifier.null_count += column.meta_data.statistics.null_count;
    } else {
      stats_unifier.all_nulls_set = false;
    }
    if (writer_stats && writer_stats->HasGeoStats()) {
      stats_unifier.UnifyGeoStats(*writer_stats->GetGeoStats(),
                                  ModelOf(stats_unifier.type));
    }
    stats_unifier.column_size_bytes += column.meta_data.total_compressed_size;
    stats_unifier.num_values += column.meta_data.num_values;
  }
}

void ParquetWriter::GatherWrittenStatistics(
  CopyFunctionFileStatistics& written_stats) {
  for (auto& entry : stats_accumulator->nested_stats) {
    auto& stats = entry.second;
    auto& column_stats = written_stats.column_statistics[stats.column_name];
    column_stats["null_count"] = Value::UBIGINT(stats.null_count);
    column_stats["num_values"] = Value::UBIGINT(stats.num_values);
  }

  // finalize the min/max values and write to column stats
  for (const auto& stats_unifier : stats_accumulator->stats_unifiers) {
    auto& column_stats =
      written_stats.column_statistics[stats_unifier.column_name];
    column_stats["column_size_bytes"] =
      Value::UBIGINT(stats_unifier.column_size_bytes);
    column_stats["num_values"] = Value::UBIGINT(stats_unifier.num_values);
    if (stats_unifier.all_min_max_set && !stats_unifier.min.IsNull()) {
      column_stats["min"] = TextOfStats(stats_unifier.min);
      column_stats["min_is_exact"] = Value::BOOLEAN(stats_unifier.min_is_exact);
      column_stats["max"] = TextOfStats(stats_unifier.max);
      column_stats["max_is_exact"] = Value::BOOLEAN(stats_unifier.max_is_exact);
    }
    if (!stats_unifier.variant_type.empty()) {
      column_stats["variant_type"] = Value(stats_unifier.variant_type);
    }
    if (stats_unifier.all_nulls_set) {
      column_stats["null_count"] = Value::UBIGINT(stats_unifier.null_count);
    }
    if (stats_unifier.can_have_nan) {
      column_stats["has_nan"] = Value::BOOLEAN(stats_unifier.has_nan);
      column_stats["nan_count"] = Value::UBIGINT(stats_unifier.nan_count);
    }
    if (stats_unifier.geo_stats) {
      const auto& bbox = stats_unifier.geo_stats->extent;
      const auto& types = stats_unifier.geo_stats->types;

      if (bbox.HasXY()) {
        column_stats["bbox_xmin"] = Value::DOUBLE(bbox.x_min);
        column_stats["bbox_xmax"] = Value::DOUBLE(bbox.x_max);
        column_stats["bbox_ymin"] = Value::DOUBLE(bbox.y_min);
        column_stats["bbox_ymax"] = Value::DOUBLE(bbox.y_max);

        if (bbox.HasZ()) {
          column_stats["bbox_zmin"] = Value::DOUBLE(bbox.z_min);
          column_stats["bbox_zmax"] = Value::DOUBLE(bbox.z_max);
        }

        if (bbox.HasM()) {
          column_stats["bbox_mmin"] = Value::DOUBLE(bbox.m_min);
          column_stats["bbox_mmax"] = Value::DOUBLE(bbox.m_max);
        }
      }

      if (!types.IsEmpty()) {
        const auto type_names = types.ToString(true);
        std::vector<Value> type_strings;
        type_strings.reserve(type_names.size());
        for (const auto& type : type_names) {
          type_strings.emplace_back(absl::AsciiStrToLower(type));
        }
        column_stats["geo_types"] = Value::LIST(type_strings);
      }
    }
  }
}

void ParquetWriter::InitializeSchemaElements() {
  //! Populate the schema elements of the parquet file we're writing
  absl::MutexLock glock(lock);
  if (!schema.empty()) {
    return;
  }
  auto unique_columns = InitializeColumnWriterSchemaIndices();
  InitializeStatsUnifiers();
  InitializeColumnOrders(unique_columns);
}

idx_t ParquetWriter::InitializeColumnWriterSchemaIndices() {
  // populate root schema object
  schema.resize(1);
  schema[0] = duckdb_parquet::SchemaElement();
  schema[0].name = "duckdb_schema";
  schema[0].num_children = NumericCast<int32_t>(options.sql_types.size());
  schema[0].__isset.num_children = true;
  schema[0].repetition_type = duckdb_parquet::FieldRepetitionType::REQUIRED;
  schema[0].__isset.repetition_type = true;

  idx_t unique_columns = 0;
  for (auto& column_writer : column_writers) {
    unique_columns += column_writer->FinalizeSchema(schema);
  }
  return unique_columns;
}

void ParquetWriter::InitializeColumnOrders(idx_t unique_columns) {
  if (file_meta_data.__isset.column_orders) {
    return;
  }
  duckdb_parquet::ColumnOrder column_order;
  column_order.__set_TYPE_ORDER(duckdb_parquet::TypeDefinedOrder());
  file_meta_data.__set_column_orders(KeepList(
    std::vector<duckdb_parquet::ColumnOrder>(unique_columns, column_order)));
}

void ParquetWriter::InitializeStatsUnifiers() {
  if (!stats_accumulator || !stats_accumulator->stats_unifiers.empty()) {
    return;
  }
  for (auto& column_writer : column_writers) {
    GetStatsUnifier(*column_writer, *stats_accumulator);
  }
}

static bool HasPreparedShreddingTypes(const ShreddingType& shredding_types) {
  return shredding_types.set || !shredding_types.children.types->empty();
}

void ParquetWriter::InitializeSchemaFromPreparedRowGroup(
  const PreparedRowGroup& prepared) {
  auto& layout = prepared.layout;
  if (schema.empty()) {
    if (layout.schema.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Prepared Parquet row group is missing schema"));
    }
    if (HasPreparedShreddingTypes(layout.shredding_types)) {
      for (const auto& [name, type] : *layout.shredding_types.children.types) {
        options.shredding_types.AddChild(name, type.Copy());
      }
      InitializeColumnWriters();
    }
    auto unique_columns = InitializeColumnWriterSchemaIndices();
    D_ASSERT(unique_columns == prepared.row_group.columns.size());
    D_ASSERT(schema.size() == layout.schema.size());
    schema = layout.schema;
    InitializeColumnOrders(unique_columns);
  }
  InitializeStatsUnifiers();
}

void ParquetWriter::Finalize() {
  InitializeSchemaElements();
  batch = std::make_unique<CopyFileWriter::Batch>(*file);
  try {
    WriteFooter();
    batch->Finish();
  } catch (...) {
    batch.reset();
    throw;
  }
  batch.reset();
  file->Close();
  file.reset();
}

void ParquetWriter::WriteFooter() {
  // dump the bloom filters right before footer

  for (auto& bloom_filter_entry : bloom_filters) {
    // write nonsense bloom filter header
    duckdb_parquet::BloomFilterHeader filter_header;
    auto bloom_filter_bytes = bloom_filter_entry.bloom_filter->Get();
    filter_header.numBytes = NumericCast<int32_t>(bloom_filter_bytes->len);
    filter_header.algorithm.__set_BLOCK(duckdb_parquet::SplitBlockAlgorithm());
    filter_header.compression.__set_UNCOMPRESSED(
      duckdb_parquet::Uncompressed());
    filter_header.hash.__set_XXHASH(duckdb_parquet::XxHash());

    // set metadata flags
    auto& column_chunk = row_groups[bloom_filter_entry.row_group_idx]
                           .columns[bloom_filter_entry.column_idx];

    column_chunk.meta_data.__isset.bloom_filter_offset = true;
    column_chunk.meta_data.bloom_filter_offset =
      NumericCast<int64_t>(batch->GetTotalWritten());

    ParquetModule written{
      .type = ParquetCrypto::BLOOM_FILTER_HEADER,
      .row_group = bloom_filter_entry.row_group_idx,
      .column = bloom_filter_entry.column_idx,
    };
    auto bloom_filter_header_size =
      WriteModule(PrepareWrite(filter_header), written);
    // write actual data
    written.type = ParquetCrypto::BLOOM_FILTER_BITSET;
    const auto bitset_size =
      WriteModule(PrepareWriteBytes({char_ptr_cast(bloom_filter_bytes->ptr),
                                     bloom_filter_bytes->len}),
                  written);

    column_chunk.meta_data.__isset.bloom_filter_length = true;
    column_chunk.meta_data.bloom_filter_length =
      NumericCast<int32_t>(bloom_filter_header_size + bitset_size);
  }

  const auto metadata_start_offset = batch->GetTotalWritten();
  if (crypto) {
    // Crypto metadata is written unencrypted
    FileCryptoMetaData crypto_metadata;
    duckdb_parquet::AesGcmV1 aes_gcm_v1;
    aes_gcm_v1.__set_aad_file_unique(crypto->unique_file_identifier);
    duckdb_parquet::EncryptionAlgorithm alg;
    alg.__set_AES_GCM_V1(aes_gcm_v1);
    crypto_metadata.__set_encryption_algorithm(alg);
    const auto bytes = ThriftSerialize(crypto_metadata);
    batch->WriteData(const_data_ptr_cast(bytes.data()), bytes.size());
  }

  if (const auto geo =
        geoparquet_data ? geoparquet_data->Write() : std::string{};
      !geo.empty()) {
    duckdb_parquet::KeyValue entry;
    entry.__set_key("geo");
    entry.__set_value(KeepString(geo));
    key_values.push_back(entry);
  }
  file_meta_data.schema = KeepList(schema);
  file_meta_data.row_groups = KeepList(row_groups);
  if (!key_values.empty()) {
    file_meta_data.__set_key_value_metadata(KeepList(key_values));
  }

  WriteModule(PrepareWrite(file_meta_data), {.type = ParquetCrypto::FOOTER});

  auto footer_size =
    NumericCast<uint32_t>(batch->GetTotalWritten() - metadata_start_offset);
  batch->Write<uint32_t>(footer_size);

  if (crypto) {
    // encrypted parquet files also end with the string "PARE"
    batch->WriteData(const_data_ptr_cast("PARE"), 4);
  } else {
    // parquet files also end with the string "PAR1"
    batch->WriteData(const_data_ptr_cast("PAR1"), 4);
  }
  if (auto written_stats = file->WrittenStatistics()) {
    // gather written statistics from the metadata
    GatherWrittenStatistics(*written_stats);
    written_stats->footer_size_bytes = Value::UBIGINT(footer_size);
    written_stats->extra_info["row_group_count"] =
      Value::UBIGINT(NumberOfRowGroups());
  }
}

void ParquetWriter::BufferBloomFilter(
  idx_t col_idx, std::unique_ptr<ParquetBloomFilter> bloom_filter) {
  ParquetBloomFilterEntry new_entry;
  new_entry.bloom_filter = std::move(bloom_filter);
  new_entry.column_idx = col_idx;
  new_entry.row_group_idx = row_groups.size();
  bloom_filters.push_back(std::move(new_entry));
}

void ParquetWriter::SetWrittenStatistics(
  CopyFunctionFileStatistics& written_stats) {
  file->SetWrittenStatistics(written_stats);
  stats_accumulator = std::make_unique<ParquetStatsAccumulator>();
  //! NOTE: the actual accumulators for the writers are created after
  //! FinalizeSchema() is called
}

CopyFileWriter& ParquetWriteGlobalState::File() { return writer->File(); }

void ParquetWriteGlobalState::SetWrittenStatistics(
  CopyFunctionFileStatistics& statistics) {
  writer->SetWrittenStatistics(statistics);
}

}  // namespace duckdb
