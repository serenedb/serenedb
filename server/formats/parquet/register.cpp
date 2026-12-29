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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_join.h>
#include <stdint.h>

#include <cstdlib>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/io/files/zstd_file_system.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/name/lookup.hpp"
#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "parquet_types.h"
#include "server/catalog/types/mapping.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"
#include "server/execution/context.hpp"
#include "server/formats/copy/option_mode.hpp"
#include "server/formats/copy/options.hpp"
#include "server/formats/field_ids.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/multi_file/table_function.hpp"
#include "server/formats/parquet/codecs.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/crypto.hpp"
#include "server/formats/parquet/geometry.hpp"
#include "server/formats/parquet/metadata.hpp"
#include "server/formats/parquet/multi_file_info.hpp"
#include "server/formats/parquet/reader/variant.hpp"
#include "server/formats/parquet/shredding.hpp"
#include "server/formats/parquet/variant_iterator.hpp"
#include "server/formats/parquet/writer.hpp"
#include "server/formats/parquet/writer/primitive.hpp"
#include "server/formats/parquet/writer/variant.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/function/copy_function.hpp"
#include "server/function/function.hpp"
#include "server/function/pragma_function.hpp"
#include "server/function/set.hpp"
#include "server/parser/info/copy.hpp"
#include "server/parser/statement/copy.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class ClientContext;
class DataChunk;
class PhysicalOperator;

struct ParquetWriteBindData : public TableFunctionData {
  std::vector<LogicalType> sql_types;
  std::vector<std::string> column_names;
  duckdb_parquet::CompressionCodec::type codec =
    duckdb_parquet::CompressionCodec::ZSTD;
  std::vector<std::pair<std::string, std::string>> kv_metadata;
  idx_t row_group_size = DEFAULT_ROW_GROUP_SIZE;
  idx_t row_group_size_bytes = std::numeric_limits<idx_t>::max();

  //! Encryption configuration
  std::shared_ptr<ParquetEncryptionConfig> encryption_config;

  //! After how many distinct values should we abandon dictionary compression
  //! and bloom filters? Defaults to 1/5th of the row group size if unset (in
  //! templated_column_writer.hpp) This needs to be set dynamically because row
  //! groups can be much smaller than "row_group_size" set here, e.g., due to
  //! less data or row_group_size_bytes
  optional_idx dictionary_size_limit;

  //! This is huge but we grow it starting from 1 MB
  idx_t string_dictionary_page_size_limit =
    PrimitiveColumnWriter::MAX_UNCOMPRESSED_DICT_PAGE_SIZE;

  //! The maximum uncompressed size of a data page
  idx_t data_page_size_limit =
    PrimitiveColumnWriter::MAX_UNCOMPRESSED_PAGE_SIZE;

  bool enable_bloom_filters = true;
  //! Which encodings to include when writing
  ParquetVersion parquet_version = ParquetVersion::V1;
  //! Which geo-parquet version to use when writing
  GeoParquetVersion geoparquet_version = GeoParquetVersion::V1;
  //! Whether Parquet timestamp columns should be written as INT96 for Impala /
  //! Spark compatibility
  bool write_timestamp_as_int96 = false;
  //! Whether TIMESTAMP (without timezone) should be marked as adjusted to UTC
  //! in the Parquet schema
  TimeStampIsAdjustedToUTC timestamp_is_adjusted_to_utc =
    TimeStampIsAdjustedToUTC::AUTO;
  //! What false positive rate are we willing to accept for bloom filters
  double bloom_filter_false_positive_ratio = 0.01;

  //! After how many row groups to rotate to a new file
  optional_idx row_groups_per_file;

  ChildFieldIDs field_ids;
  ShreddingType shredding_types;
  //! The compression level, higher value is more
  int64_t compression_level = ZStdFileSystem::DefaultCompressionLevel();
  //! Per-column NOT NULL flags
  std::vector<bool> not_null_columns;
};

ParquetWriteLocalState::ParquetWriteLocalState(
  ClientContext& context, const std::vector<LogicalType>& types)
  : buffer(context, types) {
  buffer.SetPartitionIndex(
    0);  // Makes the buffer manager less likely to spill this data
  buffer.InitializeAppend(append_state);
}

constexpr std::initializer_list<BlockCodec> PARQUET_BLOCK_CODECS = {
  BlockCodec::SNAPPY, BlockCodec::GZIP, BlockCodec::ZSTD, BlockCodec::BROTLI,
  BlockCodec::LZ4};

static void ParquetListCopyOptions(ClientContext& context,
                                   CopyOptionsInput& input) {
  auto& copy_options = input.options;
  copy_options["compression"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["codec"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::READ_WRITE);
  copy_options["field_ids"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
  copy_options["kv_metadata"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
  copy_options["encryption_config"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::READ_WRITE);
  copy_options["dictionary_size_limit"] =
    CopyOption(LogicalType::BIGINT, CopyOptionMode::WRITE_ONLY);
  copy_options["string_dictionary_page_size_limit"] =
    CopyOption(LogicalType::UBIGINT, CopyOptionMode::WRITE_ONLY);
  copy_options["data_page_size_limit"] =
    CopyOption(LogicalType::UBIGINT, CopyOptionMode::WRITE_ONLY);
  copy_options["bloom_filter_false_positive_ratio"] =
    CopyOption(LogicalType::DOUBLE, CopyOptionMode::WRITE_ONLY);
  copy_options["write_bloom_filter"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
  copy_options["compression_level"] =
    CopyOption(LogicalType::BIGINT, CopyOptionMode::WRITE_ONLY);
  copy_options["parquet_version"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
  copy_options["binary_as_string"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  copy_options["file_row_number"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  copy_options["can_have_nan"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::READ_ONLY);
  copy_options["geoparquet_version"] =
    CopyOption(LogicalType::VARCHAR, CopyOptionMode::WRITE_ONLY);
  copy_options["shredding"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
  copy_options["write_timestamp_as_int96"] =
    CopyOption(LogicalType::BOOLEAN, CopyOptionMode::WRITE_ONLY);
  copy_options["timestamp_is_adjusted_to_utc"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);

  // Deprecated
  copy_options["row_group_size"] =
    CopyOption(LogicalType::UBIGINT, CopyOptionMode::WRITE_ONLY);
  copy_options["row_group_size_bytes"] =
    CopyOption(LogicalType::ANY, CopyOptionMode::WRITE_ONLY);
  copy_options["row_groups_per_file"] =
    CopyOption(LogicalType::UBIGINT, CopyOptionMode::WRITE_ONLY);
}

static std::unique_ptr<FunctionData> ParquetWriteBind(
  ClientContext& context, CopyFunctionBindInput& input,
  const std::vector<Identifier>& names,
  const std::vector<LogicalType>& sql_types) {
  D_ASSERT(names.size() == sql_types.size());
  auto bind_data = std::make_unique<ParquetWriteBindData>();
  const auto compression = ParseCompressionOptions(
    input.info.options, PARQUET_BLOCK_CODECS, BlockCodec::ZSTD, "Parquet");
  bind_data->codec = compression.block
                       ? ParquetCompressionCodec(*compression.block)
                       : duckdb_parquet::CompressionCodec::UNCOMPRESSED;
  if (compression.level) {
    bind_data->compression_level = *compression.level;
  } else if (bind_data->codec != CompressionCodec::ZSTD) {
    bind_data->compression_level = BlockCompressor::DEFAULT_LEVEL;
  }
  for (auto& [option_name, option_values] : input.info.options) {
    if (option_values.size() != 1) {
      // All parquet write options require exactly one argument
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_SYNTAX_ERROR),
        ERR_MSG(absl::AsciiStrToUpper(option_name.GetIdentifierName()),
                " requires exactly one argument"));
    }
    if (option_name == "compression" || option_name == "codec" ||
        option_name == "compression_level") {
      continue;
    }
    if (option_name == "field_ids") {
      bind_data->field_ids = FieldID::Parse(option_values[0], names, sql_types);
    } else if (option_name == "shredding") {
      if (option_values[0].type().id() == LogicalTypeId::VARCHAR &&
          absl::EqualsIgnoreCase(StringValue::Get(option_values[0]), "auto")) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("The 'auto' option is not yet implemented for 'shredding'"));
      } else {
        std::vector<Identifier> variant_names;
        for (idx_t col_idx = 0; col_idx < names.size(); col_idx++) {
          if (sql_types[col_idx].id() == LogicalTypeId::VARIANT) {
            variant_names.push_back(names[col_idx]);
          }
        }
        auto& shredding_types_value = option_values[0];
        if (shredding_types_value.type().id() != LogicalTypeId::STRUCT) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_SYNTAX_ERROR),
            ERR_MSG("SHREDDING value should be a STRUCT of column names to "
                    "types, i.e: {col1: 'INTEGER[]', col2: 'BOOLEAN'}"));
        }
        const auto& struct_type = shredding_types_value.type();
        const auto& struct_children =
          StructValue::GetChildren(shredding_types_value);
        D_ASSERT(StructType::GetChildTypes(struct_type).size() ==
                 struct_children.size());
        for (idx_t i = 0; i < struct_children.size(); i++) {
          const auto& col_name = StructType::GetChildName(struct_type, i);
          const auto found = FindListed(variant_names, col_name);
          if (!found) {
            const auto first_named =
              absl::c_find_if(variant_names, [](const Identifier& name) {
                return !name.GetIdentifierName().empty();
              });
            if (first_named == variant_names.end()) {
              THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                              ERR_MSG("VARIANT by name ",
                                      SQLQuotedIdentifier::ToString(col_name),
                                      " specified in SHREDDING not found. "
                                      "There are no VARIANT columns present."));
            }
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
              ERR_MSG("VARIANT by name ",
                      SQLQuotedIdentifier::ToString(col_name),
                      " specified in SHREDDING not found. Consider using "
                      "WRITE_PARTITION_COLUMNS if this column is a partition "
                      "column. Available names of VARIANT columns: [",
                      absl::StrJoin(first_named, variant_names.end(), ", ",
                                    IdentifierNameFormatter()),
                      "]"));
          }
          bind_data->shredding_types.AddChild(
            variant_names[found.position],
            ShreddingType::GetShreddingTypes(struct_children[i], context));
        }
      }
    } else if (option_name == "kv_metadata") {
      bind_data->kv_metadata =
        CopyOptionKeyValues(option_values[0], "kv_metadata argument", false);
    } else if (option_name == "encryption_config") {
      bind_data->encryption_config =
        ParquetEncryptionConfig::Create(context, option_values[0]);
    } else if (option_name == "row_group_size" ||
               option_name == "row_group_size_bytes" ||
               option_name == "row_groups_per_file") {
      // deprecated, ignore setting
    } else if (option_name == "dictionary_size_limit") {
      auto val = option_values[0].GetValue<int64_t>();
      if (val < 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(
            "dictionary_size_limit must be greater than 0 or 0 to disable"));
      }
      bind_data->dictionary_size_limit = val;
    } else if (option_name == "string_dictionary_page_size_limit") {
      auto val = option_values[0].GetValue<uint64_t>();
      if (val > PrimitiveColumnWriter::MAX_UNCOMPRESSED_DICT_PAGE_SIZE ||
          val == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("string_dictionary_page_size_limit cannot be 0 and must be "
                  "less than or equal to ",
                  PrimitiveColumnWriter::MAX_UNCOMPRESSED_DICT_PAGE_SIZE));
      }
      bind_data->string_dictionary_page_size_limit = val;
    } else if (option_name == "data_page_size_limit") {
      auto val = option_values[0].GetValue<uint64_t>();
      if (val > PrimitiveColumnWriter::MAX_UNCOMPRESSED_PAGE_SIZE || val == 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("data_page_size_limit cannot be 0 and must be less than or "
                  "equal to ",
                  PrimitiveColumnWriter::MAX_UNCOMPRESSED_PAGE_SIZE));
      }
      bind_data->data_page_size_limit = val;
    } else if (option_name == "write_bloom_filter") {
      bind_data->enable_bloom_filters =
        CopyOptionBool(option_values, option_name);
    } else if (option_name == "bloom_filter_false_positive_ratio") {
      auto val = option_values[0].GetValue<double>();
      if (!(val > 0 && val <= 1)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("bloom_filter_false_positive_ratio must be "
                                "greater than 0 and at most 1"));
      }
      bind_data->bloom_filter_false_positive_ratio = val;
    } else if (option_name == "parquet_version") {
      const auto roption = absl::AsciiStrToUpper(option_values[0].ToString());
      if (roption == "V1") {
        bind_data->parquet_version = ParquetVersion::V1;
      } else if (roption == "V2") {
        bind_data->parquet_version = ParquetVersion::V2;
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Expected parquet_version 'V1' or 'V2'"));
      }
    } else if (option_name == "geoparquet_version") {
      const auto roption = absl::AsciiStrToUpper(option_values[0].ToString());
      if (roption == "NONE") {
        bind_data->geoparquet_version = GeoParquetVersion::NONE;
      } else if (roption == "V1") {
        bind_data->geoparquet_version = GeoParquetVersion::V1;
      } else if (roption == "V2") {
        bind_data->geoparquet_version = GeoParquetVersion::V2;
      } else if (roption == "BOTH") {
        bind_data->geoparquet_version = GeoParquetVersion::BOTH;
      } else {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Expected geoparquet_version 'NONE', 'V1', 'V2' or 'BOTH'"));
      }
    } else if (option_name == "write_timestamp_as_int96") {
      bind_data->write_timestamp_as_int96 =
        CopyOptionBool(option_values, option_name);
    } else if (option_name == "timestamp_is_adjusted_to_utc") {
      const auto adjusted = magic_enum::enum_cast<TimeStampIsAdjustedToUTC>(
        option_values[0].ToString(), magic_enum::case_insensitive);
      if (!adjusted) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(
            "Expected timestamp_is_adjusted_to_utc 'AUTO', 'TRUE' or 'FALSE'"));
      }
      bind_data->timestamp_is_adjusted_to_utc = *adjusted;
    } else {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unrecognized option for PARQUET: ",
                              option_name.GetIdentifierName()));
    }
  }

  bind_data->sql_types = sql_types;
  bind_data->column_names = IdentifiersToStrings(names);

  return std::move(bind_data);
}

static void ParquetCopyToPropagateStatistics(CopyToPropagateStatsInput& input) {
  auto& parquet_bind = downCast<ParquetWriteBindData>(input.bind_data);
  auto count = parquet_bind.sql_types.size();
  if (input.column_stats.size() != count) {
    return;
  }
  parquet_bind.not_null_columns.assign(count, false);
  for (idx_t i = 0; i < count; i++) {
    if (input.column_stats[i] && !input.column_stats[i]->CanHaveNull()) {
      parquet_bind.not_null_columns[i] = true;
    }
  }
}

static std::unique_ptr<GlobalFunctionData> ParquetWriteInitializeGlobal(
  ClientContext& context, FunctionData& bind_data,
  const std::string& file_path) {
  auto global_state = std::make_unique<ParquetWriteGlobalState>();
  auto& parquet_bind = downCast<ParquetWriteBindData>(bind_data);

  auto& fs = FileSystem::GetFileSystem(context);

  ParquetWriterOptions options;
  options.file_name = file_path;
  options.sql_types = parquet_bind.sql_types;
  options.column_names = parquet_bind.column_names;
  options.codec = parquet_bind.codec;
  options.field_ids = parquet_bind.field_ids.Copy();
  options.shredding_types = parquet_bind.shredding_types.Copy();
  options.encryption_config = parquet_bind.encryption_config;
  options.dictionary_size_limit = parquet_bind.dictionary_size_limit;
  options.string_dictionary_page_size_limit =
    parquet_bind.string_dictionary_page_size_limit;
  options.data_page_size_limit = parquet_bind.data_page_size_limit;
  options.enable_bloom_filters = parquet_bind.enable_bloom_filters;
  options.bloom_filter_false_positive_ratio =
    parquet_bind.bloom_filter_false_positive_ratio;
  options.compression_level = parquet_bind.compression_level;
  options.parquet_version = parquet_bind.parquet_version;
  options.geoparquet_version = parquet_bind.geoparquet_version;
  options.write_timestamp_as_int96 = parquet_bind.write_timestamp_as_int96;
  options.timestamp_is_adjusted_to_utc =
    parquet_bind.timestamp_is_adjusted_to_utc;
  options.not_null_columns = parquet_bind.not_null_columns;

  global_state->writer = std::make_unique<ParquetWriter>(
    context, fs, std::move(options), parquet_bind.kv_metadata);
  return std::move(global_state);
}

static void ParquetWriteSink(ExecutionContext& context,
                             FunctionData& bind_data_p,
                             GlobalFunctionData& gstate,
                             LocalFunctionData& lstate, DataChunk& input) {
  auto& bind_data = downCast<ParquetWriteBindData>(bind_data_p);
  auto& global_state = downCast<ParquetWriteGlobalState>(gstate);
  auto& local_state = downCast<ParquetWriteLocalState>(lstate);

  // append data to the local (buffered) chunk collection
  local_state.buffer.Append(local_state.append_state, input);

  if (local_state.buffer.Count() >= bind_data.row_group_size ||
      local_state.buffer.SizeInBytes() >= bind_data.row_group_size_bytes) {
    // if the chunk collection exceeds a certain size (rows/bytes) we flush it
    // to the parquet file
    local_state.append_state.current_chunk_state.handles.clear();
    global_state.writer->Flush(local_state.buffer);
    local_state.buffer.InitializeAppend(local_state.append_state);
  }
}

static void ParquetWriteCombine(ExecutionContext& context,
                                FunctionData& bind_data_p,
                                GlobalFunctionData& gstate,
                                LocalFunctionData& lstate) {
  downCast<ParquetWriteGlobalState>(gstate).writer->Flush(
    downCast<ParquetWriteLocalState>(lstate).buffer);
}

static void ParquetWriteFinalize(ClientContext& context,
                                 FunctionData& bind_data,
                                 GlobalFunctionData& gstate) {
  // finalize: write any additional metadata to the file here
  downCast<ParquetWriteGlobalState>(gstate).writer->Finalize();
}

static std::unique_ptr<LocalFunctionData> ParquetWriteInitializeLocal(
  ExecutionContext& context, FunctionData& bind_data_p) {
  auto& bind_data = downCast<ParquetWriteBindData>(bind_data_p);
  return std::make_unique<ParquetWriteLocalState>(context.client,
                                                  bind_data.sql_types);
}

//===--------------------------------------------------------------------===//
// Initialize Logger
//===--------------------------------------------------------------------===//
static void ParquetWriteInitializeOperator(GlobalFunctionData& gstate,
                                           const PhysicalOperator& op) {
  auto& global_state = downCast<ParquetWriteGlobalState>(gstate);
  global_state.op = &op;
}
//===--------------------------------------------------------------------===//
// Prepare Batch
//===--------------------------------------------------------------------===//
struct ParquetWriteBatchData : public PreparedBatchData {
  PreparedRowGroup prepared_row_group;
};

static std::unique_ptr<PreparedBatchData> ParquetWritePrepareBatch(
  ClientContext& context, FunctionData& bind_data, GlobalFunctionData& gstate,
  std::unique_ptr<ColumnDataCollection> collection) {
  auto& global_state = downCast<ParquetWriteGlobalState>(gstate);
  auto result = std::make_unique<ParquetWriteBatchData>();
  global_state.writer->PrepareRowGroup(*collection, result->prepared_row_group);
  return std::move(result);
}

//===--------------------------------------------------------------------===//
// Flush Batch
//===--------------------------------------------------------------------===//
static void ParquetWriteFlushBatch(ClientContext& context,
                                   FunctionData& bind_data,
                                   GlobalFunctionData& gstate,
                                   PreparedBatchData& batch_p) {
  auto& global_state = downCast<ParquetWriteGlobalState>(gstate);
  auto& batch = downCast<ParquetWriteBatchData>(batch_p);
  global_state.writer->FlushRowGroup(batch.prepared_row_group);
}

//===--------------------------------------------------------------------===//
// Desired Batch Size
//===--------------------------------------------------------------------===//
static optional_idx ParquetWriteDesiredBatchSize(ClientContext& context,
                                                 FunctionData& bind_data_p) {
  auto& bind_data = downCast<ParquetWriteBindData>(bind_data_p);
  return bind_data.row_group_size;
}

//===--------------------------------------------------------------------===//
// Written types
//===--------------------------------------------------------------------===//
namespace {

bool IsTypeNotSupported(const LogicalType& type) {
  return !type.IsNested() && !ParquetWriter::TryGetParquetType(type);
}

bool IsTypeLossy(const LogicalType& type) {
  return type.id() == LogicalTypeId::HUGEINT ||
         type.id() == LogicalTypeId::UHUGEINT;
}

bool IsLossyNamedType(const LogicalType& type) {
  return type.IsNamed() && TypeVisitor::Contains(type, IsTypeLossy);
}

bool IsLossyInExport(const LogicalType& type) {
  return IsTypeLossy(type) || type.id() == LogicalTypeId::INTERVAL ||
         type.id() == LogicalTypeId::TIME_TZ;
}

std::optional<LogicalType> ParquetWrittenType(ClientContext&,
                                              const LogicalType& type,
                                              CopyToType copy_to_type) {
  const bool is_export = copy_to_type == CopyToType::EXPORT_DATABASE;
  if (is_export && type.id() != LogicalTypeId::VARIANT &&
      TypeVisitor::Contains(type, LogicalTypeId::VARIANT)) {
    return LogicalType(LogicalTypeId::INVALID);
  }
  if (irs::pg::IsWrittenAsText(type) || IsTypeNotSupported(type) ||
      IsLossyNamedType(type) || (is_export && IsLossyInExport(type))) {
    return LogicalType(LogicalTypeId::VARCHAR);
  }
  if (is_export && type.id() == LogicalTypeId::UNION) {
    auto members = UnionType::CopyMemberTypes(type);
    for (auto& member : members) {
      member.second = LogicalType::VARCHAR;
    }
    return LogicalType::UNION(std::move(members));
  }
  return std::nullopt;
}

}  // namespace

//! Bind a COPY ... FROM a parquet file - the reader is the same one
//! read_parquet is built on
static std::unique_ptr<FunctionData> ParquetCopyFromBind(
  ClientContext& context, CopyFromFunctionBindInput& input,
  std::vector<Identifier>& expected_names,
  std::vector<LogicalType>& expected_types) {
  auto info = input.info.Copy();
  TakeBlockCompressionOptions(info->options, PARQUET_BLOCK_CODECS, "Parquet");
  CopyFromFunctionBindInput read_input{*info, input.tf, input.relation,
                                       input.binder};
  return TableFunctionMultiFileWrapper::MultiFileBindCopyWith(
    context, read_input, expected_names, expected_types,
    ParquetScanFunction::GetSingleFileFunction(),
    ParquetScanFunction::GetMultiFileSettings());
}

void RegisterParquet(BuiltinFunctions& loader) {
  auto scan_fun = MultiFileReader::CreateFunctionSet(
    ParquetScanFunction::GetMultiFileFunction("read_parquet"));
  scan_fun.SetName("read_parquet");
  loader.AddFunction(scan_fun);
  scan_fun.SetName("parquet_scan");
  loader.AddFunction(scan_fun);

  // the single-file parquet reader that the multi-file reader above is built on
  TableFunctionSet single_file_set("read_single_parquet_file");
  single_file_set.AddFunction(ParquetScanFunction::GetSingleFileFunction());
  loader.AddFunction(std::move(single_file_set));

  // parquet_metadata
  ParquetMetaDataFunction meta_fun;
  loader.AddFunction(MultiFileReader::CreateFunctionSet(meta_fun));

  // parquet_schema
  ParquetSchemaFunction schema_fun;
  loader.AddFunction(MultiFileReader::CreateFunctionSet(schema_fun));

  // parquet_key_value_metadata
  ParquetKeyValueMetadataFunction kv_meta_fun;
  loader.AddFunction(MultiFileReader::CreateFunctionSet(kv_meta_fun));

  // parquet_file_metadata
  ParquetFileMetadataFunction file_meta_fun;
  loader.AddFunction(MultiFileReader::CreateFunctionSet(file_meta_fun));

  // parquet_bloom_probe
  ParquetBloomProbeFunction bloom_probe_fun;
  loader.AddFunction(MultiFileReader::CreateFunctionSet(bloom_probe_fun));

  // parquet_full_metadata
  ParquetFullMetadataFunction full_meta_fun;
  loader.AddFunction(MultiFileReader::CreateFunctionSet(full_meta_fun));

  // variant_to_parquet_variant
  loader.AddFunction(VariantColumnWriter::GetTransformFunction());

  // bytes_to_variant
  loader.AddFunction(VariantColumnWriter::GetBytesToVariantFunction());

  CopyFunction function("parquet");
  function.written_type = ParquetWrittenType;
  function.copy_to_bind = ParquetWriteBind;
  function.copy_to_propagate_statistics = ParquetCopyToPropagateStatistics;
  function.copy_options = ParquetListCopyOptions;
  function.copy_to_initialize_global = ParquetWriteInitializeGlobal;
  function.copy_to_initialize_local = ParquetWriteInitializeLocal;
  function.copy_to_sink = ParquetWriteSink;
  function.copy_to_combine = ParquetWriteCombine;
  function.copy_to_finalize = ParquetWriteFinalize;
  function.execution_mode = CopyFunction::ParallelUnlessOrdered;
  function.initialize_operator = ParquetWriteInitializeOperator;
  function.copy_from_bind = ParquetCopyFromBind;
  function.copy_from_function = *scan_fun.functions[0];

  function.prepare_batch = ParquetWritePrepareBatch;
  function.flush_batch = ParquetWriteFlushBatch;
  SetCopyFileCallbacks(function);

  function.desired_batch_size = ParquetWriteDesiredBatchSize;

  function.extension = "parquet";
  loader.AddFunction(function);

  // parquet_key
  PragmaFunction parquet_key_fun(
    "add_parquet_key", ParquetCrypto::AddKey,
    FunctionSignature()
      .AddPositionalOnly("key_name", LogicalType::VARCHAR)
      .AddPositionalOnly("key", LogicalType::VARCHAR));
  parquet_key_fun.required_capability = RoleCapability::Superuser;
  loader.AddFunction(parquet_key_fun);
}

}  // namespace duckdb
