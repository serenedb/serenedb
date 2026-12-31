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

#include "server/formats/parquet/reader.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/strip.h>
#include <string.h>

#include <bit>
#include <iterator>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/io/files/open_flags.hpp"
#include "iresearch/parallel/async_task.hpp"
#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/log/type.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/setting_info.hpp"
#include "iresearch/types/cast/statistics.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/storage_index.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/vector.hpp"
#include "parquet_types.h"
#include "server/formats/multi_file/adaptive_filter_cache.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/crypto.hpp"
#include "server/formats/parquet/file_metadata_cache.hpp"
#include "server/formats/parquet/geometry.hpp"
#include "server/formats/parquet/prefetch_cost_model.hpp"
#include "server/formats/parquet/reader/byte_array_length.hpp"
#include "server/formats/parquet/reader/expression.hpp"
#include "server/formats/parquet/reader/list.hpp"
#include "server/formats/parquet/reader/row_number.hpp"
#include "server/formats/parquet/reader/struct.hpp"
#include "server/formats/parquet/reader/variant.hpp"
#include "server/formats/parquet/statistics.hpp"
#include "server/formats/parquet/thrift/tools.hpp"
#include "server/function/partition_stats.hpp"
#include "server/function/scalar/struct/utils.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/set.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/filter/table_filter.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/log_types.hpp"
#include "server/session/result/query_result.hpp"

namespace duckdb {

static_assert(ParquetTimestampTzLogicalType(ParquetExtraTypeInfo::UNIT_MS) ==
              LogicalTypeId::TIMESTAMP_TZ);
static_assert(
  ParquetTimestampTzLogicalType(ParquetExtraTypeInfo::UNIT_MICROS) ==
  LogicalTypeId::TIMESTAMP_TZ);
static_assert(ParquetTimestampTzLogicalType(ParquetExtraTypeInfo::UNIT_NS) ==
              LogicalTypeId::TIMESTAMP_TZ_NS);

static_assert(ParquetTimeTzLogicalType(ParquetExtraTypeInfo::UNIT_MS) ==
              LogicalTypeId::TIME_TZ);
static_assert(ParquetTimeTzLogicalType(ParquetExtraTypeInfo::UNIT_MICROS) ==
              LogicalTypeId::TIME_TZ);
static_assert(ParquetTimeTzLogicalType(ParquetExtraTypeInfo::UNIT_NS) ==
              LogicalTypeId::TIME_TZ);

const char* ParquetPrefetchStrategyToString(ParquetPrefetchStrategy strategy) {
  switch (strategy) {
    case ParquetPrefetchStrategy::WHOLE_GROUP:
      return "whole_group";
    case ParquetPrefetchStrategy::PREFETCH_FILTERS:
      return "prefetch_filters";
    case ParquetPrefetchStrategy::COLUMN_WISE_EAGER:
      return "column_wise_eager";
    case ParquetPrefetchStrategy::NONE:
      return "none";
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Invalid ParquetPrefetchStrategy for "
                              "ParquetPrefetchStrategyToString()"));
  }
}

ParquetPrefetchStrategyOption ParquetPrefetchStrategyOptionFromString(
  const std::string& value) {
  if (absl::EqualsIgnoreCase(value, "auto")) {
    return ParquetPrefetchStrategyOption::AUTO;
  }
  if (absl::EqualsIgnoreCase(value, "whole_group")) {
    return ParquetPrefetchStrategyOption::WHOLE_GROUP;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Unrecognized prefetch_strategy '", value,
                          "' (supported: 'auto', 'whole_group')"));
}

static idx_t ParquetColumnChunkFileOffset(
  const duckdb_parquet::ColumnChunk& chunk) {
  idx_t offset = NumericCast<idx_t>(chunk.meta_data.data_page_offset);
  if (chunk.meta_data.__isset.dictionary_page_offset) {
    offset = std::min<idx_t>(
      offset, NumericCast<idx_t>(chunk.meta_data.dictionary_page_offset));
  }
  if (chunk.meta_data.__isset.index_page_offset) {
    offset = std::min<idx_t>(
      offset, NumericCast<idx_t>(chunk.meta_data.index_page_offset));
  }
  return offset;
}

void ParquetLoggerPrefetchMetrics::GeneratePrefetchGroup(
  ThriftFileTransport& trans,
  std::vector<ParquetPrefetchColumn>& requested_columns,
  const ArenaSpan<duckdb_parquet::ColumnChunk>& all_chunks) {
  if (requested_columns.empty()) {
    return;
  }

  // Let's use ReadHead to bucket registrations so we are use we are getting
  // whatever the ThriftFileTransport does
  std::vector<std::reference_wrapper<ReadHead>> bucket_order;
  reference_map_t<ReadHead, std::vector<ParquetPrefetchColumn>> buckets;
  std::set<idx_t> registered_offsets;
  for (auto& requested_column : requested_columns) {
    registered_offsets.insert(requested_column.offset);
    auto rh_ptr = trans.GetReadHead(requested_column.offset);
    if (!rh_ptr) {
      continue;
    }
    auto& rh = *rh_ptr;
    auto inserted = buckets.emplace(rh, std::vector<ParquetPrefetchColumn>{});
    if (inserted.second) {
      bucket_order.emplace_back(rh);
    }
    inserted.first->second.push_back(requested_column);
  }

  for (auto& chunk : all_chunks) {
    // We gotta figure out if we had any hitchhiker
    idx_t chunk_start = ParquetColumnChunkFileOffset(chunk);
    if (registered_offsets.contains(chunk_start)) {
      continue;
    }
    idx_t chunk_end =
      chunk_start + NumericCast<idx_t>(chunk.meta_data.total_compressed_size);
    // Figure out what physical I/O this file offset lives in
    auto rh_ptr = trans.GetReadHead(chunk_start);
    if (!rh_ptr || chunk_end > rh_ptr->GetEnd()) {
      continue;
    }
    auto& rh = *rh_ptr;
    // Hitchhiker only counts if the ReadHead was created for one of our
    // registrations.
    auto bucket_it = buckets.find(rh);
    if (bucket_it == buckets.end()) {
      continue;
    }
    // we tag hitchhikers with *column_name*
    bucket_it->second.emplace_back(
      absl::StrCat("*", absl::StrJoin(chunk.meta_data.path_in_schema, "."),
                   "*"),
      chunk_start);
  }

  // Issue one log group per ReadHead, on the order they were registered
  irs::containers::ReserveMore(prefetch_groups, bucket_order.size());
  for (auto& rh_ref : bucket_order) {
    auto& bucket = buckets[rh_ref];
    absl::c_sort(bucket);
    std::vector<std::string> names;
    names.reserve(bucket.size());
    for (auto& col : bucket) {
      names.push_back(std::move(col.name));
    }
    prefetch_groups.push_back(std::move(names));
  }
  requested_columns.clear();
}

static void LogRowGroupPrefetch(ClientContext& context,
                                const std::string& file_path,
                                idx_t row_group_id,
                                ParquetReaderScanState& state) {
  const bool fully_filtered = !state.prefetch_metrics.had_match;
  auto& filters_used = state.prefetch_metrics.logger.filters_used;
  std::vector<std::string> minimal_filters;
  minimal_filters.reserve(filters_used.size());
  for (idx_t i = 0; i < state.scan_filters.size(); i++) {
    if (i < filters_used.size() && filters_used[i]) {
      auto& scan_filter = state.scan_filters[i];
      MultiFileLocalIndex local_idx(scan_filter.filter_idx);
      minimal_filters.push_back(state.GetColumnReader(local_idx).Schema().name);
    }
  }
  DUCKDB_LOG(
    context, ParquetPrefetchLogType, file_path, row_group_id, fully_filtered,
    ParquetPrefetchStrategyToString(state.prefetch_metrics.logger.strategy),
    state.prefetch_metrics.logger.prefetch_groups, minimal_filters,
    state.prefetch_metrics.logger.accepted_column_gap);
}

using duckdb_parquet::ColumnChunk;
using duckdb_parquet::ConvertedType;
using duckdb_parquet::FieldRepetitionType;
using duckdb_parquet::FileMetaData;
using ParquetRowGroup = duckdb_parquet::RowGroup;
using duckdb_parquet::SchemaElement;
using duckdb_parquet::Statistics;
using duckdb_parquet::Type;

static std::unique_ptr<ThriftFileTransport> CreateThriftFileTransport(
  QueryContext context, CachingFileHandle& file_handle, bool prefetch_mode,
  uint64_t accepted_column_gap =
    ReadHeadComparator::DEFAULT_ACCEPTED_COLUMN_GAP) {
  return std::make_unique<ThriftFileTransport>(
    context, file_handle, prefetch_mode, accepted_column_gap);
}

static bool ShouldAndCanPrefetch(ClientContext& context,
                                 CachingFileHandle& file_handle) {
  bool disable_prefetch = false;
  sdb::ConnectionContext::Get(context).TryGetCurrentSetting(
    "disable_parquet_prefetching", disable_prefetch);
  // local files also prefetch by default, the async I/O overlaps with decoding
  return file_handle.CanSeek() && !disable_prefetch;
}

//! Coalescing gap for the scan's prefetch I/O, either pinned through a setting
//! or chosen by the cost model
static uint64_t DetermineAcceptedColumnGap(ClientContext& context,
                                           ParquetReaderScanState& state) {
  uint64_t gap = ReadHeadComparator::DEFAULT_ACCEPTED_COLUMN_GAP;
  if (!state.prefetch_mode) {
    return gap;
  }
  Value pinned_gap;
  sdb::ConnectionContext::Get(context).TryGetCurrentSetting(
    "parquet_prefetch_column_gap", pinned_gap);
  if (!pinned_gap.IsNull()) {
    return std::min<uint64_t>(pinned_gap.GetValue<uint64_t>(),
                              PrefetchCostModel::GAP_MAX);
  }
  // remote files measure their requests in the file system, local files in the
  // caching file handle
  NetworkThroughputEstimate estimate;
  if (state.file_handle->TryGetNetworkThroughput(estimate)) {
    state.cost_model_state.RefineFromEstimate(estimate);
  }
  state.cost_model_state.TryGetColumnGapSize(gap);
  return gap;
}

static void ParseParquetFooter(
  const_data_ptr_t buffer, const std::string& file_path, idx_t file_size,
  const std::shared_ptr<const ParquetEncryptionConfig>& encryption_config,
  idx_t& footer_len, bool& footer_encrypted) {
  if (memcmp(buffer + 4, "PAR1", 4) == 0) {
    footer_encrypted = false;
  } else if (memcmp(buffer + 4, "PARE", 4) == 0) {
    footer_encrypted = true;
    if (!encryption_config) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("File '", file_path,
                "' is encrypted, but 'encryption_config' was not set"));
    }
  } else {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("No magic bytes found at end of file '", file_path, "'"));
  }

  // read four-byte footer length from just before the end magic bytes
  footer_len = Load<uint32_t>(buffer);
  if (footer_len == 0 || file_size < 12 + footer_len) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Footer length error in file '", file_path, "'"));
  }
}

static std::shared_ptr<ParquetFileMetadataCache> LoadMetadata(
  ClientContext& context, Allocator& allocator, CachingFileHandle& file_handle,
  const std::shared_ptr<const ParquetEncryptionConfig>& encryption_config,
  optional_idx footer_size) {
  auto file_transport = CreateThriftFileTransport(context, file_handle, false);
  auto& transport = *file_transport;
  auto file_size = transport.GetSize();
  if (file_size < 12) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("File '", file_handle.GetPath(),
                            "' too small to be a Parquet file"));
  }

  bool footer_encrypted;
  idx_t footer_len;
  // footer size is not provided - read it from the back
  if (!footer_size.IsValid()) {
    // We have to do two reads here:
    // 1. The 8 bytes from the back to check if it's a Parquet file and the
    // footer size
    // 2. The footer (after getting the size)
    // For local reads this doesn't matter much, but for remote reads this means
    // two round trips, which is especially bad for small Parquet files where
    // the read cost is mostly round trips. So, we prefetch more, to hopefully
    // save a round trip.
    static constexpr idx_t ESTIMATED_FOOTER_RATIO =
      1000;  // Estimate 1/1000th of the file to be footer
    static constexpr idx_t MIN_PREFETCH_SIZE =
      16384;  // Prefetch at least this many bytes
    static constexpr idx_t MAX_PREFETCH_SIZE =
      262144;  // Prefetch at most this many bytes
    idx_t prefetch_size = 8;
    if (file_handle.IsRemoteFile() &&
        ShouldAndCanPrefetch(context, file_handle)) {
      prefetch_size = std::clamp(file_size / ESTIMATED_FOOTER_RATIO,
                                 MIN_PREFETCH_SIZE, MAX_PREFETCH_SIZE);
      prefetch_size = std::min(std::bit_ceil(prefetch_size), file_size);
    }

    ResizeableBuffer buf;
    buf.resize(allocator, 8);
    buf.zero();

    transport.Prefetch(file_size - prefetch_size, prefetch_size);
    transport.SetLocation(file_size - 8);
    transport.read(buf.ptr, 8);

    ParseParquetFooter(buf.ptr, file_handle.GetPath(), file_size,
                       encryption_config, footer_len, footer_encrypted);

    auto metadata_pos = file_size - (footer_len + 8);
    transport.SetLocation(metadata_pos);
    if (footer_len > prefetch_size - 8) {
      transport.Prefetch(metadata_pos, footer_len);
    }
  } else {
    footer_len = footer_size.GetIndex();
    if (footer_len == 0 || file_size < 12 + footer_len) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Invalid footer length provided for file '",
                              file_handle.GetPath(), "'"));
    }

    idx_t total_footer_len = footer_len + 8;
    auto metadata_pos = file_size - total_footer_len;
    transport.SetLocation(metadata_pos);
    transport.Prefetch(metadata_pos, total_footer_len);

    data_t footer_end[8];
    transport.GetReadHead(metadata_pos)
      ->CopyTo(footer_end, footer_len, sizeof(footer_end));

    idx_t read_footer_len;
    ParseParquetFooter(footer_end, file_handle.GetPath(), file_size,
                       encryption_config, read_footer_len, footer_encrypted);
    if (read_footer_len != footer_len) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Parquet footer length stored in file is not "
                              "equal to footer length provided"));
    }
  }

  auto footer = std::make_unique<ParquetFooterView>(allocator);
  ParquetFileMetadataCache::EncryptionKeyHash encryption_key_hash{};

  if (footer_encrypted) {
    ReadThriftCopy(transport, footer->arena, allocator, footer->crypto_bytes,
                   footer->crypto);

    if (footer->crypto.encryption_algorithm.__isset.AES_GCM_CTR_V1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("File '", file_handle.GetPath(),
                              "' is encrypted with AES_GCM_CTR_V1, but only "
                              "AES_GCM_V1 is supported"));
    }
    if (footer->crypto.encryption_algorithm.AES_GCM_V1.supply_aad_prefix) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("File '", file_handle.GetPath(),
                              "' is encrypted with an AAD prefix that it "
                              "doesn't store, which is not supported"));
    }
    const auto file_aad =
      ParquetCrypto::UniqueFileIdentifier(footer->crypto.encryption_algorithm);
    CryptoMetaData aad_crypto_metadata = CryptoMetaData(allocator);

    if (!file_aad.empty()) {
      aad_crypto_metadata.Initialize(file_aad);
      aad_crypto_metadata.SetModule(ParquetCrypto::FOOTER);
    }
    ParquetCrypto::GenerateAdditionalAuthenticatedData(allocator,
                                                       aad_crypto_metadata);
    footer->copy = ParquetCrypto::ReadPlain(
      transport, encryption_config->GetFooterKey(), aad_crypto_metadata);
    encryption_key_hash =
      ParquetFileMetadataCache::CreateEncryptionKeyHash(*encryption_config);
  } else {
    // the footer was read in one piece above - it is decoded where it lies
    const auto footer_pos = file_size - (footer_len + 8);
    auto read_head = transport.GetReadHead(footer_pos);
    if (!read_head || !read_head->data_isset ||
        footer_pos + footer_len > read_head->GetEnd()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("The footer of \"", file_handle.GetPath(),
                              "\" was not read in one piece"));
    }
    const auto offset = footer_pos - read_head->location;
    if (!ParquetReader::MetadataCacheEnabled(context)) {
      footer->pin = read_head->ShareRange(offset, footer_len);
    }
    if (footer->pin.IsValid()) {
      footer->data = footer->pin.Ptr();
    } else {
      footer->copy = allocator.Allocate(footer_len);
      read_head->CopyTo(footer->copy.get(), offset, footer_len);
    }
    footer->size = footer_len;
  }
  if (footer->copy.IsSet()) {
    footer->data = footer->copy.get();
    footer->size = footer->copy.GetSize();
  }
  ThriftCompactReader footer_reader(footer->data, footer->size);
  ThriftRead(footer_reader, footer->arena, footer->root);

  if (footer->root.num_rows < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Failed to read Parquet file \"", file_handle.GetPath(),
              "\": has negative number of rows"));
  }
  uint64_t rows = 0;
  for (auto& row_group : footer->root.row_groups) {
    if (row_group.num_rows < 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Failed to read Parquet file \"", file_handle.GetPath(),
                "\": a row group has an invalid number of rows (",
                row_group.num_rows, ")"));
    }
    row_group.first_row = rows;
    rows += static_cast<uint64_t>(row_group.num_rows);
  }

  return std::make_shared<ParquetFileMetadataCache>(
    std::move(footer), file_handle, footer_encrypted, encryption_key_hash,
    footer_len);
}

static bool CanUseParquetMetadataStatistics(
  const std::shared_ptr<ParquetFileMetadataCache>& metadata,
  const ParquetOptions& parquet_options) {
  ParquetFileMetadataCache::EncryptionKeyHash encryption_key_hash{};
  optional_ptr<const ParquetFileMetadataCache::EncryptionKeyHash>
    encryption_key_hash_ptr;
  if (metadata->IsEncrypted() && parquet_options.encryption_config) {
    encryption_key_hash = ParquetFileMetadataCache::CreateEncryptionKeyHash(
      *parquet_options.encryption_config);
    encryption_key_hash_ptr = encryption_key_hash;
  }
  return metadata->CanUseMetadataStatistics(parquet_options.encryption_config,
                                            encryption_key_hash_ptr);
}

LogicalType ParquetReader::DeriveLogicalType(
  const SchemaElement& s_ele, const ParquetOptions& parquet_options,
  ParquetColumnSchema& schema) {
  // inner node
  if (s_ele.type == Type::FIXED_LEN_BYTE_ARRAY && !s_ele.__isset.type_length) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("FIXED_LEN_BYTE_ARRAY requires length to be set"));
  }
  if (s_ele.__isset.type_length) {
    schema.type_length = NumericCast<uint32_t>(s_ele.type_length);
  }
  schema.parquet_type = s_ele.type;
  if (s_ele.__isset.logicalType) {
    if (s_ele.logicalType.__isset.UNKNOWN) {
      return LogicalType::SQLNULL;
    } else if (s_ele.logicalType.__isset.UUID) {
      if (s_ele.type == Type::FIXED_LEN_BYTE_ARRAY) {
        return LogicalType::UUID;
      }
    } else if (s_ele.logicalType.__isset.FLOAT16) {
      if (s_ele.type == Type::FIXED_LEN_BYTE_ARRAY && s_ele.type_length == 2) {
        schema.type_info = ParquetExtraTypeInfo::FLOAT16;
        return LogicalType::FLOAT;
      }
    } else if (s_ele.logicalType.__isset.TIMESTAMP) {
      if (s_ele.logicalType.TIMESTAMP.unit.__isset.MILLIS) {
        schema.type_info = ParquetExtraTypeInfo::UNIT_MS;
      } else if (s_ele.logicalType.TIMESTAMP.unit.__isset.MICROS) {
        schema.type_info = ParquetExtraTypeInfo::UNIT_MICROS;
      } else if (s_ele.logicalType.TIMESTAMP.unit.__isset.NANOS) {
        schema.type_info = ParquetExtraTypeInfo::UNIT_NS;
      } else {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Unimplemented TIMESTAMP encoding - missing UNIT"));
      }
      if (s_ele.logicalType.TIMESTAMP.isAdjustedToUTC) {
        return LogicalType(ParquetTimestampTzLogicalType(schema.type_info));
      }
      return LogicalType(ParquetTimestampLogicalType(schema.type_info));
    } else if (s_ele.logicalType.__isset.TIME) {
      if (s_ele.logicalType.TIME.unit.__isset.MILLIS) {
        schema.type_info = ParquetExtraTypeInfo::UNIT_MS;
      } else if (s_ele.logicalType.TIME.unit.__isset.MICROS) {
        schema.type_info = ParquetExtraTypeInfo::UNIT_MICROS;
      } else if (s_ele.logicalType.TIME.unit.__isset.NANOS) {
        schema.type_info = ParquetExtraTypeInfo::UNIT_NS;
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("Unimplemented TIME encoding - missing UNIT"));
      }
      if (s_ele.logicalType.TIME.isAdjustedToUTC) {
        return LogicalType(ParquetTimeTzLogicalType(schema.type_info));
      }
      return LogicalType(ParquetTimeLogicalType(schema.type_info));
    }
  }
  if (s_ele.__isset.converted_type) {
    // Legacy NULL type, does no longer exist, but files are still around of
    // course
    if (static_cast<uint8_t>(s_ele.converted_type) == 24) {
      return LogicalTypeId::SQLNULL;
    }
    switch (s_ele.converted_type) {
      case ConvertedType::INT_8:
        if (s_ele.type == Type::INT32) {
          return LogicalType::TINYINT;
        } else {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
            ERR_MSG(
              "INT8 converted type can only be set for value of Type::INT32"));
        }
      case ConvertedType::INT_16:
        if (s_ele.type == Type::INT32) {
          return LogicalType::SMALLINT;
        } else {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
            ERR_MSG(
              "INT16 converted type can only be set for value of Type::INT32"));
        }
      case ConvertedType::INT_32:
        if (s_ele.type == Type::INT32) {
          return LogicalType::INTEGER;
        } else {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
            ERR_MSG(
              "INT32 converted type can only be set for value of Type::INT32"));
        }
      case ConvertedType::INT_64:
        if (s_ele.type == Type::INT64) {
          return LogicalType::BIGINT;
        } else {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
            ERR_MSG(
              "INT64 converted type can only be set for value of Type::INT32"));
        }
      case ConvertedType::UINT_8:
        if (s_ele.type == Type::INT32) {
          return LogicalType::UTINYINT;
        } else {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
            ERR_MSG(
              "UINT8 converted type can only be set for value of Type::INT32"));
        }
      case ConvertedType::UINT_16:
        if (s_ele.type == Type::INT32) {
          return LogicalType::USMALLINT;
        } else {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                          ERR_MSG("UINT16 converted type can only be set for "
                                  "value of Type::INT32"));
        }
      case ConvertedType::UINT_32:
        if (s_ele.type == Type::INT32) {
          return LogicalType::UINTEGER;
        } else {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                          ERR_MSG("UINT32 converted type can only be set for "
                                  "value of Type::INT32"));
        }
      case ConvertedType::UINT_64:
        if (s_ele.type == Type::INT64) {
          return LogicalType::UBIGINT;
        } else {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                          ERR_MSG("UINT64 converted type can only be set for "
                                  "value of Type::INT64"));
        }
      case ConvertedType::DATE:
        if (s_ele.type == Type::INT32) {
          return LogicalType::DATE;
        } else {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
            ERR_MSG(
              "DATE converted type can only be set for value of Type::INT32"));
        }
      case ConvertedType::TIMESTAMP_MICROS:
        schema.type_info = ParquetExtraTypeInfo::UNIT_MICROS;
        if (s_ele.type == Type::INT64) {
          return LogicalType(ParquetTimestampLogicalType(schema.type_info));
        } else {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                          ERR_MSG("TIMESTAMP converted type can only be set "
                                  "for value of Type::INT64"));
        }
      case ConvertedType::TIMESTAMP_MILLIS:
        schema.type_info = ParquetExtraTypeInfo::UNIT_MS;
        if (s_ele.type == Type::INT64) {
          return LogicalType(ParquetTimestampLogicalType(schema.type_info));
        } else {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                          ERR_MSG("TIMESTAMP converted type can only be set "
                                  "for value of Type::INT64"));
        }
      case ConvertedType::DECIMAL:
        if (!s_ele.__isset.precision || !s_ele.__isset.scale) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
            ERR_MSG("DECIMAL requires a length and scale specifier!"));
        }
        schema.type_scale = NumericCast<uint32_t>(s_ele.scale);
        if (s_ele.precision > DecimalType::MaxWidth()) {
          schema.type_info = ParquetExtraTypeInfo::DECIMAL_BYTE_ARRAY;
          return LogicalType::DOUBLE;
        }
        switch (s_ele.type) {
          case Type::BYTE_ARRAY:
          case Type::FIXED_LEN_BYTE_ARRAY:
            schema.type_info = ParquetExtraTypeInfo::DECIMAL_BYTE_ARRAY;
            break;
          case Type::INT32:
            schema.type_info = ParquetExtraTypeInfo::DECIMAL_INT32;
            break;
          case Type::INT64:
            schema.type_info = ParquetExtraTypeInfo::DECIMAL_INT64;
            break;
          default:
            THROW_SQL_ERROR(
              ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
              ERR_MSG("DECIMAL converted type can only be set for value of "
                      "Type::(FIXED_LEN_)BYTE_ARRAY/INT32/INT64"));
        }
        return LogicalType::DECIMAL(s_ele.precision, s_ele.scale);
      case ConvertedType::UTF8:
      case ConvertedType::ENUM:
        switch (s_ele.type) {
          case Type::BYTE_ARRAY:
          case Type::FIXED_LEN_BYTE_ARRAY:
            return LogicalType::VARCHAR;
          default:
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                            ERR_MSG("UTF8 converted type can only be set for "
                                    "Type::(FIXED_LEN_)BYTE_ARRAY"));
        }
      case ConvertedType::TIME_MILLIS:
        schema.type_info = ParquetExtraTypeInfo::UNIT_MS;
        if (s_ele.type == Type::INT32) {
          return LogicalType(ParquetTimeLogicalType(schema.type_info));
        } else {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                          ERR_MSG("TIME_MILLIS converted type can only be set "
                                  "for value of Type::INT32"));
        }
      case ConvertedType::TIME_MICROS:
        schema.type_info = ParquetExtraTypeInfo::UNIT_MICROS;
        if (s_ele.type == Type::INT64) {
          return LogicalType(ParquetTimeLogicalType(schema.type_info));
        } else {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                          ERR_MSG("TIME_MICROS converted type can only be set "
                                  "for value of Type::INT64"));
        }
      case ConvertedType::INTERVAL:
        return LogicalType::INTERVAL;
      case ConvertedType::JSON:
        return LogicalType::JSON();
      case ConvertedType::MAP:
      case ConvertedType::MAP_KEY_VALUE:
      case ConvertedType::LIST:
      case ConvertedType::BSON:
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("Unsupported converted type (",
                  static_cast<int32_t>(s_ele.converted_type), ")"));
    }
  } else {
    // no converted type set
    // use default type for each physical type
    switch (s_ele.type) {
      case Type::BOOLEAN:
        return LogicalType::BOOLEAN;
      case Type::INT32:
        return LogicalType::INTEGER;
      case Type::INT64:
        return LogicalType::BIGINT;
      case Type::INT96:  // always a timestamp it would seem
        schema.type_info = ParquetExtraTypeInfo::IMPALA_TIMESTAMP;
        return LogicalType(ParquetTimestampLogicalType(schema.type_info));
      case Type::FLOAT:
        return LogicalType::FLOAT;
      case Type::DOUBLE:
        return LogicalType::DOUBLE;
      case Type::BYTE_ARRAY:
      case Type::FIXED_LEN_BYTE_ARRAY:
        if (parquet_options.binary_as_string) {
          return LogicalType::VARCHAR;
        }
        return LogicalType::BLOB;
      default:
        return LogicalType::INVALID;
    }
  }
}

ParquetColumnSchema ParquetReader::ParseColumnSchema(
  const SchemaElement& s_ele, idx_t max_define, idx_t max_repeat,
  idx_t schema_index, idx_t column_index, ParquetColumnSchemaType type) {
  return ParquetColumnSchema::FromSchemaElement(s_ele, max_define, max_repeat,
                                                schema_index, column_index,
                                                type, parquet_options);
}

static std::unique_ptr<BaseStatistics> ReadColumnStatistics(
  const FileMetaData& file_meta_data, const ParquetColumnSchema& column,
  const ParquetOptions& parquet_options) {
  std::unique_ptr<BaseStatistics> column_stats;

  for (idx_t row_group_idx = 0;
       row_group_idx < file_meta_data.row_groups.size(); row_group_idx++) {
    auto& row_group = file_meta_data.row_groups[row_group_idx];
    auto chunk_stats = column.Stats(row_group, row_group_idx, parquet_options);
    if (!chunk_stats) {
      return nullptr;
    }
    if (!column_stats) {
      column_stats = std::move(chunk_stats);
    } else {
      column_stats->Merge(*chunk_stats);
    }
  }
  return column_stats;
}

static std::unique_ptr<BaseStatistics> ReadStatisticsInternal(
  const FileMetaData& file_meta_data, const ParquetColumnSchema& root_schema,
  const ParquetOptions& parquet_options, const idx_t& file_col_idx) {
  return ReadColumnStatistics(
    file_meta_data, root_schema.children[file_col_idx], parquet_options);
}

std::unique_ptr<BaseStatistics> ParquetReader::ReadStatistics(
  idx_t file_col_idx) {
  if (!can_use_metadata_statistics || file_col_idx >= columns.size()) {
    return nullptr;
  }
  return ReadStatisticsInternal(*GetFileMetadata(), *root_schema,
                                parquet_options, file_col_idx);
}

std::unique_ptr<BaseStatistics> ParquetReader::ReadVirtualColumnStatistics(
  const ParquetOptions& parquet_options,
  const std::shared_ptr<ParquetFileMetadataCache>& metadata,
  column_t virtual_column_id) {
  if (virtual_column_id != MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER ||
      !metadata ||
      !CanUseParquetMetadataStatistics(metadata, parquet_options)) {
    return nullptr;
  }
  // the row numbers of every row group follow on from those of the row groups
  // before it
  return ReadColumnStatistics(
    *metadata->metadata, ParquetColumnSchema::FileRowNumber(), parquet_options);
}

static bool IsFullyShredded(const BaseStatistics& variant_stats,
                            const ColumnIndex& column_index) {
  D_ASSERT(column_index.IsPushdownExtract());
  return VariantStats::IsShredded(variant_stats, column_index);
}

optional_ptr<const BaseStatistics> ParquetReader::GetVariantStats(
  const ParquetColumnSchema& schema) const {
  D_ASSERT(schema.schema_type == ParquetColumnSchemaType::VARIANT);
  D_ASSERT(schema.schema_index.IsValid());
  const auto cache_key = schema.schema_index.GetIndex();

  {
    const absl::MutexLock guard(variant_stats_lock);
    auto entry = variant_stats_cache.find(cache_key);
    if (entry != variant_stats_cache.end()) {
      D_ASSERT(entry->second);
      return *entry->second;
    }
  }

  auto variant_stats =
    ReadColumnStatistics(*GetFileMetadata(), schema, parquet_options);
  if (!variant_stats) {
    return nullptr;
  }

  const absl::MutexLock guard(variant_stats_lock);
  auto res = variant_stats_cache.emplace(cache_key, std::move(variant_stats));
  return *res.first->second;
}

static ColumnIndex CreateVariantTypedValuePushdown(
  const ParquetColumnSchema& schema, const ColumnIndex& column_id) {
  D_ASSERT(schema.name == "typed_value");
  std::reference_wrapper<const ParquetColumnSchema> typed_value(schema);

  std::reference_wrapper<const ColumnIndex> path_iter(column_id);
  ColumnIndex result_index(0);
  result_index.SetType(schema.type);
  std::reference_wrapper<ColumnIndex> result(result_index);
  while (path_iter.get().HasChildren()) {
    auto& child = path_iter.get().GetChildIndexes()[0];
    auto& field_name = child.GetFieldName();
    auto child_column_index = typed_value.get().GetChildIndexByName(field_name);
    if (!child_column_index.IsValid()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Can't locate the child by name '", field_name,
                              "' in the VARIANT column"));
    }
    auto& child_column =
      typed_value.get().GetChildByIndex(child_column_index.GetIndex());
    if (!StructType::IsStruct(child_column.type)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Extracted field for '", field_name,
                "' from 'typed_value', is not a struct (received: ",
                child_column.type.ToString(), ")"));
    }
    auto typed_value_index = child_column.GetChildIndexByName("typed_value");
    if (!typed_value_index.IsValid()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Can't find 'typed_value' inside type ",
                              child_column.type.ToString()));
    }
    auto& typed_value_column =
      child_column.GetChildByIndex(typed_value_index.GetIndex());

    //! <field_name>
    ColumnIndex index(child_column_index.GetIndex());
    index.SetType(child_column.type);
    result.get().AddChildIndex(std::move(index));
    result.get().SetPushdownExtract();
    result = result.get().GetChildIndexesMutable()[0];

    //! <field_name>.typed_value
    ColumnIndex nested_typed_value(typed_value_index.GetIndex());
    nested_typed_value.SetType(child.GetType());
    result.get().AddChildIndex(std::move(nested_typed_value));
    result.get().SetPushdownExtract();
    result = result.get().GetChildIndexesMutable()[0];

    typed_value = typed_value_column;
    path_iter = child;
  }
  result_index.SetPushdownExtract();
  return result_index;
}

std::unique_ptr<ColumnReader> ParquetReader::CreateReaderRecursive(
  ClientContext& context, const ColumnIndex& column_id,
  const ParquetColumnSchema& schema) const {
  auto& indexes = column_id.GetChildIndexes();

  switch (schema.schema_type) {
    case ParquetColumnSchemaType::FILE_ROW_NUMBER:
      return std::make_unique<RowNumberColumnReader>(*this, schema);
    case ParquetColumnSchemaType::FILE_ROW_GROUP_NUMBER:
      return std::make_unique<RowGroupColumnReader>(*this, schema);
    case ParquetColumnSchemaType::GEOMETRY:
      return GeometryColumnReader::Create(
        context, schema,
        CreateReaderRecursive(context, ColumnIndex(0), schema.children[0]));
    case ParquetColumnSchemaType::REPAIRED_TEXT:
      return ColumnReader::CreateReader(*this, schema);
    case ParquetColumnSchemaType::COLUMN: {
      if (schema.children.empty()) {
        // leaf reader
        return ColumnReader::CreateReader(*this, schema);
      }
      std::vector<std::unique_ptr<ColumnReader>> children;
      children.resize(schema.children.size());

      if (indexes.empty()) {
        for (idx_t child_index = 0; child_index < schema.children.size();
             child_index++) {
          children[child_index] = CreateReaderRecursive(
            context, ColumnIndex(child_index), schema.children[child_index]);
        }
      } else {
        for (const auto& index : indexes) {
          auto child_index = index.GetPrimaryIndex();
          children[child_index] =
            CreateReaderRecursive(context, index, schema.children[child_index]);
        }
      }
      switch (schema.type.id()) {
        case LogicalTypeId::LIST:
        case LogicalTypeId::MAP:
          D_ASSERT(children.size() == 1);
          return std::make_unique<ListColumnReader>(*this, schema,
                                                    std::move(children[0]));
        case LogicalTypeId::STRUCT:
        case LogicalTypeId::TUPLE: {
          if (column_id.IsPushdownExtract()) {
            auto& child = indexes[0];
            auto child_index = child.GetPrimaryIndex();
            auto column_reader = std::move(children[child_index]);
            auto& child_type = column_reader->Type();
            if (!child.HasChildren() && child_type != child.GetType()) {
              auto input =
                std::make_unique<BoundReferenceExpression>(child_type, 0ULL);
              auto cast_expression = BoundCastExpression::AddCastToType(
                context, std::move(input), child.GetType());
              auto expr_schema = std::make_unique<ParquetColumnSchema>(
                ParquetColumnSchema::FromParentSchema(
                  column_reader->Schema(), cast_expression->GetReturnType(),
                  ParquetColumnSchemaType::EXPRESSION));

              std::vector<std::unique_ptr<ColumnReader>> expression_children;
              expression_children.push_back(std::move(column_reader));
              auto expr_reader = std::make_unique<ExpressionColumnReader>(
                context, std::move(expression_children),
                std::move(cast_expression), std::move(expr_schema));
              return std::move(expr_reader);
            }
            return column_reader;
          }
          return std::make_unique<StructColumnReader>(*this, schema,
                                                      std::move(children));
        }
        default:
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("Unsupported schema type for schema with children"));
      }
    }
    case ParquetColumnSchemaType::VARIANT: {
      if (schema.children.size() < 2) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("VARIANT schema type used for a non-variant type column"));
      }
      std::vector<std::unique_ptr<ColumnReader>> children;
      children.resize(schema.children.size());
      if (schema.children.size() == 3 && column_id.IsPushdownExtract()) {
        //! VARIANT is shredded - it has a 'typed_value' column
        auto& typed_value_schema = schema.children[2];
        D_ASSERT(typed_value_schema.name == "typed_value");
        auto variant_stats = GetVariantStats(schema);

        if (variant_stats && IsFullyShredded(*variant_stats, column_id)) {
          //! This field is present in 'typed_value' across all rowgroups
          //! So we can directly push a struct extract into 'typed_value' and
          //! ignore 'value'+'metadata'
          auto typed_value_index =
            CreateVariantTypedValuePushdown(typed_value_schema, column_id);
          return CreateReaderRecursive(context, typed_value_index,
                                       typed_value_schema);
        }
      }
      for (idx_t child_index = 0; child_index < schema.children.size();
           child_index++) {
        children[child_index] = CreateReaderRecursive(
          context, ColumnIndex(child_index), schema.children[child_index]);
      }
      // Create the VariantColumnReader with the column index, so we can perform
      // the extract at Read
      auto column_reader = std::make_unique<VariantColumnReader>(
        context, *this, schema, std::move(children), column_id);

      if (!column_id.IsPushdownExtract() ||
          column_id.GetScanType().id() == LogicalTypeId::VARIANT) {
        return std::move(column_reader);
      }
      const auto& scan_type = column_id.GetScanType();
      auto input = std::make_unique<BoundReferenceExpression>(
        LogicalType::VARIANT(), 0ULL);
      auto cast_expression = BoundCastExpression::AddCastToType(
        context, std::move(input), scan_type);
      auto expr_schema = std::make_unique<ParquetColumnSchema>(
        ParquetColumnSchema::FromParentSchema(
          column_reader->Schema(), cast_expression->GetReturnType(),
          ParquetColumnSchemaType::EXPRESSION));
      std::vector<std::unique_ptr<ColumnReader>> child_readers;
      child_readers.push_back(std::move(column_reader));
      return std::make_unique<ExpressionColumnReader>(
        context, std::move(child_readers), std::move(cast_expression),
        std::move(expr_schema));
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unsupported ParquetColumnSchemaType"));
  }
}

static LogicalType GeoTypeOf(LogicalTypeId id, std::string_view crs,
                             const FileMetaData& file) {
  if (std::string_view key = crs; absl::ConsumePrefix(&key, "projjson:")) {
    const auto entry = absl::c_find_if(
      file.key_value_metadata,
      [&](const auto& candidate) { return candidate.key == key; });
    if (entry != file.key_value_metadata.end()) {
      crs = entry->value;
    }
  }
  const auto system = CoordinateReferenceSystem::Identify(crs);
  return system ? GeoType::WithCRS(id, *system) : LogicalType{id};
}

static std::optional<std::string_view> NamedCrs(const SchemaElement& element) {
  const auto named = [](const auto& type) {
    return type.__isset.crs ? std::optional<std::string_view>{type.crs}
                            : std::nullopt;
  };
  return element.logicalType.__isset.GEOGRAPHY
           ? named(element.logicalType.GEOGRAPHY)
           : named(element.logicalType.GEOMETRY);
}

static LogicalType GeoTypeOf(const SchemaElement& element,
                             const FileMetaData& file) {
  if (element.type != Type::BYTE_ARRAY || !element.__isset.logicalType) {
    return LogicalType::INVALID;
  }
  const auto id = [&] {
    if (element.logicalType.__isset.GEOGRAPHY) {
      return LogicalTypeId::GEOGRAPHY;
    }
    return element.logicalType.__isset.GEOMETRY ? LogicalTypeId::GEOMETRY
                                                : LogicalTypeId::INVALID;
  }();
  if (id == LogicalTypeId::INVALID) {
    return id;
  }
  return GeoTypeOf(
    id, NamedCrs(element).value_or(CoordinateReferenceSystem::kDefaultInFiles),
    file);
}

static ParquetColumnSchema GeometrySchema(ParquetColumnSchema stored,
                                          const LogicalType& type,
                                          GeometryType encoding,
                                          const FileMetaData& file) {
  if (encoding == GeometryType::INVALID) {
    stored.type = LogicalType::BLOB;
    stored.schema_type = ParquetColumnSchemaType::COLUMN;
  }
  const auto* first = &stored;
  while (!first->children.empty()) {
    first = &first->children[0];
  }
  const auto name = stored.name;
  const auto max_define = stored.max_define;
  const auto max_repeat = stored.max_repeat;
  const auto schema_index = stored.schema_index.GetIndex();
  const auto parent_schema_index = stored.parent_schema_index;
  const auto column_index = first->column_index;
  std::vector<ParquetColumnSchema> children;
  children.push_back(std::move(stored));
  auto schema = ParquetColumnSchema::FromChildSchemas(
    name, type, max_define, max_repeat, schema_index, column_index,
    std::move(children), ParquetColumnSchemaType::GEOMETRY);
  schema.parent_schema_index = parent_schema_index;
  schema.encoding = encoding;
  const std::string_view writer = file.created_by;
  schema.boxes_cover_arcs =
    writer.starts_with("SereneDB ") || writer.starts_with("DuckDB ");
  return schema;
}

static void CheckStoredShapes(const ParquetColumnSchema& column,
                              GeometryType encoding) {
  const auto lists = irs::geo::ListsOf(encoding);
  if (absl::c_none_of(
        magic_enum::enum_values<VertexType>(), [&](VertexType vertex) {
          return column.type ==
                 irs::geo::ShapeType({.lists = lists, .vertex = vertex});
        })) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Geoparquet column '", column.name, "' is not encoded as ",
              absl::AsciiStrToLower(magic_enum::enum_name(encoding)),
              ", its type is ", column.type.ToString()));
  }
}

static void DescribeGeometries(const GeoParquetFileMetadata& geo,
                               const FileMetaData& file,
                               std::vector<ParquetColumnSchema>& columns) {
  irs::containers::FlatHashMap<std::string_view, std::vector<idx_t>> boxed;
  for (idx_t i = 0; i != columns.size(); ++i) {
    auto& column = columns[i];
    const auto* described = geo.Find(column.name);
    if (!described) {
      continue;
    }
    const auto id = described->model == GeometryModel::SPHERE
                      ? LogicalTypeId::GEOGRAPHY
                      : LogicalTypeId::GEOMETRY;
    if (column.schema_type == ParquetColumnSchemaType::GEOMETRY) {
      if (!NamedCrs(file.schema[column.schema_index.GetIndex()])) {
        column.type = GeoTypeOf(column.type.id(), described->crs, file);
      }
    } else if (described->encoding != GeometryType::INVALID) {
      CheckStoredShapes(column, described->encoding);
      column =
        GeometrySchema(std::move(column), GeoTypeOf(id, described->crs, file),
                       described->encoding, file);
    } else if (column.children.empty() &&
               file.schema[column.schema_index.GetIndex()].type ==
                 Type::BYTE_ARRAY) {
      column =
        GeometrySchema(std::move(column), GeoTypeOf(id, described->crs, file),
                       GeometryType::INVALID, file);
    } else {
      continue;
    }
    if (!described->box_column.empty() &&
        column.type.id() == LogicalTypeId::GEOMETRY) {
      boxed[described->box_column].push_back(i);
    }
  }
  for (idx_t i = 0; !boxed.empty() && i != columns.size(); ++i) {
    const auto* geometries = irs::FindIn(boxed, columns[i].name);
    if (!geometries) {
      continue;
    }
    std::vector<ParquetColumnSchema> sides;
    sides.reserve(4);
    for (const std::string side : {"xmin", "ymin", "xmax", "ymax"}) {
      const auto index = columns[i].GetChildIndexByName(side);
      if (!index.IsValid()) {
        break;
      }
      const auto& stored = columns[i].children[index.GetIndex()];
      if (stored.type != LogicalType::DOUBLE &&
          stored.type != LogicalType::FLOAT) {
        break;
      }
      sides.push_back(stored);
    }
    for (const auto geometry : *geometries) {
      if (sides.size() == 4) {
        columns[geometry].children.append_range(sides);
      }
    }
  }
}

static bool IsVariantBinaryColumn(const ParquetColumnSchema& schema) {
  const auto is_binary = schema.type.id() == LogicalTypeId::BLOB ||
                         schema.type.id() == LogicalTypeId::VARCHAR;
  return schema.children.empty() && is_binary &&
         schema.parquet_type == duckdb_parquet::Type::BYTE_ARRAY;
}

static bool HasNonBinaryShreddedValue(const ParquetColumnSchema& typed_value) {
  if (typed_value.type.id() != LogicalTypeId::STRUCT &&
      typed_value.type.id() != LogicalTypeId::LIST) {
    return false;
  }
  return absl::c_any_of(typed_value.children, [](const auto& group) {
    return absl::c_any_of(group.children, [](const auto& child) {
      return child.name == "value" ? !IsVariantBinaryColumn(child)
                                   : child.name == "typed_value" &&
                                       HasNonBinaryShreddedValue(child);
    });
  });
}

static void ValidateVariantColumn(
  const std::string& file, std::string_view column,
  const std::vector<ParquetColumnSchema>& children) {
  if (children.size() < 2) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Failed to read Parquet file \"", file, "\": VARIANT column \"",
              column, "\" must have a 'metadata' and a 'value' column"));
  }
  for (const auto& child : children) {
    if (child.name == "metadata" || child.name == "value") {
      if (!IsVariantBinaryColumn(child)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("Failed to read Parquet file \"", file, "\": the '",
                  child.name, "' column of VARIANT column \"", column,
                  "\" must be a binary BYTE_ARRAY column"));
      }
    } else if (HasNonBinaryShreddedValue(child)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG(
          "Failed to read Parquet file \"", file,
          "\": the 'value' column of a shredded field of VARIANT column \"",
          column, "\" must be a binary BYTE_ARRAY column"));
    }
  }
}

ParquetColumnSchema ParquetReader::ParseSchemaRecursive(
  idx_t depth, idx_t max_define, idx_t max_repeat, idx_t& next_schema_idx,
  idx_t& next_file_idx, ClientContext& context) {
  StackDepth::Check();
  auto file_meta_data = GetFileMetadata();
  D_ASSERT(file_meta_data);
  if (next_schema_idx >= file_meta_data->schema.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Malformed Parquet schema in file \"", file.path,
                            "\": invalid schema index ", next_schema_idx));
  }
  auto& s_ele = file_meta_data->schema[next_schema_idx];
  auto this_idx = next_schema_idx;

  auto repetition_type = FieldRepetitionType::REQUIRED;
  if (s_ele.__isset.repetition_type && this_idx > 0) {
    repetition_type = s_ele.repetition_type;
  }
  if (repetition_type != FieldRepetitionType::REQUIRED) {
    max_define++;
  }
  if (repetition_type == FieldRepetitionType::REPEATED) {
    max_repeat++;
  }

  // Determine if this is an inner node
  // According to Parquet spec: nodes without 'type' set are inner nodes
  // (groups) For backwards compatibility with non-standard files, also check
  // the old condition
  bool is_inner_node = !s_ele.__isset.type ||
                       (s_ele.__isset.num_children && s_ele.num_children > 0);

  if (is_inner_node && s_ele.__isset.type) {
    // This case handles non-standard files where both type and num_children are
    // set Prioritize num_children if set and > 0
    is_inner_node = s_ele.__isset.num_children && s_ele.num_children > 0;
  }

  if (is_inner_node) {  // inner node
    std::vector<ParquetColumnSchema> child_schemas;

    idx_t c_idx = 0;
    idx_t num_children = 0;
    if (s_ele.__isset.num_children &&
        !TryCast::Operation(s_ele.num_children, num_children)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Failed to read Parquet file \"", file.path,
                "\": schema element has negative number of children"));
    }
    while (c_idx < num_children) {
      next_schema_idx++;

      auto child_schema =
        ParseSchemaRecursive(depth + 1, max_define, max_repeat, next_schema_idx,
                             next_file_idx, context);
      child_schemas.push_back(std::move(child_schema));
      c_idx++;
    }
    QueryResult::DeduplicateNames(
      child_schemas.size(),
      [&](idx_t i) -> const std::string& { return child_schemas[i].name; },
      [&](idx_t i, std::string&& name) {
        child_schemas[i].name = std::move(name);
      },
      [](idx_t) { return true; }, "_");

    bool is_repeated = repetition_type == FieldRepetitionType::REPEATED;
    const bool is_list = s_ele.__isset.converted_type &&
                         s_ele.converted_type == ConvertedType::LIST;
    const bool is_map = s_ele.__isset.converted_type &&
                        s_ele.converted_type == ConvertedType::MAP;
    bool is_map_kv = s_ele.__isset.converted_type &&
                     s_ele.converted_type == ConvertedType::MAP_KEY_VALUE;
    const bool is_variant =
      s_ele.__isset.logicalType && s_ele.logicalType.__isset.VARIANT == true;

    if (!is_map_kv && this_idx > 0) {
      // check if the parent node of this is a map
      auto& p_ele = file_meta_data->schema[this_idx - 1];
      bool parent_is_map = p_ele.__isset.converted_type &&
                           p_ele.converted_type == ConvertedType::MAP;
      bool parent_has_children =
        p_ele.__isset.num_children && p_ele.num_children == 1;
      is_map_kv = parent_is_map && parent_has_children;
    }

    if (is_map_kv) {
      if (child_schemas.size() != 2) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                        ERR_MSG("MAP_KEY_VALUE requires two children"));
      }
      if (!is_repeated) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                        ERR_MSG("MAP_KEY_VALUE needs to be repeated"));
      }
      auto result_type =
        LogicalType::MAP(child_schemas[0].type, child_schemas[1].type);
      std::vector<ParquetColumnSchema> map_children;
      map_children.emplace_back(ParquetColumnSchema::FromChildSchemas(
        s_ele.name, ListType::GetChildType(result_type), max_define - 1,
        max_repeat - 1, this_idx, next_file_idx, std::move(child_schemas)));
      return ParquetColumnSchema::FromChildSchemas(
        s_ele.name, result_type, max_define, max_repeat, this_idx,
        next_file_idx, std::move(map_children));
    }
    ParquetColumnSchema result;
    if (child_schemas.size() > 1 || (!is_list && !is_map && !is_repeated)) {
      child_list_t<LogicalType> struct_types;
      struct_types.reserve(child_schemas.size());
      for (auto& child_schema : child_schemas) {
        struct_types.emplace_back(child_schema.name, child_schema.type);
      }

      LogicalType result_type;
      if (is_variant) {
        ValidateVariantColumn(file.path, s_ele.name, child_schemas);
        result_type = LogicalType::VARIANT();
      } else {
        result_type = LogicalType::STRUCT(std::move(struct_types));
      }
      ParquetColumnSchemaType schema_type = is_variant
                                              ? ParquetColumnSchemaType::VARIANT
                                              : ParquetColumnSchemaType::COLUMN;
      result = ParquetColumnSchema::FromChildSchemas(
        s_ele.name, result_type, max_define, max_repeat, this_idx,
        next_file_idx, std::move(child_schemas), schema_type);
    } else if (child_schemas.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Failed to read Parquet file \"", file.path,
                              "\": schema element has no children"));
    } else {
      // if we have a struct with only a single type, pull up
      result = std::move(child_schemas[0]);
      result.name = s_ele.name;
    }
    if (is_repeated) {
      auto list_type = LogicalType::LIST(result.type);
      std::vector<ParquetColumnSchema> list_child = {std::move(result)};
      result = ParquetColumnSchema::FromChildSchemas(
        s_ele.name, list_type, max_define, max_repeat, this_idx, next_file_idx,
        std::move(list_child));
    }
    result.parent_schema_index = this_idx;
    return result;
  } else {  // leaf node
    if (!s_ele.__isset.type) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                      ERR_MSG("Node '", s_ele.name,
                              "' has neither num_children nor type set - this "
                              "violates the Parquet spec (corrupted file)"));
    }
    auto result = ParseColumnSchema(s_ele, max_define, max_repeat, this_idx,
                                    next_file_idx++);
    if (const auto type = GeoTypeOf(s_ele, *file_meta_data);
        GeoType::IsGeo(type)) {
      result = GeometrySchema(std::move(result), type, GeometryType::INVALID,
                              *file_meta_data);
    }
    if (s_ele.repetition_type == FieldRepetitionType::REPEATED) {
      auto list_type = LogicalType::LIST(result.type);
      std::vector<ParquetColumnSchema> list_child = {std::move(result)};
      return ParquetColumnSchema::FromChildSchemas(
        s_ele.name, list_type, max_define, max_repeat, this_idx, next_file_idx,
        std::move(list_child));
    }

    return result;
  }
}

static ParquetColumnSchema FileRowNumberSchema() {
  return ParquetColumnSchema::FileRowNumber();
}

static ParquetColumnSchema FileRowGroupNumberSchema() {
  return ParquetColumnSchema::FileRowGroupNumber();
}

std::unique_ptr<ParquetColumnSchema> ParquetReader::ParseSchema(
  ClientContext& context) {
  auto file_meta_data = GetFileMetadata();
  idx_t next_schema_idx = 0;
  idx_t next_file_idx = 0;

  if (file_meta_data->schema.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Failed to read Parquet file \"", file.path,
                            "\": no schema elements found"));
  }
  if (file_meta_data->schema[0].num_children == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Failed to read Parquet file \"", file.path,
                            "\": root schema element has no children"));
  }
  auto root =
    ParseSchemaRecursive(0, 0, 0, next_schema_idx, next_file_idx, context);
  if (!StructType::IsStruct(root.type)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Failed to read Parquet file \"", file.path,
              "\": Root element of Parquet file must be a struct"));
  }
  D_ASSERT(next_schema_idx == file_meta_data->schema.size() - 1);
  if (!file_meta_data->row_groups.empty() &&
      next_file_idx != file_meta_data->row_groups[0].columns.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Failed to read Parquet file \"", file.path,
                            "\": row group does not have enough columns"));
  }
  if (const auto* geo = metadata->GeoMetadata(context)) {
    DescribeGeometries(*geo, *file_meta_data, root.children);
  }
  return std::make_unique<ParquetColumnSchema>(std::move(root));
}

MultiFileColumnDefinition ParquetReader::ParseColumnDefinition(
  const FileMetaData& file_meta_data, ParquetColumnSchema& element) {
  MultiFileColumnDefinition result(element.name, element.type);
  if (element.schema_type == ParquetColumnSchemaType::FILE_ROW_NUMBER) {
    result.identifier = Value::INTEGER(MultiFileReader::ORDINAL_FIELD_ID);
    return result;
  }
  D_ASSERT(element.schema_index.IsValid());
  auto& column_schema = file_meta_data.schema[element.schema_index.GetIndex()];

  if (column_schema.__isset.field_id) {
    result.identifier = Value::INTEGER(column_schema.field_id);
  } else if (element.parent_schema_index.IsValid()) {
    auto& parent_column_schema =
      file_meta_data.schema[element.parent_schema_index.GetIndex()];
    if (parent_column_schema.__isset.field_id) {
      result.identifier = Value::INTEGER(parent_column_schema.field_id);
    }
  }
  // A GEOMETRY column is a leaf at the logical level - it only wraps an inner
  // BLOB child internally so that the reader can validate/transform the WKB.
  // Exposing that child here would make the column definition diverge from the
  // (childless) global GEOMETRY column, breaking trivial column mapping and
  // disabling row group pruning for spatial predicates. Treat it as a leaf.
  if (element.schema_type != ParquetColumnSchemaType::GEOMETRY) {
    irs::containers::ReserveMore(result.children, element.children.size());
    for (auto& child : element.children) {
      result.children.push_back(ParseColumnDefinition(file_meta_data, child));
    }
  }
  return result;
}

void ParquetReader::InitializeSchema(ClientContext& context) {
  auto file_meta_data = GetFileMetadata();

  if (file_meta_data->__isset.encryption_algorithm) {
    if (file_meta_data->encryption_algorithm.__isset.AES_GCM_CTR_V1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("File '", GetFileName(),
                              "' is encrypted with AES_GCM_CTR_V1, but only "
                              "AES_GCM_V1 is supported"));
    }
  }
  // check if we like this schema
  if (file_meta_data->schema.size() < 2) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Failed to read Parquet file '", GetFileName(),
              "': Need at least one non-root column in the file"));
  }
  root_schema = ParseSchema(context);
  irs::containers::ReserveMore(columns, root_schema->children.size());
  for (auto& element : root_schema->children) {
    columns.push_back(ParseColumnDefinition(*file_meta_data, element));
  }
}

void ParquetReader::AddVirtualColumn(column_t virtual_column_id) {
  if (virtual_column_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) {
    root_schema->children.push_back(FileRowNumberSchema());
  } else if (virtual_column_id ==
             ParquetReader::COLUMN_IDENTIFIER_FILE_ROW_GROUP_NUMBER) {
    root_schema->children.push_back(FileRowGroupNumberSchema());
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Unsupported virtual column id ", virtual_column_id,
                            " for parquet reader"));
  }
}

ParquetOptions::ParquetOptions(ClientContext& context) {
  sdb::ConnectionContext::Get(context).TryGetCurrentSetting("binary_as_string",
                                                            binary_as_string);
}

ParquetReader::ParquetReader(
  ClientContext& context_p, OpenFileInfo file_p,
  ParquetOptions parquet_options_p,
  std::shared_ptr<ParquetFileMetadataCache> metadata_p,
  irs::containers::FlatHashMap<idx_t, ParquetReaderProjectionExpression>
    projection_expressions_p)
  : BaseFileReader(std::move(file_p)),
    fs(CachingFileSystem::Get(context_p)),
    allocator(BufferAllocator::Get(context_p)),
    parquet_options(std::move(parquet_options_p)),
    projection_expressions(std::move(projection_expressions_p)) {
  auto flags = FileFlags::FILE_FLAGS_READ;
  if (!FileSystem::IsRemoteFile(file.path)) {
    flags |= FileFlags::FILE_FLAGS_PARALLEL_ACCESS;
  }
  file_handle = fs.OpenFile(context_p, file, flags);
  if (!file_handle->CanSeek()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(
        "Reading parquet files from a FIFO stream is not supported and cannot "
        "be efficiently supported since metadata is located at the end of the "
        "file. Write the stream to disk first and read from there instead."));
  }
  // read the extended file open info (if any)
  optional_idx footer_size;
  if (file.extended_info) {
    auto& extended_info = *file.extended_info;
    std::string encryption_key;
    if (extended_info.TryGetOption("encryption_key", encryption_key)) {
      parquet_options.encryption_config =
        std::make_shared<ParquetEncryptionConfig>(std::move(encryption_key));
    }
    idx_t footer_size_option;
    if (extended_info.TryGetOption("footer_size", footer_size_option)) {
      footer_size = footer_size_option;
    }
  }

  // If metadata cached is disabled
  // or if this file has cached metadata
  // or if the cached version already expired
  if (!metadata_p) {
    if (!MetadataCacheEnabled(context_p)) {
      metadata = LoadMetadata(context_p, allocator, *file_handle,
                              parquet_options.encryption_config, footer_size);
    } else {
      const auto& shared = irs::Runtime::Get().Objects();
      metadata = GlobalObjectCache::Get().Get<ParquetFileMetadataCache>(
        shared, file.path);
      if (!metadata || !metadata->IsValid(*file_handle)) {
        metadata = LoadMetadata(context_p, BufferAllocator::Get(), *file_handle,
                                parquet_options.encryption_config, footer_size);
        GlobalObjectCache::Get().Put(shared, file.path, metadata);
      }
    }
  } else {
    metadata = std::move(metadata_p);
  }
  can_use_metadata_statistics =
    CanUseParquetMetadataStatistics(metadata, parquet_options);
  if (metadata->IsEncrypted()) {
    if (!parquet_options.encryption_config) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("File '", file_handle->GetPath(),
                "' is encrypted, but 'encryption_config' was not set"));
    }
    if (!can_use_metadata_statistics) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION),
                      ERR_MSG("Computed AES tag differs from read AES tag, are "
                              "you using the right key?"));
    }
  } else if (parquet_options.encryption_config) {
    if (GetFileMetadata()->__isset.encryption_algorithm) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("File '", file_handle->GetPath(),
                              "' has encrypted columns and an unencrypted "
                              "footer, which is not supported"));
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("File '", file_handle->GetPath(),
              "' is not encrypted, but 'encryption_config' was set"));
  }
  interval_bloom_filter_version =
    ParquetStatisticsUtils::GetIntervalBloomFilterVersion(*GetFileMetadata());
  InitializeSchema(context_p);
  // Length-pushdown rewrites these columns to BIGINT, update the local schema
  for (const auto& [idx, expr] : projection_expressions) {
    if (idx < columns.size()) {
      columns[idx].type = expr.return_type;
    }
    if (idx < root_schema->children.size()) {
      root_schema->children[idx].type = expr.return_type;
    }
  }
}

bool ParquetReader::MetadataCacheEnabled(ClientContext& context) {
  bool metadata_cache = false;
  sdb::ConnectionContext::Get(context).TryGetCurrentSetting(
    "parquet_metadata_cache", metadata_cache);
  return metadata_cache;
}

std::shared_ptr<ParquetFileMetadataCache> ParquetReader::GetMetadataCacheEntry(
  ClientContext& context, const OpenFileInfo& file) {
  return GlobalObjectCache::Get().Get<ParquetFileMetadataCache>(
    irs::Runtime::Get().Objects(), file.path);
}

ParquetReader::ParquetReader(
  ClientContext& context_p, ParquetOptions parquet_options_p,
  std::shared_ptr<ParquetFileMetadataCache> metadata_p)
  : BaseFileReader(std::string()),
    fs(CachingFileSystem::Get(context_p)),
    allocator(BufferAllocator::Get(context_p)),
    metadata(std::move(metadata_p)),
    parquet_options(std::move(parquet_options_p)),
    rows_read(0) {
  can_use_metadata_statistics =
    CanUseParquetMetadataStatistics(metadata, parquet_options);
  interval_bloom_filter_version =
    ParquetStatisticsUtils::GetIntervalBloomFilterVersion(*GetFileMetadata());
  InitializeSchema(context_p);
}

const FileMetaData* ParquetReader::GetFileMetadata() const {
  D_ASSERT(metadata);
  D_ASSERT(metadata->metadata);
  return metadata->metadata;
}

AllocatedData ParquetReader::ReadEncrypted(
  ThriftFileTransport& transport, CryptoMetaData& aad_crypto_metadata) const {
  ParquetCrypto::GenerateAdditionalAuthenticatedData(allocator,
                                                     aad_crypto_metadata);
  return ParquetCrypto::ReadPlain(
    transport, parquet_options.encryption_config->GetFooterKey(),
    aad_crypto_metadata);
}

uint32_t ParquetReader::ReadDataEncrypted(
  ThriftFileTransport& transport, const data_ptr_t buffer,
  const uint32_t buffer_size, CryptoMetaData& aad_crypto_metadata) const {
  ParquetCrypto::GenerateAdditionalAuthenticatedData(allocator,
                                                     aad_crypto_metadata);
  return ParquetCrypto::ReadData(
    transport, buffer, buffer_size,
    parquet_options.encryption_config->GetFooterKey(), aad_crypto_metadata);
}

const ParquetRowGroup& ParquetReader::GetGroup(ParquetReaderScanState& state) {
  auto file_meta_data = GetFileMetadata();
  D_ASSERT(state.group_index < file_meta_data->row_groups.size());
  return file_meta_data->row_groups[state.group_index];
}

uint64_t ParquetReader::GetGroupCompressedSize(ParquetReaderScanState& state) {
  const auto& group = GetGroup(state);
  int64_t total_compressed_size =
    group.__isset.total_compressed_size ? group.total_compressed_size : 0;

  idx_t calc_compressed_size = 0;

  // If the global total_compressed_size is not set, we can still calculate it
  if (group.total_compressed_size == 0) {
    for (auto& column_chunk : group.columns) {
      calc_compressed_size += column_chunk.meta_data.total_compressed_size;
    }
  }

  if (total_compressed_size != 0 && calc_compressed_size != 0 &&
      (idx_t)total_compressed_size != calc_compressed_size) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("Failed to read file \"", GetFileName(),
                            "\": mismatch between calculated compressed size "
                            "and reported compressed size"));
  }

  return total_compressed_size ? total_compressed_size : calc_compressed_size;
}

uint64_t ParquetReader::GetGroupSpan(ParquetReaderScanState& state) {
  auto& group = GetGroup(state);
  idx_t min_offset = std::numeric_limits<idx_t>::max();
  idx_t max_offset = std::numeric_limits<idx_t>::min();

  for (auto& column_chunk : group.columns) {
    // Set the min offset
    idx_t current_min_offset = std::numeric_limits<idx_t>::max();
    if (column_chunk.meta_data.__isset.dictionary_page_offset) {
      current_min_offset = std::min<idx_t>(
        current_min_offset, column_chunk.meta_data.dictionary_page_offset);
    }
    if (column_chunk.meta_data.__isset.index_page_offset) {
      current_min_offset = std::min<idx_t>(
        current_min_offset, column_chunk.meta_data.index_page_offset);
    }
    current_min_offset = std::min<idx_t>(
      current_min_offset, column_chunk.meta_data.data_page_offset);
    min_offset = std::min<idx_t>(current_min_offset, min_offset);
    max_offset =
      std::max<idx_t>(max_offset, column_chunk.meta_data.total_compressed_size +
                                    current_min_offset);
  }

  return max_offset - min_offset;
}

idx_t ParquetReader::GetGroupOffset(ParquetReaderScanState& state) {
  auto& group = GetGroup(state);
  idx_t min_offset = std::numeric_limits<idx_t>::max();

  for (auto& column_chunk : group.columns) {
    if (column_chunk.meta_data.__isset.dictionary_page_offset) {
      min_offset = std::min<idx_t>(
        min_offset, column_chunk.meta_data.dictionary_page_offset);
    }
    if (column_chunk.meta_data.__isset.index_page_offset) {
      min_offset =
        std::min<idx_t>(min_offset, column_chunk.meta_data.index_page_offset);
    }
    min_offset =
      std::min<idx_t>(min_offset, column_chunk.meta_data.data_page_offset);
  }

  return min_offset;
}

static FilterPropagateResult CheckParquetFloatFilter(
  ColumnReader& reader, const Statistics& pq_col_stats,
  const TableFilter& filter, TableFilterState& filter_state) {
  // floating point values can have values in the [min, max] domain AND nan
  // values check both stats against the filter
  auto& expr_filter =
    ExpressionFilter::GetExpressionFilter(filter, "CheckParquetFloatFilter");
  auto& type = reader.Type();
  auto nan_stats = NumericStats::CreateUnknown(type);
  auto nan_value = Value("nan").DefaultCastAs(type);
  NumericStats::SetMin(nan_stats, nan_value);
  NumericStats::SetMax(nan_stats, nan_value);
  auto nan_prune = expr_filter.CheckStatistics(nan_stats, filter_state);

  auto min_max_stats = ParquetStatisticsUtils::CreateNumericStats(
    reader.Type(), reader.Schema(), pq_col_stats);
  auto prune = expr_filter.CheckStatistics(*min_max_stats, filter_state);

  // if EITHER of them cannot be pruned - we cannot prune
  if (prune == FilterPropagateResult::NO_PRUNING_POSSIBLE ||
      nan_prune == FilterPropagateResult::NO_PRUNING_POSSIBLE) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  // if both are the same we can return that value
  if (prune == nan_prune) {
    return prune;
  }
  // if they are different we need to return that we cannot prune
  // e.g. prune = always false, nan_prune = always true -> we don't know
  return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

static bool TryGetNestedBloomFilterLeaf(
  ColumnReader& column_reader, const Expression& expr,
  optional_ptr<ColumnReader>& leaf_reader) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
    if (downCast<BoundReferenceExpression>(expr).Index() != 0) {
      return false;
    }
    leaf_reader = &column_reader;
    return true;
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }

  auto& function = downCast<BoundFunctionExpression>(expr);
  if (function.GetChildren().empty() ||
      !TryGetNestedBloomFilterLeaf(column_reader, *function.GetChildren()[0],
                                   leaf_reader)) {
    return false;
  }

  if (leaf_reader->Type().id() == LogicalTypeId::INTERVAL &&
      function.GetChildren().size() == 1 &&
      function.Function().GetName() == "normalized_interval") {
    return true;
  }

  // Handle LIST type.
  if (leaf_reader->Type().id() == LogicalTypeId::LIST &&
      (function.Function().GetName() == "list_extract" ||
       function.Function().GetName() == "array_extract")) {
    leaf_reader = &downCast<ListColumnReader>(*leaf_reader).GetChildReader();
    return true;
  }

  // Handle MAP value extraction.
  if (leaf_reader->Type().id() == LogicalTypeId::MAP &&
      function.Function().GetName() == "map_extract_value") {
    auto& entry_reader =
      downCast<ListColumnReader>(*leaf_reader).GetChildReader();
    if (!StructType::IsStruct(entry_reader.Type())) {
      return false;
    }
    auto& struct_reader = downCast<StructColumnReader>(entry_reader);
    if (struct_reader.child_readers.size() != 2 ||
        !struct_reader.child_readers[1]) {
      return false;
    }
    leaf_reader = struct_reader.child_readers[1].get();
    return true;
  }

  // Handle STRUCT type.
  if (StructType::IsStruct(leaf_reader->Type())) {
    idx_t child_idx;
    if (!TryGetStructExtractChildIndex(function, child_idx)) {
      return false;
    }
    auto& struct_reader = downCast<StructColumnReader>(*leaf_reader);
    if (child_idx >= struct_reader.child_readers.size() ||
        !struct_reader.child_readers[child_idx]) {
      return false;
    }
    leaf_reader = struct_reader.child_readers[child_idx].get();
    return true;
  }

  return false;
}

static optional_ptr<ColumnReader> TryGetBloomFilterSource(
  ColumnReader& column_reader) {
  if (column_reader.Schema().schema_type == ParquetColumnSchemaType::COLUMN) {
    return column_reader;
  }
  if (column_reader.Schema().schema_type !=
      ParquetColumnSchemaType::EXPRESSION) {
    return nullptr;
  }
  auto& expr_reader = downCast<ExpressionColumnReader>(column_reader);
  if (expr_reader.child_readers.size() != 1 || !expr_reader.expr ||
      expr_reader.expr->GetExpressionClass() != ExpressionClass::BOUND_REF) {
    return nullptr;
  }
  if (downCast<BoundReferenceExpression>(*expr_reader.expr).Index() != 0) {
    return nullptr;
  }
  return TryGetBloomFilterSource(*expr_reader.child_readers[0]);
}

static bool TryGetComparisonBloomFilterLeaf(
  ColumnReader& column_reader, const Expression& expr,
  optional_ptr<ColumnReader>& leaf_reader,
  std::unique_ptr<TableFilter>& leaf_filter) {
  auto comparison_type = expr.GetExpressionType();
  if (!BoundComparisonExpression::IsComparison(expr) ||
      (comparison_type != ExpressionType::COMPARE_EQUAL &&
       comparison_type != ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
    return false;
  }

  const auto [column, constant, type] =
    BoundComparisonExpression::ConstantOnTheRight(
      downCast<BoundFunctionExpression>(expr));
  const auto* value = BoundConstantExpression::TryGetNotNull(constant);
  if (!value ||
      !TryGetNestedBloomFilterLeaf(column_reader, column, leaf_reader) ||
      leaf_reader->Type() != value->type()) {
    return false;
  }

  leaf_filter =
    ExpressionFilter::CreateComparisonFilter(comparison_type, *value);
  return true;
}

static bool TryGetInBloomFilterLeaf(ColumnReader& column_reader,
                                    const Expression& expr,
                                    optional_ptr<ColumnReader>& leaf_reader,
                                    std::unique_ptr<TableFilter>& leaf_filter) {
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_OPERATOR ||
      expr.GetExpressionType() != ExpressionType::COMPARE_IN) {
    return false;
  }
  auto& in_expr = downCast<BoundOperatorExpression>(expr);
  auto& children = in_expr.GetChildren();
  if (children.size() <= 1 ||
      !TryGetNestedBloomFilterLeaf(column_reader, *children[0], leaf_reader)) {
    return false;
  }

  std::vector<Value> values;
  values.reserve(children.size() - 1);
  for (idx_t child_idx = 1; child_idx < children.size(); child_idx++) {
    const auto* constant =
      BoundConstantExpression::TryGet(*children[child_idx]);
    if (!constant) {
      return false;
    }
    if (constant->IsNull()) {
      continue;
    }
    if (leaf_reader->Type() != constant->type()) {
      return false;
    }
    values.push_back(*constant);
  }
  if (values.empty()) {
    return false;
  }

  auto column =
    std::make_unique<BoundReferenceExpression>(leaf_reader->Type(), 0ULL);
  leaf_filter = std::make_unique<ExpressionFilter>(
    ExpressionFilter::CreateInExpression(std::move(column), std::move(values)));
  return true;
}

static bool TryGetBloomFilterLeaf(ColumnReader& column_reader,
                                  const TableFilter& filter,
                                  optional_ptr<ColumnReader>& leaf_reader,
                                  std::unique_ptr<TableFilter>& leaf_filter) {
  auto& expr_filter = ExpressionFilter::GetExpressionFilter(
    filter, "ParquetReader::TryGetBloomFilterLeaf");
  auto& expr = *expr_filter.expr;
  return TryGetComparisonBloomFilterLeaf(column_reader, expr, leaf_reader,
                                         leaf_filter) ||
         TryGetInBloomFilterLeaf(column_reader, expr, leaf_reader, leaf_filter);
}

optional_ptr<ParquetScanFilter> ParquetReaderScanState::GetScanFilter(
  idx_t column) {
  if (column >= column_scan_filters.size() ||
      !column_scan_filters[column].IsValid()) {
    return nullptr;
  }
  return scan_filters[column_scan_filters[column].GetIndex()];
}

FilterPropagateResult ParquetReader::CheckRowGroupStatistics(
  ParquetReaderScanState& state, ColumnReader& column_reader,
  ParquetScanFilter& scan_filter) {
  auto& group = GetGroup(state);
  auto& filter = scan_filter.filter;
  auto& filter_state = *scan_filter.filter_state;
  auto schema_column_index = column_reader.ColumnIndex();
  bool is_generated_column = schema_column_index >= group.columns.size();
  bool is_expression =
    column_reader.Schema().schema_type == ParquetColumnSchemaType::EXPRESSION;
  auto stats = column_reader.Stats(group, state.group_index);
  if (!stats) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  bool has_min_max = false;
  if (!is_generated_column &&
      !column_reader.Schema().unrecognized_logical_type) {
    has_min_max =
      group.columns[schema_column_index]
        .meta_data.statistics.__isset.min_value &&
      group.columns[schema_column_index].meta_data.statistics.__isset.max_value;
  }
  if (!is_expression && !is_generated_column && has_min_max &&
      (column_reader.Type().id() == LogicalTypeId::FLOAT ||
       column_reader.Type().id() == LogicalTypeId::DOUBLE) &&
      ParquetStatisticsUtils::CanHaveNaN(
        group.columns[schema_column_index].meta_data.statistics,
        parquet_options.can_have_nan)) {
    // floating point columns can have NaN values in addition to the min/max
    // bounds defined in the file in order to do optimal pruning - we prune
    // based on the [min, max] of the file followed by pruning based on nan
    return CheckParquetFloatFilter(
      column_reader, group.columns[schema_column_index].meta_data.statistics,
      filter, filter_state);
  }
  auto& expr_filter = ExpressionFilter::GetExpressionFilter(
    filter, "ParquetReader::CheckRowGroupStatistics");
  return expr_filter.CheckStatistics(*stats, filter_state);
}

static bool RulesOut(FilterPropagateResult result) {
  return result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
         result == FilterPropagateResult::FILTER_FALSE_OR_NULL;
}

bool ParquetReader::StatisticsExclude(ParquetReaderScanState& state,
                                      RowGroupFilters which) {
  for (auto& scan_filter : state.scan_filters) {
    if (which == RowGroupFilters::DYNAMIC &&
        !ExpressionFilter::GetOptionalDynamicFilterData(scan_filter.filter)) {
      continue;
    }
    scan_filter.verdict = CheckRowGroupStatistics(
      state, state.GetColumnReader(MultiFileLocalIndex(scan_filter.filter_idx)),
      scan_filter);
    if (RulesOut(scan_filter.verdict)) {
      return true;
    }
  }
  return false;
}

void ParquetReader::PrepareRowGroupBuffer(ClientContext& context,
                                          ParquetReaderScanState& state,
                                          idx_t i) {
  auto& group = GetGroup(state);
  auto col_idx = MultiFileLocalIndex(i);
  auto& column_reader = state.GetColumnReader(col_idx);

  if (group.num_rows < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Failed to read file \"", GetFileName(),
              "\": metadata is corrupt. Row group has invalid number of rows (",
              group.num_rows, ")"));
  }
  auto row_group_num_rows = NumericCast<idx_t>(group.num_rows);
  if (row_group_num_rows != 0 && state.offset_in_group == row_group_num_rows) {
    return;
  }

  if (filters) {
    // filters contain output chunk index, not file col idx!
    auto scan_filter = state.GetScanFilter(col_idx);
    if (scan_filter &&
        scan_filter->verdict == FilterPropagateResult::NO_PRUNING_POSSIBLE) {
      auto& filter = scan_filter->filter;
      // check the bloom filter if present
      auto bloom_source = TryGetBloomFilterSource(column_reader);
      if (bloom_source) {
        optional_ptr<ColumnReader> bloom_reader = bloom_source;
        optional_ptr<const TableFilter> bloom_filter = &filter;
        std::unique_ptr<TableFilter> leaf_filter;
        if (bloom_source->Type().IsNested()) {
          if (!TryGetBloomFilterLeaf(*bloom_source, filter, bloom_reader,
                                     leaf_filter)) {
            bloom_reader = nullptr;
          } else {
            bloom_filter = leaf_filter.get();
          }
        }
        auto hash_strategy =
          bloom_reader
            ? ParquetStatisticsUtils::GetBloomFilterHashStrategy(
                bloom_reader->Schema(), interval_bloom_filter_version)
            : std::nullopt;
        if (bloom_reader && bloom_filter &&
            bloom_reader->Schema().schema_type ==
              ParquetColumnSchemaType::COLUMN &&
            bloom_reader->ColumnIndex() < group.columns.size() &&
            hash_strategy &&
            ParquetStatisticsUtils::BloomFilterExcludes(
              *bloom_filter, group.columns[bloom_reader->ColumnIndex()],
              *state.transport, allocator, bloom_reader->Schema(),
              *hash_strategy, *this, group.ordinal)) {
          // this effectively will skip this chunk - count the skipped rows
          // towards the progress
          rows_read += row_group_num_rows - state.offset_in_group;
          state.offset_in_group = group.num_rows;
          return;
        }
      }
    }
  }

  column_reader.InitializeRead(state.group_index, row_group_num_rows,
                               group.columns, *state.transport);
}

ParquetScanFilter::ParquetScanFilter(ClientContext& context,
                                     ProjectionIndex filter_idx,
                                     TableFilter& filter)
  : filter_idx(filter_idx), filter(filter) {
  filter_state = ExpressionFilterState::Initialize(context, filter);
}

std::shared_ptr<CachingFileHandle> ParquetReader::OpenScanHandle(
  ClientContext& context) const {
  if (!file_handle->IsRemoteFile()) {
    return file_handle;
  }
  auto flags = FileFlags::FILE_FLAGS_READ;
  if (ShouldAndCanPrefetch(context, *file_handle)) {
    flags |=
      FileFlags::FILE_FLAGS_PARALLEL_ACCESS | FileFlags::FILE_FLAGS_DIRECT_IO;
  }
  return fs.OpenFile(context, file, flags);
}

void ParquetReader::PrepareReadAhead(ClientContext& context,
                                     GlobalTableFunctionState&) {
  // pre-open the scan handle while the file is opened, so the first
  // InitializeScan skips its file-open
  auto handle = OpenScanHandle(context);
  absl::MutexLock guard(prewarm_lock);
  prewarmed_scan_handle = std::move(handle);
}

void ParquetReader::InitializeScan(ClientContext& context,
                                   ParquetReaderScanState& state,
                                   idx_t group_to_read) const {
  state.resuming_payload = false;
  state.offset_in_group = 0;
  state.filter_count = 0;
  state.group_index = group_to_read;
  state.sel.Initialize(STANDARD_VECTOR_SIZE);
  if (sampling.do_system_sample) {
    state.sample_sel.Initialize(STANDARD_VECTOR_SIZE);
    if (sample_seed.IsValid() && !state.sample_random_seeded) {
      state.sample_random.SetSeed(sample_seed.GetIndex());
      state.sample_random_seeded = true;
    }
  }
  if (!state.file_handle ||
      state.file_handle->GetPath() != file_handle->GetPath()) {
    state.prefetch_mode = ShouldAndCanPrefetch(context, *file_handle);
    // all scan states share one handle (opened with parallel access), so open
    // handles and connections scale with the number of readers instead of the
    // number of row-group jobs
    absl::MutexLock guard(prewarm_lock);
    if (!shared_scan_handle) {
      if (prewarmed_scan_handle) {
        shared_scan_handle = std::move(prewarmed_scan_handle);
      } else {
        shared_scan_handle = OpenScanHandle(context);
      }
    }
    state.file_handle = shared_scan_handle;
  }
  state.scan_filters.clear();
  state.column_scan_filters.clear();
  if (filters) {
    if (!state.filter_order) {
      state.adaptive_filter_cache.InitializeAdaptiveFilter(context, *this);
    }
    irs::containers::ReserveMore(state.scan_filters, filters->FilterCount());
    for (auto& entry : *filters) {
      const idx_t column = entry.GetIndex();
      if (column >= state.column_scan_filters.size()) {
        state.column_scan_filters.resize(column + 1);
      }
      state.column_scan_filters[column] = state.scan_filters.size();
      state.scan_filters.emplace_back(context, entry.GetIndex(),
                                      entry.Filter());
    }
  }
  if (state.filter_eliminated_all_rows.size() != state.scan_filters.size()) {
    state.filter_eliminated_all_rows.assign(state.scan_filters.size(), false);
  }

  state.transport =
    CreateThriftFileTransport(context, *state.file_handle, state.prefetch_mode,
                              DetermineAcceptedColumnGap(context, state));

  state.column_readers.resize(column_indexes.size());
  for (idx_t i = 0; i < column_indexes.size(); i++) {
    auto it = expression_map.find(ProjectionIndex(i));
    auto& index = column_indexes[i];
    auto column_id = index.GetPrimaryIndex();
    if (auto it = projection_expressions.find(column_id);
        it != projection_expressions.end() &&
        it->second.type == ParquetReaderProjectionExpressionType::BYTE_LENGTH) {
      auto& schema = root_schema->children[column_id];
      state.column_readers[i] =
        std::make_unique<ByteArrayLengthColumnReader>(*this, schema);
      continue;
    }
    if (it != expression_map.end()) {
      auto& expression_data = it->second;
      auto& expression = expression_data.expression;
      auto& expression_column_indexes = expression_data.column_indexes;
      D_ASSERT(!expression_column_indexes.empty());

      std::vector<std::unique_ptr<ColumnReader>> child_readers;
      child_readers.reserve(expression_column_indexes.size());
      for (auto& id : expression_column_indexes) {
        auto& schema = root_schema->children[id.GetPrimaryIndex()];
        child_readers.push_back(CreateReaderRecursive(context, id, schema));
      }
      auto expr_schema = std::make_unique<ParquetColumnSchema>(
        ParquetColumnSchema::FromParentSchema(
          child_readers[0]->Schema(), expression->GetReturnType(),
          ParquetColumnSchemaType::EXPRESSION));
      auto expr_reader = std::make_unique<ExpressionColumnReader>(
        context, std::move(child_readers), expression->Copy(),
        std::move(expr_schema));
      state.column_readers[i] = std::move(expr_reader);
    } else {
      auto& index = column_indexes[i];
      auto column_id = index.GetPrimaryIndex();
      auto& schema = root_schema->children[column_id];
      auto column_reader = CreateReaderRecursive(context, index, schema);
      state.column_readers[i] = std::move(column_reader);
    }
  }

  state.define_buf.resize(allocator, STANDARD_VECTOR_SIZE);
  state.repeat_buf.resize(allocator, STANDARD_VECTOR_SIZE);
}

std::shared_ptr<ParquetReader> ParquetReader::CreateMetadataReader(
  ClientContext& context, ParquetOptions parquet_options,
  std::shared_ptr<ParquetFileMetadataCache> metadata) {
  return std::shared_ptr<ParquetReader>(new ParquetReader(
    context, std::move(parquet_options), std::move(metadata)));
}

void ParquetReader::GetPartitionStats(
  std::vector<PartitionStatistics>& result) {
  if (!can_use_metadata_statistics) {
    return;
  }
  GetPartitionStats(*GetFileMetadata(), result, *root_schema, parquet_options);
}

struct ParquetPartitionRowGroup : public PartitionRowGroup {
  ParquetPartitionRowGroup(const ParquetRowGroup& row_group_p,
                           optional_ptr<ParquetColumnSchema> root_schema_p,
                           optional_ptr<ParquetOptions> parquet_options_p,
                           const idx_t row_group_idx_p)
    : row_group(row_group_p),
      root_schema(root_schema_p),
      parquet_options(parquet_options_p),
      row_group_idx(row_group_idx_p) {}

  const ParquetRowGroup& row_group;
  const optional_ptr<ParquetColumnSchema> root_schema;
  const optional_ptr<ParquetOptions> parquet_options;
  const idx_t row_group_idx;

  struct ColumnRead {
    const ParquetColumnSchema& schema;
    const StorageIndex& index;
  };

  ColumnRead ResolveExtract(const StorageIndex& storage_index) const {
    std::reference_wrapper<const ParquetColumnSchema> schema =
      root_schema->children[storage_index.GetPrimaryIndex()];
    std::reference_wrapper<const StorageIndex> index = storage_index;
    if (storage_index.IsPushdownExtract()) {
      while (index.get().HasChildren() &&
             schema.get().type.id() == LogicalTypeId::STRUCT &&
             !schema.get().children.empty()) {
        index = index.get().GetChildIndex(0);
        schema = schema.get().children[index.get().GetPrimaryIndex()];
      }
    }
    return {schema, index};
  }

  optionally_owned_ptr<const BaseStatistics> GetColumnStatistics(
    const StorageIndex& storage_index) override {
    if (storage_index.GetPrimaryIndex() >= root_schema->children.size()) {
      return {};
    }
    const auto [schema, index] = ResolveExtract(storage_index);
    auto stats = schema.Stats(row_group, row_group_idx, *parquet_options);
    if (stats && storage_index.IsPushdownExtract()) {
      if (index.HasChildren()) {
        if (stats->GetType().IsNested()) {
          stats = stats->PushdownExtract(index.GetChildIndex(0));
        }
      } else if (index.GetType() != schema.type) {
        stats =
          CastStatistics::TryPropagate(*stats, schema.type, index.GetType());
      }
    }
    return std::unique_ptr<const BaseStatistics>(std::move(stats));
  }

  bool MinMaxIsExact(const StorageIndex& storage_index) override {
    const idx_t primary_index = storage_index.GetPrimaryIndex();
    if (primary_index >= root_schema->children.size()) {
      return false;
    }
    // Special handle generated columns.
    if (root_schema->children[primary_index].schema_type ==
        ParquetColumnSchemaType::FILE_ROW_NUMBER) {
      return true;
    }
    const auto [leaf_schema, index] = ResolveExtract(storage_index);
    if (storage_index.IsPushdownExtract() && index.HasChildren()) {
      // INT96 can be exposed as a struct without physical child columns.
      return false;
    }
    // row_group.columns is indexed by leaf column, so only leaf columns map to
    // a column chunk
    if (leaf_schema.schema_type != ParquetColumnSchemaType::COLUMN ||
        !leaf_schema.children.empty()) {
      return false;
    }

    const auto& column_chunk = row_group.columns[leaf_schema.column_index];

    if (column_chunk.__isset.meta_data &&
        column_chunk.meta_data.__isset.statistics &&
        column_chunk.meta_data.statistics.__isset.is_min_value_exact &&
        column_chunk.meta_data.statistics.__isset.is_max_value_exact) {
      const auto& stats = column_chunk.meta_data.statistics;
      const auto type_id = leaf_schema.type.id();
      const bool is_floating_point =
        type_id == LogicalTypeId::FLOAT || type_id == LogicalTypeId::DOUBLE;
      const bool can_have_nan =
        parquet_options->can_have_nan && stats.__isset.nan_count == 0;
      if (is_floating_point && can_have_nan) {
        // the max is replaced by NaN as an upper bound, as the stored max
        // leaves out NaN values
        return false;
      }
      return stats.is_min_value_exact && stats.is_max_value_exact;
    }
    return false;
  }
};

void ParquetReader::GetPartitionStats(
  const duckdb_parquet::FileMetaData& metadata,
  std::vector<PartitionStatistics>& result,
  optional_ptr<ParquetColumnSchema> root_schema,
  optional_ptr<ParquetOptions> parquet_options) {
  irs::containers::ReserveMore(result, metadata.row_groups.size());
  for (idx_t i = 0; i < metadata.row_groups.size(); i++) {
    auto& row_group = metadata.row_groups[i];
    PartitionStatistics partition_stats;
    partition_stats.row_start = row_group.first_row;
    partition_stats.count = row_group.num_rows;
    partition_stats.count_type = CountType::COUNT_EXACT;
    if (root_schema && parquet_options) {
      partition_stats.partition_row_group =
        std::make_shared<ParquetPartitionRowGroup>(row_group, root_schema,
                                                   parquet_options, i);
    }
    result.push_back(partition_stats);
  }
}

// Async I/O tasks for the read heads in the index range [from, to), skipping
// any that are already fetched.
static std::vector<std::unique_ptr<AsyncTask>> CollectIOTasks(
  ThriftFileTransport& trans,
  const std::shared_ptr<CachingFileHandle>& file_handle, idx_t from, idx_t to) {
  auto& read_heads = trans.GetReadHeads();
  std::vector<std::unique_ptr<AsyncTask>> io_tasks;
  for (idx_t i = from; i < to; i++) {
    auto& read_head = read_heads[i];
    if (!read_head->data_isset && !read_head->TryFetchResident(*file_handle)) {
      // fetch the read head's bytes on the async pool
      io_tasks.push_back(std::make_unique<CallbackAsyncTask>(
        [read_head, file_handle] { read_head->Fetch(*file_handle); },
        read_head->size));
    }
  }
  return io_tasks;
}

ParquetPrefetchStrategy ParquetReader::WholeGroupPrefetch(
  ParquetReaderScanState& state, ThriftFileTransport& trans,
  const duckdb_parquet::RowGroup& group, uint64_t total_row_group_span,
  bool log_prefetch) {
  auto total_compressed_size = GetGroupCompressedSize(state);
  if (total_compressed_size > 0) {
    trans.RegisterPrefetch(GetGroupOffset(state), total_row_group_span, false);
    trans.FinalizeRegistration();
  }
  if (log_prefetch) {
    state.prefetch_metrics.logger.strategy =
      ParquetPrefetchStrategy::WHOLE_GROUP;
    std::vector<ParquetPrefetchColumn> pending_registrations;
    pending_registrations.reserve(group.columns.size());
    for (auto& column_chunk : group.columns) {
      pending_registrations.emplace_back(
        absl::StrJoin(column_chunk.meta_data.path_in_schema, "."),
        ParquetColumnChunkFileOffset(column_chunk));
    }
    state.prefetch_metrics.logger.GeneratePrefetchGroup(
      trans, pending_registrations, group.columns);
  }
  return ParquetPrefetchStrategy::WHOLE_GROUP;
}

ParquetPrefetchStrategy ParquetReader::ColumnWisePrefetch(
  ParquetReaderScanState& state, ThriftFileTransport& trans,
  const duckdb_parquet::RowGroup& group, bool filters_look_unselective,
  bool log_prefetch) const {
  bool has_non_optional_filter = false;
  if (filters) {
    for (auto& entry : *filters) {
      if (!ExpressionFilter::IsRootOptionalFilter(entry.Filter())) {
        has_non_optional_filter = true;
      }
    }
  }
  const bool lazy_fetch = has_non_optional_filter && !filters_look_unselective;

  std::vector<bool> already_registered(column_ids.size(), false);
  std::vector<ParquetPrefetchColumn> pending_registrations;

  if (lazy_fetch && !state.scan_filters.empty()) {
    auto& adaptive_filter = state.FilterOrder();
    const auto& permutation = adaptive_filter.GetPermutation();
    for (idx_t i = 0; i < state.scan_filters.size(); i++) {
      // We must do the filter grouping based on the set that excludes all rows
      if (i > 0 && state.filter_eliminated_all_rows[permutation[i - 1]]) {
        trans.FinalizeRegistration();
        if (log_prefetch) {
          state.prefetch_metrics.logger.GeneratePrefetchGroup(
            trans, pending_registrations, group.columns);
        }
      }
      auto& scan_filter = state.scan_filters[permutation[i]];
      MultiFileLocalIndex local_idx(scan_filter.filter_idx);
      auto& child = state.GetColumnReader(local_idx);
      child.RegisterPrefetch(trans, true);
      if (log_prefetch) {
        pending_registrations.emplace_back(child.Schema().name,
                                           child.FileOffset());
      }
      already_registered[local_idx.GetIndex()] = true;
    }
    // Done with the filter columns, time to merge the non-filter columns.
    trans.FinalizeRegistration();
    state.filter_head_count = trans.GetReadHeads().size();
    if (log_prefetch) {
      state.prefetch_metrics.logger.GeneratePrefetchGroup(
        trans, pending_registrations, group.columns);
    }
  }

  for (idx_t i = 0; i < column_ids.size(); i++) {
    // We do the remaining columns that have not yet been prefetched by the
    // previous steps These can be the remaining projections, or all columns if
    // the filters were not selective
    if (already_registered[i]) {
      continue;
    }
    auto col_idx = MultiFileLocalIndex(i);
    auto& child = state.GetColumnReader(col_idx);
    if (child.IsSkipped()) {
      //! Column reader is skipped entirely
      continue;
    }
    child.RegisterPrefetch(trans, true);
    if (log_prefetch) {
      pending_registrations.emplace_back(child.Schema().name,
                                         child.FileOffset());
    }
  }
  trans.FinalizeRegistration();
  const auto strategy = lazy_fetch ? ParquetPrefetchStrategy::PREFETCH_FILTERS
                                   : ParquetPrefetchStrategy::COLUMN_WISE_EAGER;
  if (log_prefetch) {
    state.prefetch_metrics.logger.GeneratePrefetchGroup(
      trans, pending_registrations, group.columns);
    state.prefetch_metrics.logger.strategy = strategy;
  }
  return strategy;
}

ParquetPrefetchStrategy ParquetReader::RegisterRowGroupReads(
  ClientContext& context, ParquetReaderScanState& state) {
  const bool log_prefetch = Logger::Get(context).ShouldLog(
    ParquetPrefetchLogType::NAME, ParquetPrefetchLogType::LEVEL);
  state.offset_in_group = 0;
  ParquetPrefetchStrategy strategy = ParquetPrefetchStrategy::NONE;

  auto& trans = *state.transport;
  trans.ClearPrefetch();
  state.filter_head_count = 0;

  if (state.prefetch_mode) {
    trans.SetAcceptedColumnGap(DetermineAcceptedColumnGap(context, state));
  }

  // TODO: only need this if we have a deletion vector?
  state.group_offset = GetGroup(state).first_row;

  auto& group = GetGroup(state);
  if (group.num_rows > 0 && StatisticsExclude(state, RowGroupFilters::ALL)) {
    rows_read += group.num_rows;
    state.offset_in_group = group.num_rows;
  }
  irs::containers::FlatHashSet<idx_t> column_chunks;
  for (idx_t i = 0; i < column_ids.size(); i++) {
    auto col_idx = MultiFileLocalIndex(i);
    PrepareRowGroupBuffer(context, state, col_idx);
    state.GetColumnReader(i).GatherColumnChunks(column_chunks);
  }
  uint64_t to_scan_compressed_bytes = 0;
  for (const auto column_chunk : column_chunks) {
    to_scan_compressed_bytes += NumericCast<uint64_t>(
      group.columns[column_chunk].meta_data.total_compressed_size);
  }
  const bool row_group_skipped = state.offset_in_group == (idx_t)group.num_rows;
  if (row_group_skipped) {
    ++state.row_groups_skipped;
  } else {
    ++state.row_groups_read;
  }
  if (state.op) {
    DUCKDB_LOG(
      context, PhysicalOperatorLogType, *state.op, "ParquetReader",
      row_group_skipped ? "SkipRowGroup" : "ReadRowGroup",
      {{"file", file.path}, {"row_group_id", absl::StrCat(state.group_index)}});
  }

  if (state.prefetch_mode && !row_group_skipped) {
    uint64_t total_row_group_span = GetGroupSpan(state);

    double scan_percentage = (double)(to_scan_compressed_bytes) /
                             static_cast<double>(total_row_group_span);

    if (to_scan_compressed_bytes > total_row_group_span) {
      if (!state.file_handle->OnDiskFile()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG(
            "The parquet file '", GetFileName(),
            "' seems to have incorrectly set page offsets. This interferes "
            "with the prefetching optimization. SereneDB may still be able to "
            "scan this file by manually disabling the prefetching mechanism "
            "using: 'SET disable_parquet_prefetching=true'."));
      }
      // broken page offsets cannot be prefetched, local files fall back to
      // synchronous reads
      state.prefetch_mode = false;
    }
    if (state.prefetch_mode) {
      // whole group and column wise prefetch fetch eagerly, filter prefetch
      // fetches lazily
      if (parquet_options.prefetch_strategy ==
          ParquetPrefetchStrategyOption::WHOLE_GROUP) {
        strategy = WholeGroupPrefetch(state, trans, group, total_row_group_span,
                                      log_prefetch);
      } else {
        bool filters_look_unselective = false;
        if (filters) {
          if (state.prefetch_metrics.row_groups_executed == 0) {
            filters_look_unselective = true;
          } else if (static_cast<double>(
                       state.prefetch_metrics.row_groups_with_matches) /
                       static_cast<double>(
                         state.prefetch_metrics.row_groups_executed) >
                     ParquetReaderPrefetchConfig::
                       PREFETCH_FILTER_MINIMUM_MATCH_RATIO) {
            filters_look_unselective = true;
          }
        }

        if ((!filters || filters_look_unselective) &&
            scan_percentage >
              ParquetReaderPrefetchConfig::WHOLE_GROUP_PREFETCH_MINIMUM_SCAN) {
          strategy = WholeGroupPrefetch(state, trans, group,
                                        total_row_group_span, log_prefetch);
        } else {
          strategy = ColumnWisePrefetch(state, trans, group,
                                        filters_look_unselective, log_prefetch);
        }
      }
      if (log_prefetch) {
        state.prefetch_metrics.logger.accepted_column_gap =
          trans.GetAcceptedColumnGap();
      }
    }
  }
  state.resuming_payload = false;
  return strategy;
}

AsyncResult ParquetReader::ScheduleRowGroupReads(
  ParquetReaderScanState& state, ParquetPrefetchStrategy strategy) {
  if (strategy == ParquetPrefetchStrategy::NONE) {
    // nothing to prefetch
    return SourceResultType::HAVE_MORE_OUTPUT;
  }
  auto& trans = *state.transport;
  auto read_head_count = trans.GetReadHeads().size();
  std::vector<std::unique_ptr<AsyncTask>> io_tasks;
  switch (strategy) {
    case ParquetPrefetchStrategy::PREFETCH_FILTERS:
      // schedule only the filter columns' I/O, they are last in our list
      io_tasks = CollectIOTasks(trans, state.file_handle,
                                read_head_count - state.filter_head_count,
                                read_head_count);
      break;
    case ParquetPrefetchStrategy::WHOLE_GROUP:
    case ParquetPrefetchStrategy::COLUMN_WISE_EAGER:
      // schedule the I/O for all columns up front
      io_tasks = CollectIOTasks(trans, state.file_handle, 0, read_head_count);
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unexpected parquet prefetch strategy when scheduling I/O"));
  }
  return AsyncResult::FromTasks(std::move(io_tasks), TaskSchedulerType::ASYNC);
}

void ParquetReader::FinishRowGroup(ClientContext& context,
                                   ParquetReaderScanState& state,
                                   bool log_prefetch) {
  if (log_prefetch && state.prefetch_metrics.filter_ran) {
    LogRowGroupPrefetch(context, file.path, state.group_index, state);
  }
  state.prefetch_metrics.FinalizeRowGroupSelectivity();
  auto& trans = *state.transport;
  trans.ClearPrefetch();
}

idx_t ParquetReader::EvaluateFilters(ParquetReaderScanState& state,
                                     DataChunk& result, idx_t scan_count,
                                     uint8_t* define_ptr, uint8_t* repeat_ptr,
                                     bool log_prefetch) {
  idx_t filter_count = result.size();
  D_ASSERT(filter_count == scan_count);

  state.sel.Initialize(nullptr);
  D_ASSERT(!filters || state.scan_filters.size() == filters->FilterCount());

  bool is_first_filter = true;
  if (!state.lookup_rows.empty()) {
    D_ASSERT(!deletion_filter);
    state.sel.Initialize(STANDARD_VECTOR_SIZE);
    for (idx_t i = 0; i < state.lookup_rows.size(); i++) {
      state.sel.set_index(i, state.lookup_rows[i]);
    }
    filter_count = state.lookup_rows.size();
    is_first_filter = false;
  }
  if (deletion_filter) {
    auto row_start =
      UnsafeNumericCast<row_t>(state.offset_in_group + state.group_offset);
    filter_count = deletion_filter->Filter(row_start, scan_count, state.sel);
    //! FIXME: does this need to be set?
    //! As part of 'DirectFilter' we also initialize reads of the child readers
    is_first_filter = false;
  }
  if (!filters) {
    return filter_count;
  }

  // first load the columns that are used in filters
  auto& adaptive_filter = state.FilterOrder();
  auto filter_state = adaptive_filter.BeginFilter();
  const auto& permutation = adaptive_filter.GetPermutation();
  for (idx_t i = 0; i < state.scan_filters.size(); i++) {
    auto& scan_filter = state.scan_filters[permutation[i]];
    MultiFileLocalIndex local_idx(scan_filter.filter_idx);
    auto& child_reader = state.GetColumnReader(local_idx);
    if (filter_count == 0) {
      child_reader.Skip(scan_count);
      continue;
    }

    auto& result_vector = result.data[local_idx.GetIndex()];
    ColumnReaderInput reader_input(scan_count, define_ptr, repeat_ptr);
    if (scan_filter.verdict == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
      child_reader.Select(reader_input, result_vector, state.sel, filter_count);
    } else {
      child_reader.Filter(reader_input, result_vector, scan_filter.filter,
                          *scan_filter.filter_state, state.sel, filter_count,
                          is_first_filter);
    }
    if (log_prefetch) {
      auto& filters_used = state.prefetch_metrics.logger.filters_used;
      if (filters_used.size() != state.scan_filters.size()) {
        filters_used.assign(state.scan_filters.size(), false);
      }
      filters_used[permutation[i]] = true;
    }
    is_first_filter = false;
    if (filter_count == 0) {
      state.filter_eliminated_all_rows[permutation[i]] = true;
    }
  }
  adaptive_filter.EndFilter(filter_state);
  state.prefetch_metrics.filter_ran = true;
  if (filter_count > 0) {
    state.prefetch_metrics.had_match = true;
  }
  return filter_count;
}

// Whether column position `i` is used by a filter.
static bool IsFilterColumn(std::span<const ParquetScanFilter> scan_filters,
                           idx_t column_index) {
  for (auto& scan_filter : scan_filters) {
    if (MultiFileLocalIndex(scan_filter.filter_idx).GetIndex() ==
        column_index) {
      return true;
    }
  }
  return false;
}

void ParquetReader::DecodeRemainingColumns(ParquetReaderScanState& state,
                                           DataChunk& result,
                                           idx_t filter_count,
                                           uint8_t* define_ptr,
                                           uint8_t* repeat_ptr) {
  for (idx_t i = 0; i < column_ids.size(); i++) {
    MultiFileLocalIndex col_idx(i);
    if (IsFilterColumn(state.scan_filters, i)) {
      // already decoded (or skipped) by EvaluateFilters
      continue;
    }
    if (filter_count == 0) {
      state.GetColumnReader(col_idx).Skip(result.size());
      continue;
    }
    auto& result_vector = result.data[i];
    auto& child_reader = state.GetColumnReader(col_idx);
    ColumnReaderInput reader_input(result.size(), define_ptr, repeat_ptr);
    child_reader.Select(reader_input, result_vector, state.sel, filter_count);
  }
}

std::vector<std::unique_ptr<AsyncTask>> ParquetReader::ScheduleRemainingColumns(
  ParquetReaderScanState& state, DataChunk& result, idx_t scan_count) {
  if (state.filter_count == 0 || state.filter_head_count == 0) {
    return {};
  }
  auto& trans = *state.transport;
  auto payload_head_count =
    trans.GetReadHeads().size() - state.filter_head_count;
  // payload columns are the leading read heads
  auto io_tasks =
    CollectIOTasks(trans, state.file_handle, 0, payload_head_count);
  if (io_tasks.empty()) {
    // no payload to do
    return {};
  }
  state.resuming_payload = true;
  return io_tasks;
}

AsyncResult ParquetReader::ProcessFilters(ParquetReaderScanState& state,
                                          DataChunk& result, idx_t scan_count,
                                          uint8_t* define_ptr,
                                          uint8_t* repeat_ptr,
                                          bool log_prefetch) {
  if (!state.resuming_payload) {
    state.filter_count = EvaluateFilters(state, result, scan_count, define_ptr,
                                         repeat_ptr, log_prefetch);
    auto io_tasks = ScheduleRemainingColumns(state, result, scan_count);
    if (!io_tasks.empty()) {
      return AsyncResult(std::move(io_tasks), TaskSchedulerType::ASYNC);
    }
  }
  DecodeRemainingColumns(state, result, state.filter_count, define_ptr,
                         repeat_ptr);
  if (scan_count != state.filter_count) {
    result.Slice(state.sel, state.filter_count);
  }
  return SourceResultType::HAVE_MORE_OUTPUT;
}

AsyncResult ParquetReader::Process(ClientContext& context,
                                   ParquetReaderScanState& state,
                                   DataChunk& result) {
  const bool log_prefetch = Logger::Get(context).ShouldLog(
    ParquetPrefetchLogType::NAME, ParquetPrefetchLogType::LEVEL);
  const idx_t group_num_rows = GetGroup(state).num_rows;
  auto& deletion_filter = this->deletion_filter;
  const bool plain_scan =
    !filters && !deletion_filter && state.lookup_rows.empty();
  if (state.offset_in_group == 0 && group_num_rows != 0 &&
      !state.resuming_payload) {
    if (state.lookup_rows.empty() &&
        StatisticsExclude(state, RowGroupFilters::DYNAMIC)) {
      // count the skipped rows towards the progress, as PrepareRowGroupBuffer
      // does
      rows_read += group_num_rows;
      state.offset_in_group = group_num_rows;
    } else {
      state.row_groups_decoded++;
    }
  }
  idx_t sample_count = 0;
  bool sample_selection = false;
  if (sampling.do_system_sample && !state.resuming_payload) {
    // the sample skips the vectors it does not keep without decoding them
    while (state.offset_in_group < group_num_rows) {
      const auto count = std::min<idx_t>(
        STANDARD_VECTOR_SIZE, group_num_rows - state.offset_in_group);
      if (sampling.is_percentage || !plain_scan) {
        if (sampling.KeepsVector(state.sample_random)) {
          break;
        }
      } else if (sampling.sample_rate >= 1) {
        break;
      } else {
        sample_count = sampling.SelectRows(
          state.group_offset + state.offset_in_group, count, state.sample_sel);
        if (sample_count != 0) {
          sample_selection = true;
          break;
        }
      }
      SkipRows(state, count);
      rows_read += count;
    }
  }
  // Absolute file row of this chunk's first row, captured before
  // offset_in_group advances below, so lookup consumers can derive each row's
  // file position positionally instead of decoding a file_row_number column.
  state.chunk_row_base = state.group_offset + state.offset_in_group;
  auto scan_count = std::min<idx_t>(STANDARD_VECTOR_SIZE,
                                    group_num_rows - state.offset_in_group);
  if (!state.resuming_payload) {
    result.SetChildCardinality(scan_count);
  }

  if (scan_count == 0) {
    // the row group is fully consumed
    FinishRowGroup(context, state, log_prefetch);
    return SourceResultType::FINISHED;
  }

  state.define_buf.zero();
  state.repeat_buf.zero();

  auto define_ptr = (uint8_t*)state.define_buf.ptr;
  auto repeat_ptr = (uint8_t*)state.repeat_buf.ptr;

  if (!plain_scan) {
    auto res = ProcessFilters(state, result, scan_count, define_ptr, repeat_ptr,
                              log_prefetch);
    if (res.GetResultType() == AsyncResultType::BLOCKED) {
      // we must wait  on the payload I/O
      return res;
    }
  } else {
    for (idx_t i = 0; i < column_ids.size(); i++) {
      auto col_idx = MultiFileLocalIndex(i);
      auto file_col_idx = column_ids[col_idx];
      auto& result_vector = result.data[i];
      auto& child_reader = state.GetColumnReader(col_idx);
      ColumnReaderInput reader_input(scan_count, define_ptr, repeat_ptr);
      auto rows_read = child_reader.Read(reader_input, result_vector);
      if (rows_read != scan_count) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("Mismatch in parquet read for column ", file_col_idx.GetId(),
                  ", expected ", scan_count, " rows, got ", rows_read));
      }
    }
    if (sample_selection) {
      result.Slice(state.sample_sel, sample_count);
    }
  }

  result.SetChildCardinality(result.size());
  rows_read += scan_count;
  state.offset_in_group += scan_count;
  state.resuming_payload = false;
  return SourceResultType::HAVE_MORE_OUTPUT;
}

void ParquetReader::SkipRows(ParquetReaderScanState& state, idx_t num_rows) {
  if (num_rows == 0) {
    return;
  }
  // Skip in each projected column reader (walks page headers, no decompress)
  // and advance the in-group cursor so the next Process() decodes from the new
  // position.
  for (idx_t i = 0; i < column_ids.size(); i++) {
    auto col_idx = MultiFileLocalIndex(i);
    state.GetColumnReader(col_idx).Skip(num_rows);
  }
  state.offset_in_group += num_rows;
}

}  // namespace duckdb
