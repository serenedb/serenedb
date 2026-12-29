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

#include "server/formats/parquet/column_reader.hpp"

#include <algorithm>
#include <atomic>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/type.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/parquet/codecs.hpp"
#include "server/formats/parquet/crypto.hpp"
#include "server/formats/parquet/decimal_utils.hpp"
#include "server/formats/parquet/decode_utils.hpp"
#include "server/formats/parquet/encoding/rle_bp_decoder.hpp"
#include "server/formats/parquet/file_metadata_cache.hpp"
#include "server/formats/parquet/float16.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/formats/parquet/reader/boolean.hpp"
#include "server/formats/parquet/reader/callback.hpp"
#include "server/formats/parquet/reader/interval.hpp"
#include "server/formats/parquet/reader/null.hpp"
#include "server/formats/parquet/reader/string.hpp"
#include "server/formats/parquet/reader/templated.hpp"
#include "server/formats/parquet/reader/uuid.hpp"
#include "server/formats/parquet/statistics.hpp"
#include "server/formats/parquet/thrift/tools.hpp"
#include "server/formats/parquet/timestamp.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

class Allocator;
struct hugeint_t;

using duckdb_parquet::CompressionCodec;
using duckdb_parquet::ConvertedType;
using duckdb_parquet::Encoding;
using duckdb_parquet::PageType;
using duckdb_parquet::Type;

ColumnReader::ColumnReader(const ParquetReader& reader,
                           const ParquetColumnSchema& schema_p)
  : column_schema(schema_p),
    reader(reader),
    page_rows_available(0),
    dictionary_decoder(*this),
    delta_binary_packed_decoder(*this),
    rle_decoder(*this),
    delta_length_byte_array_decoder(*this),
    delta_byte_array_decoder(*this),
    byte_stream_split_decoder(*this),
    aad_crypto_metadata(reader.allocator),
    header_arena(reader.allocator) {}

ColumnReader::~ColumnReader() = default;

Allocator& ColumnReader::GetAllocator() { return reader.allocator; }

const ParquetReader& ColumnReader::Reader() { return reader; }

void ColumnReader::RegisterPrefetch(ThriftFileTransport& transport,
                                    bool allow_merge) {
  if (chunk) {
    uint64_t size = chunk->meta_data.total_compressed_size;
    transport.RegisterPrefetch(FileOffset(), size, allow_merge);
  }
}

std::unique_ptr<BaseStatistics> ColumnReader::Stats(
  idx_t row_group_idx_p, const ArenaSpan<ColumnChunk>& columns) {
  return Schema().Stats(*reader.GetFileMetadata(), reader.parquet_options,
                        row_group_idx_p, columns);
}

std::unique_ptr<BaseStatistics> ColumnReader::PageStats(
  const duckdb_parquet::Statistics& page_stats) const {
  return ParquetStatisticsUtils::TransformParquetStatistics(
    Type(), Schema(), page_stats, /*can_have_nan=*/true);
}

void ColumnReader::ValidateColumnMetadata(idx_t row_group_num_rows,
                                          const ColumnChunk& column) {
  Schema().ValidateColumnMetadata(column,
                                  NumericCast<int64_t>(row_group_num_rows),
                                  IsRoot(), Reader().GetFileName().c_str());
}

void ColumnReader::GatherColumnChunks(
  irs::containers::FlatHashSet<idx_t>& column_chunks) const {
  if (!IsSkipped()) {
    column_chunks.insert(ColumnIndex());
  }
}

// Note: It's not trivial to determine where all Column data is stored.
// Chunk->file_offset apparently is not the first page of the data. Therefore we
// determine the address of the first page by taking the minimum of all page
// offsets.
idx_t ColumnReader::FileOffset() const {
  if (IsSkipped()) {
    //! This column reader is skipped
    return 0;
  }
  auto min_offset = std::numeric_limits<idx_t>::max();
  if (chunk->meta_data.__isset.dictionary_page_offset) {
    if (chunk->meta_data.dictionary_page_offset < 0) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Failed to read file \"", reader.GetFileName(),
                              "\": metadata is corrupt. Column has invalid "
                              "dictionary page offset (",
                              chunk->meta_data.dictionary_page_offset, ")"));
    }
    min_offset = std::min<idx_t>(
      min_offset, NumericCast<idx_t>(chunk->meta_data.dictionary_page_offset));
  }
  if (chunk->meta_data.__isset.index_page_offset) {
    if (chunk->meta_data.index_page_offset < 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(
          "Failed to read file \"", reader.GetFileName(),
          "\": metadata is corrupt. Column has invalid index page offset (",
          chunk->meta_data.index_page_offset, ")"));
    }
    min_offset = std::min<idx_t>(
      min_offset, NumericCast<idx_t>(chunk->meta_data.index_page_offset));
  }
  if (chunk->meta_data.data_page_offset < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Failed to read file \"", reader.GetFileName(),
              "\": metadata is corrupt. Column has invalid data page offset (",
              chunk->meta_data.data_page_offset, ")"));
  }
  min_offset = std::min<idx_t>(
    min_offset, NumericCast<idx_t>(chunk->meta_data.data_page_offset));

  return min_offset;
}

idx_t ColumnReader::GroupRowsAvailable() { return group_rows_available; }

bool ColumnReader::AllValuesAreNull() const {
  // for repeated columns the null_count/num_values statistics do not reliably
  // indicate that every value is NULL (num_values counts leaf slots, not rows),
  // so we only trust this for non-repeated columns
  if (MaxRepeat() != 0 || !HasDefines() || !chunk ||
      !chunk->__isset.meta_data) {
    return false;
  }
  auto& chunk_meta = chunk->meta_data;
  if (!chunk_meta.__isset.statistics ||
      !chunk_meta.statistics.__isset.null_count) {
    return false;
  }
  return chunk_meta.statistics.null_count == chunk_meta.num_values;
}

void ColumnReader::PlainSkip(ByteBuffer& plain_data, uint8_t* defines,
                             idx_t num_values) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("PlainSkip not implemented"));
}

void ColumnReader::Plain(ByteBuffer& plain_data, uint8_t* defines,
                         idx_t num_values,  // NOLINT
                         idx_t result_offset, Vector& result) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Plain not implemented"));
}

void ColumnReader::Plain(std::shared_ptr<ResizeableBuffer>& plain_data,
                         uint8_t* defines, idx_t num_values,
                         idx_t result_offset, Vector& result) {
  Plain(*plain_data, defines, num_values, result_offset, result);
}

void ColumnReader::PlainSelect(std::shared_ptr<ResizeableBuffer>& plain_data,
                               uint8_t* defines, idx_t num_values,
                               Vector& result, const SelectionVector& sel,
                               idx_t count, idx_t result_offset) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("PlainSelect not implemented"));
}

void ColumnReader::InitializeRead(idx_t row_group_idx_p,
                                  idx_t row_group_num_rows,
                                  const ArenaSpan<ColumnChunk>& columns,
                                  ThriftFileTransport& transport_p) {
  D_ASSERT(ColumnIndex() < columns.size());
  chunk = &columns[ColumnIndex()];
  page_ordinal = 0;
  transport = &transport_p;
  D_ASSERT(chunk);

  if (chunk->crypto_metadata.__isset.ENCRYPTION_WITH_COLUMN_KEY) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Failed to read file \"", Reader().GetFileName(),
              "\": the column \"", Schema().name,
              "\" is encrypted with a key of its own, which is not supported"));
  }
  D_ASSERT(chunk->__isset.meta_data);

  if (chunk->__isset.file_path) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Failed to read file \"", Reader().GetFileName(),
              "\": Only inlined data files are supported (no references)"));
  }

  if (const auto& crypto = reader.metadata->crypto_metadata) {
    aad_crypto_metadata.Initialize(
      ParquetCrypto::UniqueFileIdentifier(crypto->encryption_algorithm),
      reader.GetFileMetadata()->row_groups[row_group_idx_p].ordinal,
      NumericCast<int16_t>(ColumnIndex()));
    is_encrypted = ParquetCrypto::EncryptsColumn(
      aad_crypto_metadata.unique_file_identifier, *chunk);
  } else if (chunk->__isset.crypto_metadata) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to read file \"", Reader().GetFileName(),
                            "\": the column \"", Schema().name,
                            "\" is encrypted and the footer of the file isn't, "
                            "which is not supported"));
  }

  if (chunk->meta_data.data_page_offset < 0) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Failed to read file \"", Reader().GetFileName(),
              "\": metadata is corrupt. Column has invalid data page offset (",
              chunk->meta_data.data_page_offset, ")"));
  }
  // ugh. sometimes there is an extra offset for the dict. sometimes it's wrong.
  chunk_read_offset = NumericCast<idx_t>(chunk->meta_data.data_page_offset);
  if (chunk->meta_data.__isset.dictionary_page_offset &&
      chunk->meta_data.dictionary_page_offset >= 4) {
    // this assumes the data pages follow the dict pages directly.
    chunk_read_offset =
      NumericCast<idx_t>(chunk->meta_data.dictionary_page_offset);
  }
  ValidateColumnMetadata(row_group_num_rows, *chunk);
  group_rows_available = NumericCast<idx_t>(chunk->meta_data.num_values);
}

bool ColumnReader::PageIsFilteredOut(
  PageHeader& page_hdr, optional_ptr<const TableFilter> filter,
  optional_ptr<TableFilterState> filter_state) {
  if (page_hdr.type != PageType::DATA_PAGE &&
      page_hdr.type != PageType::DATA_PAGE_V2) {
    // we can only filter out data pages
    return false;
  }
  bool is_v1 = page_hdr.type == PageType::DATA_PAGE;
  auto& v1_header = page_hdr.data_page_header;
  auto& v2_header = page_hdr.data_page_header_v2;
  auto page_encoding = is_v1 ? v1_header.encoding : v2_header.encoding;

  if (page_encoding == Encoding::PLAIN_DICTIONARY ||
      page_encoding == Encoding::RLE_DICTIONARY) {
    if (!dictionary_decoder.HasFilteredOutAllValues()) {
      return false;
    }
    encoding = ColumnEncoding::DICTIONARY;
    page_is_filtered_out = true;
  } else if (filter) {
    // try to use page statistics to skip this page if could.
    const duckdb_parquet::Statistics* page_stats = nullptr;
    if (is_v1 && v1_header.__isset.statistics) {
      page_stats = &v1_header.statistics;
    } else if (!is_v1 && v2_header.__isset.statistics) {
      page_stats = &v2_header.statistics;
    }

    if (!page_stats ||
        !((page_stats->__isset.min_value || page_stats->__isset.min) &&
          (page_stats->__isset.max_value || page_stats->__isset.max))) {
      return false;
    }
    auto stats = PageStats(*page_stats);
    auto& expr_filter = downCast<ExpressionFilter>(*filter);
    if (stats && filter_state) {
      stats->Set(StatsInfo::CAN_HAVE_NULL_VALUES);
      auto prune_result = expr_filter.CheckStatistics(*stats, *filter_state);
      if (prune_result == FilterPropagateResult::FILTER_ALWAYS_FALSE ||
          prune_result == FilterPropagateResult::FILTER_FALSE_OR_NULL) {
        page_is_filtered_out = true;
      }
    }
  }
  if (page_is_filtered_out) {
    // the page has been filtered out!
    // skip forward
    auto& trans = *transport;
    trans.Skip(StoredPageSize(page_hdr));
    page_rows_available = is_v1 ? v1_header.num_values : v2_header.num_values;
  }

  return page_is_filtered_out;
}

void ColumnReader::ReadEncrypted(PageHeader& page_hdr) {
  aad_crypto_metadata.module =
    ParquetCrypto::GetModuleHeader(*chunk, page_ordinal);
  aad_crypto_metadata.page_ordinal = ParquetCrypto::GetFinalPageOrdinal(
    *chunk, aad_crypto_metadata.module, page_ordinal);
  header_plain = reader.ReadEncrypted(*transport, aad_crypto_metadata);
  ThriftCompactReader header(header_plain.get(), header_plain.GetSize());
  ThriftRead(header, header_arena, page_hdr);
}

void ColumnReader::ReadDataEncrypted(const data_ptr_t buffer,
                                     const uint32_t buffer_size,
                                     PageType::type page_type) {
  aad_crypto_metadata.module = ParquetCrypto::GetModule(*chunk, page_type);
  aad_crypto_metadata.page_ordinal = ParquetCrypto::GetFinalPageOrdinal(
    *chunk, aad_crypto_metadata.module, aad_crypto_metadata.page_ordinal);
  reader.ReadDataEncrypted(*transport, buffer, buffer_size,
                           aad_crypto_metadata);
}

void ColumnReader::Read(PageHeader& page_hdr) {
  header_arena.Reset();
  if (is_encrypted) {
    ReadEncrypted(page_hdr);
  } else {
    ReadThrift(*transport, header_arena, reader.allocator, header_copy,
               page_hdr);
  }
}

void ColumnReader::ReadData(const data_ptr_t buffer, const uint32_t buffer_size,
                            PageType::type page_type) {
  if (is_encrypted) {
    ReadDataEncrypted(buffer, buffer_size, page_type);
  } else {
    reader.ReadData(*transport, buffer, buffer_size);
  }
}

const_data_ptr_t ColumnReader::BorrowData(uint32_t size) {
  if (is_encrypted) {
    return nullptr;
  }
  auto& trans = *transport;
  const auto data = trans.Borrow(size);
  if (data) {
    trans.Skip(size);
  }
  return data;
}

void ColumnReader::PrepareRead(optional_ptr<const TableFilter> filter,
                               optional_ptr<TableFilterState> filter_state,
                               idx_t rows_to_skip) {
  encoding = ColumnEncoding::INVALID;
  defined_decoder.reset();
  page_is_filtered_out = false;
  PageHeader page_hdr;
  auto& trans = *transport;

  if (trans.HasPrefetch()) {
    // Already has some data prefetched, let's not mess with it
    Read(page_hdr);
  } else {
    // No prefetch yet, prefetch the full header in one go (so thrift won't read
    // byte-by-byte from storage) 256 bytes should cover almost all headers
    // (unless it's a V2 header with really LONG string statistics)
    static constexpr idx_t ASSUMED_HEADER_SIZE = 256;
    const auto prefetch_size =
      std::min(trans.GetSize() - trans.GetLocation(), ASSUMED_HEADER_SIZE);
    trans.Prefetch(trans.GetLocation(), prefetch_size);
    Read(page_hdr);
    trans.ClearPrefetch();
  }
  // some basic sanity check
  if (page_hdr.compressed_page_size < 0 ||
      page_hdr.uncompressed_page_size < 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to read file \"", Reader().GetFileName(),
                            "\": Page sizes must be >= 0"));
  }

  if (PageIsFilteredOut(page_hdr, filter, filter_state)) {
    return;
  }

  if (rows_to_skip > 0 && (page_hdr.type == PageType::DATA_PAGE ||
                           page_hdr.type == PageType::DATA_PAGE_V2)) {
    bool is_v1 = page_hdr.type == PageType::DATA_PAGE;
    idx_t page_num_values =
      NumericCast<idx_t>(is_v1 ? page_hdr.data_page_header.num_values
                               : page_hdr.data_page_header_v2.num_values);
    if (rows_to_skip >= page_num_values) {
      trans.Skip(StoredPageSize(page_hdr));
      page_is_filtered_out = true;
      page_rows_available = page_num_values;
      return;
    }
  }

  switch (page_hdr.type) {
    case PageType::DATA_PAGE_V2:
      PreparePageV2(page_hdr);
      PrepareDataPage(page_hdr);
      break;
    case PageType::DATA_PAGE:
      PreparePage(page_hdr);
      PrepareDataPage(page_hdr);
      break;
    case PageType::DICTIONARY_PAGE: {
      PreparePage(page_hdr);
      PlainPage(*block);
      auto dictionary_size = page_hdr.dictionary_page_header.num_values;
      if (dictionary_size < 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Failed to read file \"", Reader().GetFileName(),
                  "\": Invalid dictionary page header (num_values < 0)"));
      }
      dictionary_decoder.InitializeDictionary(dictionary_size, filter_state,
                                              HasDefines());
      block.reset();
      break;
    }
    default:
      break;  // ignore INDEX page type and any other custom extensions
  }
  ResetPage();
}

void ColumnReader::ResetPage() {}

void ColumnReader::PreparePageV2(PageHeader& page_hdr) {
  D_ASSERT(page_hdr.type == PageType::DATA_PAGE_V2);

  AllocateBlock(page_hdr.uncompressed_page_size);
  const auto page_body_size = PageBodySize(page_hdr);
  bool uncompressed = false;
  if (page_hdr.data_page_header_v2.__isset.is_compressed &&
      !page_hdr.data_page_header_v2.is_compressed) {
    uncompressed = true;
  }
  if (chunk->meta_data.codec == CompressionCodec::UNCOMPRESSED) {
    uncompressed = true;
  }
  if (uncompressed) {
    if (page_body_size !=
        NumericCast<uint32_t>(page_hdr.uncompressed_page_size)) {
      // LCOV_EXCL_START
      const auto& file_name = Reader().GetFileName();
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Parquet file (", file_name,
                ") corrupted: uncompressed page size mismatch (expected ",
                page_hdr.uncompressed_page_size, ", actual: ", page_body_size,
                ")"));
      // LCOV_EXCL_STOP
    }
    ReadData(block->ptr, page_body_size, page_hdr.type);
    return;
  }

  // copy repeats & defines as-is because FOR SOME REASON they are uncompressed.
  // the page sizes are already validated >= 0 by the caller, but the level
  // lengths are not, so guard them here. with all four i32 header fields
  // non-negative, the sum below cannot overflow once widened to uint64_t, and
  // the uint64_t casts in the comparisons below are safe.
  if (page_hdr.data_page_header_v2.repetition_levels_byte_length < 0 ||
      page_hdr.data_page_header_v2.definition_levels_byte_length < 0) {
    // LCOV_EXCL_START
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Failed to read file \"", Reader().GetFileName(),
              "\": header inconsistency, repetition_levels_byte_length and "
              "definition_levels_byte_length must be >= 0"));
    // LCOV_EXCL_STOP
  }
  uint64_t uncompressed_bytes =
    static_cast<uint64_t>(
      page_hdr.data_page_header_v2.repetition_levels_byte_length) +
    page_hdr.data_page_header_v2.definition_levels_byte_length;
  if (uncompressed_bytes >
      static_cast<uint64_t>(page_hdr.uncompressed_page_size)) {
    // LCOV_EXCL_START
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "Failed to read file \"", Reader().GetFileName(),
        "\": header inconsistency, uncompressed_page_size needs to be larger "
        "than repetition_levels_byte_length + definition_levels_byte_length"));
    // LCOV_EXCL_STOP
  }
  if (page_body_size < uncompressed_bytes) {
    // LCOV_EXCL_START
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("Failed to read file \"", Reader().GetFileName(),
              "\": header inconsistency, compressed_page_size is smaller than "
              "repetition_levels_byte_length + definition_levels_byte_length"));
    // LCOV_EXCL_STOP
  }

  ResizeableBuffer page_buffer;
  const_data_ptr_t compressed = nullptr;
  if (is_encrypted) {
    page_buffer.resize(GetAllocator(), page_body_size + 1);
    ReadData(page_buffer.ptr, page_body_size, page_hdr.type);
    memcpy(block->ptr, page_buffer.ptr, uncompressed_bytes);
    compressed = page_buffer.ptr + uncompressed_bytes;
  } else {
    ReadData(block->ptr, uncompressed_bytes, page_hdr.type);
  }

  auto compressed_bytes = page_body_size - uncompressed_bytes;

  if (compressed_bytes == 0 &&
      static_cast<uint64_t>(page_hdr.uncompressed_page_size) >
        uncompressed_bytes) {
    // LCOV_EXCL_START
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to read file \"", Reader().GetFileName(),
                            "\": header inconsistency, compressed_page_size is "
                            "too small for the declared value region"));
    // LCOV_EXCL_STOP
  }

  if (compressed_bytes > 0) {
    if (!compressed) {
      compressed = BorrowData(compressed_bytes);
    }
    if (!compressed) {
      page_buffer.resize(GetAllocator(), compressed_bytes);
      ReadData(page_buffer.ptr, compressed_bytes, page_hdr.type);
      compressed = page_buffer.ptr;
    }
    DecompressInternal(chunk->meta_data.codec, compressed, compressed_bytes,
                       block->ptr + uncompressed_bytes,
                       page_hdr.uncompressed_page_size - uncompressed_bytes);
  }
}

void ColumnReader::AllocateBlock(idx_t size) {
  if (!block || block.use_count() > 1) {
    block = std::make_shared<ResizeableBuffer>(GetAllocator(), size + 1);
  } else {
    std::atomic_thread_fence(std::memory_order_acquire);
    block->reset();
    block->resize(GetAllocator(), size + 1);
  }
  block->ptr[size] = 0;
  block->len = size;
}

uint32_t ColumnReader::PageBodySize(const PageHeader& page_hdr) const {
  const auto size = NumericCast<uint32_t>(page_hdr.compressed_page_size);
  if (!is_encrypted || aad_crypto_metadata.IsEmpty()) {
    return size;
  }
  // If there is a file aad (identifier), this means that the Encrypted file
  // is written by Arrow Arrow adds the bytes for encryption (len + nonce +
  // tag) to the compressed page size
  if (size < ParquetCrypto::FRAMING_BYTES) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Parquet file (", reader.GetFileName(),
                            ") corrupted: compressed page size ",
                            page_hdr.compressed_page_size,
                            " is smaller than its encryption framing"));
  }
  return size - ParquetCrypto::FRAMING_BYTES;
}

uint32_t ColumnReader::StoredPageSize(const PageHeader& page_hdr) const {
  return is_encrypted ? PageBodySize(page_hdr) + ParquetCrypto::FRAMING_BYTES
                      : NumericCast<uint32_t>(page_hdr.compressed_page_size);
}

void ColumnReader::PreparePage(PageHeader& page_hdr) {
  AllocateBlock(page_hdr.uncompressed_page_size);
  const auto compressed_page_size = PageBodySize(page_hdr);

  if (chunk->meta_data.codec == CompressionCodec::UNCOMPRESSED) {
    if (compressed_page_size !=
        NumericCast<uint32_t>(page_hdr.uncompressed_page_size)) {
      // LCOV_EXCL_START
      const auto& file_name = Reader().GetFileName();
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Parquet file (", file_name,
                ") corrupted: uncompressed page size mismatch (expected ",
                page_hdr.uncompressed_page_size,
                ", actual: ", compressed_page_size, ")"));
      // LCOV_EXCL_STOP
    }
    ReadData(block->ptr, compressed_page_size, page_hdr.type);
    return;
  }

  ResizeableBuffer compressed_buffer;
  auto compressed = BorrowData(compressed_page_size);
  if (!compressed) {
    compressed_buffer.resize(GetAllocator(), compressed_page_size + 1);
    ReadData(compressed_buffer.ptr, compressed_page_size, page_hdr.type);
    compressed = compressed_buffer.ptr;
  }
  DecompressInternal(chunk->meta_data.codec, compressed, compressed_page_size,
                     block->ptr, page_hdr.uncompressed_page_size);
}

void ColumnReader::DecompressInternal(CompressionCodec::type codec,
                                      const_data_ptr_t src, idx_t src_size,
                                      data_ptr_t dst, idx_t dst_size) {
  if (codec == CompressionCodec::UNCOMPRESSED) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Parquet data unexpectedly uncompressed"));
  }
  BlockCodec block_codec;
  if (!TryGetParquetBlockCodec(codec, block_codec)) {  // LCOV_EXCL_START
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to read file \"", Reader().GetFileName(),
                            "\": Unsupported compression codec \"",
                            duckdb_parquet::to_string(codec),
                            "\". Supported options are uncompressed, brotli, "
                            "gzip, lz4_raw, snappy or zstd"));
  }  // LCOV_EXCL_STOP
  std::string error;
  if (!decompressor.TryDecompress(block_codec, src, src_size, dst, dst_size,
                                  error)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to read file \"", Reader().GetFileName(),
                            "\": ", duckdb_parquet::to_string(codec),
                            " decompression failure: ", error));
  }
}

void ColumnReader::PrepareDataPage(PageHeader& page_hdr) {
  if (page_hdr.type == PageType::DATA_PAGE &&
      !page_hdr.__isset.data_page_header) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to read file \"", Reader().GetFileName(),
                            "\": Missing data page header from data page"));
  }
  if (page_hdr.type == PageType::DATA_PAGE_V2 &&
      !page_hdr.__isset.data_page_header_v2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to read file \"", Reader().GetFileName(),
                            "\": Missing data page header from data page v2"));
  }

  bool is_v1 = page_hdr.type == PageType::DATA_PAGE;
  bool is_v2 = page_hdr.type == PageType::DATA_PAGE_V2;
  auto& v1_header = page_hdr.data_page_header;
  auto& v2_header = page_hdr.data_page_header_v2;

  page_rows_available = is_v1 ? v1_header.num_values : v2_header.num_values;
  auto page_encoding = is_v1 ? v1_header.encoding : v2_header.encoding;

  if (HasRepeats()) {
    uint32_t rep_length =
      is_v1 ? block->read<uint32_t>() : v2_header.repetition_levels_byte_length;
    block->available(rep_length);
    repeated_decoder = std::make_unique<RleBpDecoder>(
      block->ptr, rep_length,
      RleBpDecoder::ComputeBitWidthFromMaxValue(MaxRepeat()));
    block->inc(rep_length);
  } else if (is_v2 && v2_header.repetition_levels_byte_length > 0) {
    block->inc(v2_header.repetition_levels_byte_length);
  }

  if (HasDefines()) {
    uint32_t def_length =
      is_v1 ? block->read<uint32_t>() : v2_header.definition_levels_byte_length;
    block->available(def_length);
    defined_decoder = std::make_unique<RleBpDecoder>(
      block->ptr, def_length,
      RleBpDecoder::ComputeBitWidthFromMaxValue(MaxDefine()));
    block->inc(def_length);
  } else if (is_v2 && v2_header.definition_levels_byte_length > 0) {
    block->inc(v2_header.definition_levels_byte_length);
  }

  switch (page_encoding) {
    case Encoding::RLE_DICTIONARY:
    case Encoding::PLAIN_DICTIONARY: {
      encoding = ColumnEncoding::DICTIONARY;
      dictionary_decoder.InitializePage();
      break;
    }
    case Encoding::RLE: {
      encoding = ColumnEncoding::RLE;
      rle_decoder.InitializePage();
      break;
    }
    case Encoding::DELTA_BINARY_PACKED: {
      encoding = ColumnEncoding::DELTA_BINARY_PACKED;
      delta_binary_packed_decoder.InitializePage();
      break;
    }
    case Encoding::DELTA_LENGTH_BYTE_ARRAY: {
      encoding = ColumnEncoding::DELTA_LENGTH_BYTE_ARRAY;
      delta_length_byte_array_decoder.InitializePage();
      break;
    }
    case Encoding::DELTA_BYTE_ARRAY: {
      encoding = ColumnEncoding::DELTA_BYTE_ARRAY;
      delta_byte_array_decoder.InitializePage();
      break;
    }
    case Encoding::BYTE_STREAM_SPLIT: {
      encoding = ColumnEncoding::BYTE_STREAM_SPLIT;
      byte_stream_split_decoder.InitializePage();
      break;
    }
    case Encoding::PLAIN:
      // nothing to do here, will be read directly below
      encoding = ColumnEncoding::PLAIN;
      PlainPage(*block);
      break;

    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Failed to read file \"", Reader().GetFileName(),
                              "\": Unsupported page encoding"));
  }
}

void ColumnReader::BeginRead(data_ptr_t define_out, data_ptr_t repeat_out) {
  // we need to reset the location because multiple column readers share the
  // same transport
  auto& trans = *transport;
  trans.SetLocation(chunk_read_offset);

  // Perform any skips that were not applied yet.
  if (define_out && repeat_out) {
    ApplyPendingSkips(define_out, repeat_out);
  }
}

idx_t ColumnReader::ReadPageHeaders(idx_t max_read,
                                    optional_ptr<const TableFilter> filter,
                                    optional_ptr<TableFilterState> filter_state,
                                    idx_t rows_to_skip) {
  while (page_rows_available == 0) {
    PrepareRead(filter, filter_state, rows_to_skip);
    page_ordinal++;
  }
  return std::min<idx_t>(std::min<idx_t>(max_read, page_rows_available),
                         STANDARD_VECTOR_SIZE);
}

bool ColumnReader::PrepareRead(idx_t read_now, data_ptr_t define_out,
                               data_ptr_t repeat_out, idx_t result_offset) {
  D_ASSERT(block);

  D_ASSERT(read_now + result_offset <= STANDARD_VECTOR_SIZE);
  D_ASSERT(!page_is_filtered_out);

  if (HasRepeats()) {
    D_ASSERT(repeated_decoder);
    repeated_decoder->GetBatch<uint8_t>(repeat_out + result_offset, read_now);
  }

  if (HasDefines()) {
    D_ASSERT(defined_decoder);
    const auto max_define = NumericCast<uint8_t>(MaxDefine());
    if (!HasRepeats() &&
        defined_decoder->HasRepeatedBatch<uint8_t>(read_now, max_define)) {
      // Fast path: no repeats and all valid
      defined_decoder->GetRepeatedBatch<uint8_t>(read_now, max_define);
      return true;
    }
    defined_decoder->GetBatch<uint8_t>(define_out + result_offset, read_now);
    return false;
  }

  return true;  // No defines, so everything is valid
}

void ColumnReader::ReadData(idx_t read_now, data_ptr_t define_out,
                            data_ptr_t repeat_out, Vector& result,
                            idx_t result_offset) {
  // flatten the result vector if required
  if (result_offset != 0 && result.GetVectorType() != VectorType::FLAT_VECTOR) {
    result.Flatten();
    result.Reserve(STANDARD_VECTOR_SIZE);
  }
  if (page_is_filtered_out) {
    // page is filtered out - emit NULL for any rows
    auto& validity = FlatVector::ValidityMutable(result);
    for (idx_t i = 0; i < read_now; i++) {
      validity.SetInvalid(result_offset + i);
    }
    page_rows_available -= read_now;
    return;
  }
  // read the defines/repeats
  const auto all_valid =
    PrepareRead(read_now, define_out, repeat_out, result_offset);
  if (!IsRoot() && AllValuesAreNull()) {
    // every value is NULL: the parent still needs the define/repeat levels we
    // just read, but there are no values to decode - set the result to NULL and
    // skip the encoding read
    if (result_offset == 0) {
      // we own the entire vector - emit a constant NULL
      ConstantVector::SetNull(result, count_t(read_now));
    } else {
      for (idx_t i = 0; i < read_now; i++) {
        FlatVector::SetNull(result, result_offset + i, true);
      }
    }
    page_rows_available -= read_now;
    return;
  }
  // read the data according to the encoder
  const auto define_ptr =
    all_valid ? nullptr : static_cast<uint8_t*>(define_out);
  switch (encoding) {
    case ColumnEncoding::DICTIONARY:
      dictionary_decoder.Read(define_ptr, read_now, result, result_offset);
      break;
    case ColumnEncoding::DELTA_BINARY_PACKED:
      delta_binary_packed_decoder.Read(define_ptr, read_now, result,
                                       result_offset);
      break;
    case ColumnEncoding::RLE:
      rle_decoder.Read(define_ptr, read_now, result, result_offset);
      break;
    case ColumnEncoding::DELTA_LENGTH_BYTE_ARRAY:
      delta_length_byte_array_decoder.Read(block, define_ptr, read_now, result,
                                           result_offset);
      break;
    case ColumnEncoding::DELTA_BYTE_ARRAY:
      delta_byte_array_decoder.Read(define_ptr, read_now, result,
                                    result_offset);
      break;
    case ColumnEncoding::BYTE_STREAM_SPLIT:
      byte_stream_split_decoder.Read(define_ptr, read_now, result,
                                     result_offset);
      break;
    default:
      Plain(block, define_ptr, read_now, result_offset, result);
      break;
  }
  page_rows_available -= read_now;
}

void ColumnReader::FinishRead(idx_t read_count) {
  auto& trans = *transport;
  chunk_read_offset = trans.GetLocation();

  group_rows_available -= read_count;
}

idx_t ColumnReader::ReadInternal(ColumnReaderInput& input, Vector& result) {
  idx_t result_offset = 0;

  auto& num_values = input.num_values;
  auto& define_out = input.define_out;
  auto& repeat_out = input.repeat_out;

  auto to_read = num_values;
  D_ASSERT(to_read <= STANDARD_VECTOR_SIZE);

  while (to_read > 0) {
    auto read_now = ReadPageHeaders(to_read);

    ReadData(read_now, define_out, repeat_out, result, result_offset);

    result_offset += read_now;
    to_read -= read_now;
  }
  FinishRead(num_values);

  if (result.GetVectorType() == VectorType::FLAT_VECTOR) {
    FlatVector::SetSize(result, num_values);
  }

  return num_values;
}

idx_t ColumnReader::Read(ColumnReaderInput& input, Vector& result) {
  if (IsRoot() && AllValuesAreNull()) {
    // a top-level column that is entirely NULL - emit a constant NULL vector
    // without reading anything. (nested columns are handled in ReadData: they
    // still need to emit their define/repeat levels)
    ConstantVector::SetNull(result, count_t(input.num_values));
    return input.num_values;
  }
  BeginRead(input.define_out, input.repeat_out);
  return ReadInternal(input, result);
}

void ColumnReader::Select(ColumnReaderInput& input, Vector& result,
                          const SelectionVector& sel,
                          idx_t approved_tuple_count) {
  auto& num_values = input.num_values;
  if (SupportsDirectSelect() && approved_tuple_count < num_values &&
      !(IsRoot() && AllValuesAreNull())) {
    DirectSelect(input, result, sel, approved_tuple_count);
    return;
  }
  const auto rows_read = Read(input, result);
  if (rows_read != num_values) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to read file \"", Reader().GetFileName(),
                            "\": column \"", Schema().name, "\" has ",
                            rows_read, " rows instead of ", num_values));
  }
}

void ColumnReader::DirectSelect(ColumnReaderInput& input, Vector& result,
                                const SelectionVector& sel,
                                idx_t approved_tuple_count) {
  auto& num_values = input.num_values;
  auto& define_out = input.define_out;
  auto& repeat_out = input.repeat_out;

  auto to_read = num_values;

  // prepare the first read if we haven't yet
  BeginRead(define_out, repeat_out);
  SelectionVector page_sel(STANDARD_VECTOR_SIZE);
  idx_t result_offset = 0;
  idx_t selected = 0;
  while (result_offset < to_read) {
    const auto read_now = ReadPageHeaders(to_read - result_offset);
    const auto first = selected;
    for (; selected < approved_tuple_count &&
           sel.get_index(selected) < result_offset + read_now;
         selected++) {
      page_sel.set_index(selected - first,
                         sel.get_index(selected) - result_offset);
    }
    if (encoding != ColumnEncoding::PLAIN || page_is_filtered_out ||
        (!IsRoot() && AllValuesAreNull())) {
      ReadData(read_now, define_out, repeat_out, result, result_offset);
    } else {
      if (result_offset != 0 &&
          result.GetVectorType() != VectorType::FLAT_VECTOR) {
        result.Flatten();
        result.Reserve(STANDARD_VECTOR_SIZE);
      }
      const auto all_valid =
        PrepareRead(read_now, define_out, repeat_out, result_offset);
      const auto define_ptr =
        all_valid ? nullptr : static_cast<uint8_t*>(define_out) + result_offset;
      PlainSelect(block, define_ptr, read_now, result, page_sel,
                  selected - first, result_offset);
      page_rows_available -= read_now;
    }
    result_offset += read_now;
  }
  FinishRead(to_read);
  if (result.GetVectorType() == VectorType::FLAT_VECTOR) {
    FlatVector::SetSize(result, to_read);
  }
}

void ColumnReader::Filter(ColumnReaderInput& input, Vector& result,
                          const TableFilter& filter,
                          TableFilterState& filter_state, SelectionVector& sel,
                          idx_t& approved_tuple_count, bool is_first_filter) {
  auto& num_values = input.num_values;
  if (SupportsDirectFilter() && is_first_filter &&
      !(IsRoot() && AllValuesAreNull())) {
    DirectFilter(input, result, filter, filter_state, sel,
                 approved_tuple_count);
    return;
  }
  Select(input, result, sel, approved_tuple_count);
  ApplyFilter(result, filter, filter_state, num_values, sel,
              approved_tuple_count);
}

void ColumnReader::DirectFilter(ColumnReaderInput& input, Vector& result,
                                const TableFilter& filter,
                                TableFilterState& filter_state,
                                SelectionVector& sel,
                                idx_t& approved_tuple_count) {
  auto& num_values = input.num_values;
  auto& define_out = input.define_out;
  auto& repeat_out = input.repeat_out;

  auto to_read = num_values;
  dictionary_decoder.ResetFilter(filter_state);

  // prepare the first read if we haven't yet
  BeginRead(define_out, repeat_out);
  auto read_now = ReadPageHeaders(to_read, &filter, &filter_state);

  // we can only push the filter into the decoder if we are reading the ENTIRE
  // vector in one go
  if (encoding == ColumnEncoding::DICTIONARY && read_now == to_read &&
      dictionary_decoder.HasFilter(filter_state)) {
    if (page_is_filtered_out) {
      // the page has been filtered out entirely - skip
      approved_tuple_count = 0;
    } else {
      // Push filter into dictionary directly
      // read the defines/repeats
      const auto all_valid = PrepareRead(read_now, define_out, repeat_out, 0);
      const auto define_ptr =
        all_valid ? nullptr : static_cast<uint8_t*>(define_out);
      dictionary_decoder.Filter(define_ptr, read_now, result, sel,
                                approved_tuple_count);
    }
    page_rows_available -= read_now;
    FinishRead(to_read);
    return;
  }
  if (encoding == ColumnEncoding::PLAIN && read_now == to_read &&
      !page_is_filtered_out && !HasRepeats() && PlainFilters(filter)) {
    const auto all_valid = PrepareRead(read_now, define_out, repeat_out, 0);
    const auto define_ptr =
      all_valid ? nullptr : static_cast<uint8_t*>(define_out);
    PlainFilter(block, define_ptr, read_now, result, sel, approved_tuple_count);
    page_rows_available -= read_now;
    FinishRead(to_read);
    return;
  }
  // fallback to regular read + filter
  ReadInternal(input, result);
  ApplyFilter(result, filter, filter_state, num_values, sel,
              approved_tuple_count);
}

void ColumnReader::ApplyFilter(Vector& v, const TableFilter& filter,
                               TableFilterState& filter_state, idx_t scan_count,
                               SelectionVector& sel,
                               idx_t& approved_tuple_count) {
  FlatVector::SetSize(v, count_t(scan_count));
  filter_state.executor->FilterSelection(sel, v, scan_count,
                                         approved_tuple_count);
}

void ColumnReader::Skip(idx_t num_values) { pending_skips += num_values; }

void ColumnReader::ApplyPendingSkips(data_ptr_t define_out,
                                     data_ptr_t repeat_out) {
  if (pending_skips == 0) {
    return;
  }
  idx_t num_values = pending_skips;
  pending_skips = 0;

  auto to_skip = num_values;
  data_t skip_defines[STANDARD_VECTOR_SIZE] = {};
  data_t skip_repeats[STANDARD_VECTOR_SIZE];
  data_ptr_t skip_define_out = HasDefines() ? skip_defines : define_out;
  data_ptr_t skip_repeat_out = HasRepeats() ? skip_repeats : repeat_out;
  // start reading but do not apply skips (we are skipping now)
  BeginRead(nullptr, nullptr);

  while (to_skip > 0) {
    auto skip_now = ReadPageHeaders(to_skip, nullptr, nullptr, to_skip);
    if (page_is_filtered_out) {
      // the page has been filtered out entirely - skip
      page_rows_available -= skip_now;
      to_skip -= skip_now;
      continue;
    }
    const auto all_valid =
      PrepareRead(skip_now, skip_define_out, skip_repeat_out, 0);

    const auto define_ptr =
      all_valid ? nullptr : static_cast<uint8_t*>(skip_define_out);
    switch (encoding) {
      case ColumnEncoding::DICTIONARY:
        dictionary_decoder.Skip(define_ptr, skip_now);
        break;
      case ColumnEncoding::DELTA_BINARY_PACKED:
        delta_binary_packed_decoder.Skip(define_ptr, skip_now);
        break;
      case ColumnEncoding::RLE:
        rle_decoder.Skip(define_ptr, skip_now);
        break;
      case ColumnEncoding::DELTA_LENGTH_BYTE_ARRAY:
        delta_length_byte_array_decoder.Skip(define_ptr, skip_now);
        break;
      case ColumnEncoding::DELTA_BYTE_ARRAY:
        delta_byte_array_decoder.Skip(define_ptr, skip_now);
        break;
      case ColumnEncoding::BYTE_STREAM_SPLIT:
        byte_stream_split_decoder.Skip(define_ptr, skip_now);
        break;
      default:
        PlainSkip(*block, define_ptr, skip_now);
        break;
    }
    page_rows_available -= skip_now;
    to_skip -= skip_now;
  }
  FinishRead(num_values);
}

//===--------------------------------------------------------------------===//
// Create Column Reader
//===--------------------------------------------------------------------===//
template<typename T>
static std::unique_ptr<ColumnReader> CreateDecimalReader(
  const ParquetReader& reader, const ParquetColumnSchema& schema) {
  switch (schema.type.InternalType()) {
    case PhysicalType::INT16:
      return std::make_unique<
        TemplatedColumnReader<int16_t, TemplatedParquetValueConversion<T>>>(
        reader, schema);
    case PhysicalType::INT32:
      return std::make_unique<
        TemplatedColumnReader<int32_t, TemplatedParquetValueConversion<T>>>(
        reader, schema);
    case PhysicalType::INT64:
      return std::make_unique<
        TemplatedColumnReader<int64_t, TemplatedParquetValueConversion<T>>>(
        reader, schema);
    case PhysicalType::INT128:
      return std::make_unique<
        TemplatedColumnReader<hugeint_t, TemplatedParquetValueConversion<T>>>(
        reader, schema);
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Unimplemented internal type for CreateDecimalReader"));
  }
}

static_assert(ParquetTimestampLogicalType(ParquetExtraTypeInfo::UNIT_NS) !=
              LogicalTypeId::TIMESTAMP);
static_assert(ParquetTimestampTzLogicalType(ParquetExtraTypeInfo::UNIT_NS) !=
              LogicalTypeId::TIMESTAMP_TZ);

static_assert(
  ParquetTimestampLogicalType(ParquetExtraTypeInfo::IMPALA_TIMESTAMP) !=
  LogicalTypeId::TIMESTAMP_NS);
static_assert(
  ParquetTimestampTzLogicalType(ParquetExtraTypeInfo::IMPALA_TIMESTAMP) !=
  LogicalTypeId::TIMESTAMP_TZ_NS);
static_assert(ParquetTimestampLogicalType(ParquetExtraTypeInfo::UNIT_MS) !=
              LogicalTypeId::TIMESTAMP_NS);
static_assert(ParquetTimestampTzLogicalType(ParquetExtraTypeInfo::UNIT_MS) !=
              LogicalTypeId::TIMESTAMP_TZ_NS);
static_assert(ParquetTimestampLogicalType(ParquetExtraTypeInfo::UNIT_MICROS) !=
              LogicalTypeId::TIMESTAMP_NS);
static_assert(
  ParquetTimestampTzLogicalType(ParquetExtraTypeInfo::UNIT_MICROS) !=
  LogicalTypeId::TIMESTAMP_TZ_NS);

static_assert(ParquetTimeLogicalType(ParquetExtraTypeInfo::UNIT_NS) !=
              LogicalTypeId::TIME);
static_assert(ParquetTimeLogicalType(ParquetExtraTypeInfo::UNIT_MS) !=
              LogicalTypeId::TIME_NS);
static_assert(ParquetTimeLogicalType(ParquetExtraTypeInfo::UNIT_MICROS) !=
              LogicalTypeId::TIME_NS);

std::unique_ptr<ColumnReader> ColumnReader::CreateReader(
  const ParquetReader& reader, const ParquetColumnSchema& schema) {
  switch (schema.type.id()) {
    case LogicalTypeId::BOOLEAN:
      return std::make_unique<BooleanColumnReader>(reader, schema);
    case LogicalTypeId::UTINYINT:
      return std::make_unique<TemplatedColumnReader<
        uint8_t, TemplatedParquetValueConversion<uint32_t>>>(reader, schema);
    case LogicalTypeId::USMALLINT:
      return std::make_unique<TemplatedColumnReader<
        uint16_t, TemplatedParquetValueConversion<uint32_t>>>(reader, schema);
    case LogicalTypeId::UINTEGER:
      return std::make_unique<TemplatedColumnReader<
        uint32_t, TemplatedParquetValueConversion<uint32_t>>>(reader, schema);
    case LogicalTypeId::UBIGINT:
      return std::make_unique<TemplatedColumnReader<
        uint64_t, TemplatedParquetValueConversion<uint64_t>>>(reader, schema);
    case LogicalTypeId::TINYINT:
      return std::make_unique<TemplatedColumnReader<
        int8_t, TemplatedParquetValueConversion<int32_t>>>(reader, schema);
    case LogicalTypeId::SMALLINT:
      return std::make_unique<TemplatedColumnReader<
        int16_t, TemplatedParquetValueConversion<int32_t>>>(reader, schema);
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::DATE:
      return std::make_unique<TemplatedColumnReader<
        int32_t, TemplatedParquetValueConversion<int32_t>>>(reader, schema);
    case LogicalTypeId::BIGINT:
      return std::make_unique<TemplatedColumnReader<
        int64_t, TemplatedParquetValueConversion<int64_t>>>(reader, schema);
    case LogicalTypeId::FLOAT:
      if (schema.type_info == ParquetExtraTypeInfo::FLOAT16) {
        return std::make_unique<
          CallbackColumnReader<uint16_t, float, Float16ToFloat32>>(reader,
                                                                   schema);
      }
      return std::make_unique<
        TemplatedColumnReader<float, TemplatedParquetValueConversion<float>>>(
        reader, schema);
    case LogicalTypeId::DOUBLE:
      if (schema.type_info == ParquetExtraTypeInfo::DECIMAL_BYTE_ARRAY) {
        return ParquetDecimalUtils::CreateReader(reader, schema);
      }
      return std::make_unique<
        TemplatedColumnReader<double, TemplatedParquetValueConversion<double>>>(
        reader, schema);
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      switch (schema.type_info) {
        case ParquetExtraTypeInfo::IMPALA_TIMESTAMP:
          return std::make_unique<CallbackColumnReader<
            Int96, timestamp_t, ImpalaTimestampToTimestamp>>(reader, schema);
        case ParquetExtraTypeInfo::UNIT_MS:
          return std::make_unique<CallbackColumnReader<
            int64_t, timestamp_t, ParquetTimestampMsToTimestamp>>(reader,
                                                                  schema);
        case ParquetExtraTypeInfo::UNIT_MICROS:
          return std::make_unique<TemplatedColumnReader<
            int64_t, TemplatedParquetValueConversion<int64_t>>>(reader, schema);
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("TIMESTAMP requires type info"));
      }
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      switch (schema.type_info) {
        case ParquetExtraTypeInfo::UNIT_NS:
          return std::make_unique<TemplatedColumnReader<
            int64_t, TemplatedParquetValueConversion<int64_t>>>(reader, schema);
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("TIMESTAMP_NS requires type info"));
      }
    case LogicalTypeId::TIME:
      switch (schema.type_info) {
        case ParquetExtraTypeInfo::UNIT_MS:
          return std::make_unique<
            CallbackColumnReader<int32_t, dtime_t, ParquetMsIntToTime>>(reader,
                                                                        schema);
        case ParquetExtraTypeInfo::UNIT_MICROS:
          return std::make_unique<
            CallbackColumnReader<int64_t, dtime_t, ParquetIntToTime>>(reader,
                                                                      schema);
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("TIME requires type info"));
      }
    case LogicalTypeId::TIME_NS:
      switch (schema.type_info) {
        case ParquetExtraTypeInfo::UNIT_NS:
          return std::make_unique<
            CallbackColumnReader<int64_t, dtime_ns_t, ParquetIntToTimeNs>>(
            reader, schema);
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("TIME requires type info"));
      }
    case LogicalTypeId::TIME_TZ:
      switch (schema.type_info) {
        case ParquetExtraTypeInfo::UNIT_MS:
          return std::make_unique<
            CallbackColumnReader<int32_t, dtime_tz_t, ParquetIntToTimeMsTZ>>(
            reader, schema);
        case ParquetExtraTypeInfo::UNIT_MICROS:
          return std::make_unique<
            CallbackColumnReader<int64_t, dtime_tz_t, ParquetIntToTimeTZ>>(
            reader, schema);
        case ParquetExtraTypeInfo::UNIT_NS:
          return std::make_unique<
            CallbackColumnReader<int64_t, dtime_tz_t, ParquetIntToTimeNsTZ>>(
            reader, schema);
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("TIME_TZ requires type info"));
      }
    case LogicalTypeId::BLOB:
    case LogicalTypeId::VARCHAR:
      return std::make_unique<StringColumnReader>(reader, schema);
    case LogicalTypeId::DECIMAL:
      // we have to figure out what kind of int we need
      switch (schema.type_info) {
        case ParquetExtraTypeInfo::DECIMAL_INT32:
          return CreateDecimalReader<int32_t>(reader, schema);
        case ParquetExtraTypeInfo::DECIMAL_INT64:
          return CreateDecimalReader<int64_t>(reader, schema);
        case ParquetExtraTypeInfo::DECIMAL_BYTE_ARRAY:
          return ParquetDecimalUtils::CreateReader(reader, schema);
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                          ERR_MSG("Unrecognized Parquet type for Decimal"));
      }
    case LogicalTypeId::UUID:
      return std::make_unique<UUIDColumnReader>(reader, schema);
    case LogicalTypeId::INTERVAL:
      return std::make_unique<IntervalColumnReader>(reader, schema);
    case LogicalTypeId::SQLNULL:
      return std::make_unique<NullColumnReader>(reader, schema);
    default:
      break;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(schema.type.ToString()));
}

}  // namespace duckdb
