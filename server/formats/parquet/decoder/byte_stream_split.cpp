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

#include "server/formats/parquet/decoder/byte_stream_split.hpp"

#include <memory>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

class Vector;

ByteStreamSplitDecoder::ByteStreamSplitDecoder(ColumnReader& reader)
  : reader(reader), decoded_data_buffer(reader.encoding_buffers[0]) {}

void ByteStreamSplitDecoder::InitializePage() {
  auto& block = reader.block;
  bss_decoder = std::make_unique<BssDecoder>(block->ptr, block->len);
  block->inc(block->len);
}

void ByteStreamSplitDecoder::Read(uint8_t* defines, idx_t read_count,
                                  Vector& result, idx_t result_offset) {
  idx_t valid_count = reader.GetValidCount(defines, read_count, result_offset);

  auto& allocator = reader.reader.allocator;
  decoded_data_buffer.reset();
  switch (reader.Schema().parquet_type) {
    case duckdb_parquet::Type::FLOAT:
      decoded_data_buffer.resize(allocator, sizeof(float) * valid_count);
      bss_decoder->GetBatch<float>(decoded_data_buffer.ptr, valid_count);
      break;
    case duckdb_parquet::Type::DOUBLE:
      decoded_data_buffer.resize(allocator, sizeof(double) * valid_count);
      bss_decoder->GetBatch<double>(decoded_data_buffer.ptr, valid_count);
      break;
    case duckdb_parquet::Type::INT32:
      decoded_data_buffer.resize(allocator, sizeof(int32_t) * valid_count);
      bss_decoder->GetBatch<int32_t>(decoded_data_buffer.ptr, valid_count);
      break;
    case duckdb_parquet::Type::INT64:
      decoded_data_buffer.resize(allocator, sizeof(int64_t) * valid_count);
      bss_decoder->GetBatch<int64_t>(decoded_data_buffer.ptr, valid_count);
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("BYTE_STREAM_SPLIT encoding is only supported "
                              "for FLOAT, DOUBLE, INT32 or INT64 data"));
  }

  reader.Plain(decoded_data_buffer, defines, read_count, result_offset, result);
}

void ByteStreamSplitDecoder::Skip(uint8_t* defines, idx_t skip_count) {
  idx_t valid_count = reader.GetValidCount(defines, skip_count);
  switch (reader.Schema().parquet_type) {
    case duckdb_parquet::Type::FLOAT:
      bss_decoder->Skip<float>(valid_count);
      break;
    case duckdb_parquet::Type::DOUBLE:
      bss_decoder->Skip<double>(valid_count);
      break;
    case duckdb_parquet::Type::INT32:
      bss_decoder->Skip<int32_t>(valid_count);
      break;
    case duckdb_parquet::Type::INT64:
      bss_decoder->Skip<int64_t>(valid_count);
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("BYTE_STREAM_SPLIT encoding is only supported "
                              "for FLOAT, DOUBLE, INT32 or INT64 data"));
  }
}

}  // namespace duckdb
