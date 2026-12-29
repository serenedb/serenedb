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

#include "server/formats/parquet/decoder/rle.hpp"

#include <algorithm>
#include <memory>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/formats/parquet/reader/templated.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

class Vector;

RLEDecoder::RLEDecoder(ColumnReader& reader)
  : reader(reader), decoded_data_buffer(reader.encoding_buffers[0]) {}

void RLEDecoder::InitializePage() {
  if (reader.Type().id() != LogicalTypeId::BOOLEAN) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("RLE encoding is only supported for boolean data"));
  }
  auto& block = reader.block;
  block->inc(sizeof(uint32_t));
  rle_decoder = std::make_unique<RleBpDecoder>(block->ptr, block->len, 1);
}

void RLEDecoder::Read(uint8_t* defines, idx_t read_count, Vector& result,
                      idx_t result_offset) {
  // RLE encoding for boolean
  D_ASSERT(reader.Type().id() == LogicalTypeId::BOOLEAN);
  idx_t valid_count = reader.GetValidCount(defines, read_count, result_offset);
  decoded_data_buffer.reset();
  decoded_data_buffer.resize(reader.reader.allocator,
                             sizeof(bool) * valid_count);
  rle_decoder->GetBatch<uint8_t>(decoded_data_buffer.ptr, valid_count);
  reader.PlainTemplated<bool, TemplatedParquetValueConversion<bool>>(
    decoded_data_buffer, defines, read_count, result_offset, result);
}

void RLEDecoder::Skip(uint8_t* defines, idx_t skip_count) {
  idx_t valid_count = reader.GetValidCount(defines, skip_count);
  rle_decoder->Skip(valid_count);
}

}  // namespace duckdb
