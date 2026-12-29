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

#include "server/formats/parquet/decoder/delta_byte_array.hpp"

#include <string.h>

#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/string_copy.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/encoding/dbp_decoder.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

class Allocator;
class Vector;

DeltaByteArrayDecoder::DeltaByteArrayDecoder(ColumnReader& reader)
  : reader(reader) {}

void DeltaByteArrayDecoder::ReadDbpData(Allocator& allocator,
                                        ResizeableBuffer& buffer,
                                        ResizeableBuffer& result_buffer,
                                        idx_t& value_count) {
  DbpDecoder decoder(buffer.ptr, buffer.len);
  value_count = decoder.TotalValues();
  result_buffer.reset();
  // value_count is read from the file, so the buffer size can overflow on a
  // corrupt input
  idx_t result_size;
  if (!TryMultiplyOperator::Operation<idx_t, idx_t, idx_t>(
        value_count, sizeof(uint32_t), result_size)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("DELTA_BYTE_ARRAY value count is too large - corrupt file?"));
  }
  result_buffer.resize(allocator, result_size);
  decoder.GetBatch<uint32_t>(result_buffer.ptr, value_count);
  decoder.Finalize();
  buffer.inc(buffer.len - decoder.BufferPtr().len);
}

void DeltaByteArrayDecoder::InitializePage() {
  auto& schema = reader.Schema();
  if (schema.parquet_type != duckdb_parquet::Type::BYTE_ARRAY &&
      schema.parquet_type != duckdb_parquet::Type::FIXED_LEN_BYTE_ARRAY) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("DELTA_BYTE_ARRAY encoding is only supported for "
                            "BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY data"));
  }
  auto& block = *reader.block;
  auto& allocator = reader.reader.allocator;
  idx_t prefix_count, suffix_count;
  auto& prefix_buffer = reader.encoding_buffers[0];
  auto& suffix_buffer = reader.encoding_buffers[1];
  ReadDbpData(allocator, block, prefix_buffer, prefix_count);
  ReadDbpData(allocator, block, suffix_buffer, suffix_count);
  if (prefix_count != suffix_count) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("DELTA_BYTE_ARRAY - prefix and suffix counts are "
                            "different - corrupt file?"));
  }

  auto prefix_data = reinterpret_cast<uint32_t*>(prefix_buffer.ptr);
  auto suffix_data = reinterpret_cast<uint32_t*>(suffix_buffer.ptr);

  // Allocate the plain data buffer per page
  plain_data = std::make_shared<ResizeableBuffer>();

  if (prefix_count == 0) {
    plain_data->resize(allocator, 0);
    return;
  }

  // Decode DELTA_BYTE_ARRAY into plain Parquet page format
  // Plain format for BYTE_ARRAY: [4-byte length][data] repeated
  // Plain format for FIXED_LEN_BYTE_ARRAY: [data] repeated (no length prefix)
  bool is_fixed_len =
    (schema.parquet_type == duckdb_parquet::Type::FIXED_LEN_BYTE_ARRAY);
  idx_t fixed_len = is_fixed_len ? schema.type_length : 0;

  idx_t total_size = 0;
  idx_t total_suffix = 0;
  idx_t max_len = 0;
  idx_t prev_len = 0;
  bool prefix_too_long = false;
  for (idx_t i = 0; i < prefix_count; i++) {
    const idx_t prefix_len = prefix_data[i];
    const idx_t suffix_len = suffix_data[i];
    const auto len = prefix_len + suffix_len;
    prefix_too_long |= prefix_len > prev_len;
    total_size += len;
    total_suffix += suffix_len;
    max_len = std::max(max_len, len);
    prev_len = len;
  }
  constexpr idx_t kMaxLength = std::numeric_limits<uint32_t>::max();
  if (max_len >= kMaxLength || prefix_count > kMaxLength) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG(
        "DELTA_BYTE_ARRAY - value length is out of range - corrupt file?"));
  }
  if (is_fixed_len &&
      (max_len != fixed_len || total_size != prefix_count * fixed_len)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("DELTA_BYTE_ARRAY on FIXED_LEN_BYTE_ARRAY: "
                            "decoded length does not match type length"));
  }
  if (prefix_too_long) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("DELTA_BYTE_ARRAY - prefix is out of range - corrupt file?"));
  }
  block.available(total_suffix);
  if (!is_fixed_len) {
    total_size += prefix_count * sizeof(uint32_t);
  }
  plain_data->resize(allocator, total_size + STRING_COPY_SLACK);
  plain_data->len = total_size;

  auto output = plain_data->ptr;
  const_data_ptr_t previous = output;
  auto suffix = const_char_ptr_cast(block.ptr);
  for (idx_t i = 0; i < prefix_count; i++) {
    const idx_t prefix_len = prefix_data[i];
    const idx_t suffix_len = suffix_data[i];
    if (!is_fixed_len) {
      Store<uint32_t>(static_cast<uint32_t>(prefix_len + suffix_len), output);
      output += sizeof(uint32_t);
    }
    if (prefix_len <= STRING_COPY_SLACK) [[likely]] {
      memmove(output, previous, STRING_COPY_SLACK);
    } else {
      memcpy(output, previous, prefix_len);
    }
    CopyBytesWithSlack(output + prefix_len, suffix, suffix_len);
    previous = output;
    output += prefix_len + suffix_len;
    suffix += suffix_len;
  }
  block.unsafe_inc(total_suffix);
}

void DeltaByteArrayDecoder::Read(uint8_t* defines, idx_t read_count,
                                 Vector& result, idx_t result_offset) {
  reader.Plain(plain_data, defines, read_count, result_offset, result);
}

void DeltaByteArrayDecoder::Skip(uint8_t* defines, idx_t skip_count) {
  reader.PlainSkip(*plain_data, defines, skip_count);
}

}  // namespace duckdb
