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

#pragma once

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

/// Decoder for the Byte Stream Split encoding
class BssDecoder {
 public:
  static constexpr std::string_view NAME = "BYTE_STREAM_SPLIT";
  static constexpr bool DECODES_FLOATS = true;

  /// Create a decoder object. buffer/buffer_len is the encoded data.
  BssDecoder(data_ptr_t buffer, uint32_t buffer_len)
    : buffer_(buffer, buffer_len) {}

 public:
  template<typename T>
  void GetBatch(data_ptr_t values_target_ptr, uint32_t batch_size) {
    if (buffer_.len % sizeof(T) != 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Data buffer size for the BYTE_STREAM_SPLIT encoding (",
                buffer_.len, ") should be a multiple of the type size (",
                sizeof(T), ")"));
    }
    uint32_t num_buffer_values = buffer_.len / sizeof(T);

    buffer_.available((value_offset_ + batch_size) * sizeof(T));

    irs::codecs::numeric::Unshuffle(buffer_.ptr + value_offset_,
                                    num_buffer_values, batch_size, sizeof(T),
                                    values_target_ptr);
    value_offset_ += batch_size;
  }

  template<typename T>
  void Skip(uint32_t batch_size) {
    if (buffer_.len % sizeof(T) != 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("Data buffer size for the BYTE_STREAM_SPLIT encoding (",
                buffer_.len, ") should be a multiple of the type size (",
                sizeof(T), ")"));
    }
    buffer_.available((value_offset_ + batch_size) * sizeof(T));
    value_offset_ += batch_size;
  }

 private:
  ByteBuffer buffer_;
  uint32_t value_offset_{0};
};

}  // namespace duckdb
