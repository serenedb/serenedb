////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/strings/str_cat.h>

#include <cstring>

#include "iresearch/formats/column/codecs/numeric/numeric_kernels.hpp"
#include "iresearch/parquet/resizable_buffer.hpp"
#include "parquet_types.h"

namespace duckdb {

/// Decoder for the Byte Stream Split encoding
class BssDecoder {
 public:
  /// Create a decoder object. buffer/buffer_len is the encoded data.
  BssDecoder(data_ptr_t buffer, uint32_t buffer_len)
    : buffer_(buffer, buffer_len), value_offset_(0) {}

 public:
  template<typename T>
  void GetBatch(data_ptr_t values_target_ptr, uint32_t batch_size) {
    if (buffer_.len % sizeof(T) != 0) {
      throw std::runtime_error(absl::StrCat(
        "Data buffer size for the BYTE_STREAM_SPLIT encoding (", buffer_.len,
        ") should be a multiple of the type size (", sizeof(T), ")"));
    }
    uint32_t num_buffer_values = buffer_.len / sizeof(T);

    buffer_.available((value_offset_ + batch_size) * sizeof(T));

    const_data_ptr_t input = buffer_.ptr + value_offset_;
    uint32_t done = 0;
    for (; done + 16 <= batch_size; done += 16) {
      const auto items = irs::codecs::numeric::UnshuffledItems<sizeof(T)>(
        input, num_buffer_values, done);
      std::memcpy(values_target_ptr + done * sizeof(T), &items, sizeof(items));
    }
    for (uint32_t byte_offset = 0; byte_offset < sizeof(T); ++byte_offset) {
      const_data_ptr_t input_bytes = input + byte_offset * num_buffer_values;
      for (uint32_t i = done; i < batch_size; ++i) {
        values_target_ptr[byte_offset + i * sizeof(T)] = *(input_bytes + i);
      }
    }
    value_offset_ += batch_size;
  }

  template<typename T>
  void Skip(uint32_t batch_size) {
    if (buffer_.len % sizeof(T) != 0) {
      throw std::runtime_error(absl::StrCat(
        "Data buffer size for the BYTE_STREAM_SPLIT encoding (", buffer_.len,
        ") should be a multiple of the type size (", sizeof(T), ")"));
    }
    buffer_.available((value_offset_ + batch_size) * sizeof(T));
    value_offset_ += batch_size;
  }

 private:
  ByteBuffer buffer_;
  uint32_t value_offset_;
};

}  // namespace duckdb
