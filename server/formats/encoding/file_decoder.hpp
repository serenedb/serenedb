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

#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/formats/encoding/decode.hpp"

namespace duckdb {

//! Struct that holds encoder buffers
struct CSVEncoderBuffer {
  CSVEncoderBuffer() {}
  void Initialize(idx_t encoded_buffer_size);

  char* Ptr() const { return encoded_buffer.get(); }

  idx_t GetCapacity() const { return encoded_buffer_size; }

  idx_t GetSize() const { return actual_encoded_buffer_size; }

  void SetSize(const idx_t buffer_size);

  bool HasDataToRead() const { return cur_pos < actual_encoded_buffer_size; }

  void Reset();
  idx_t cur_pos = 0;
  //! The actual encoded buffer size, from the last file_handle read.
  idx_t actual_encoded_buffer_size = 0;
  //! If this is the last buffer
  bool last_buffer = false;

 private:
  //! The encoded buffer, we only have one per file, so we cache it and make
  //! sure to pass over unused bytes.
  irs::TrackedArray<char> encoded_buffer;
  //! The encoded buffer size is defined as buffer_size/GetRatio()
  idx_t encoded_buffer_size{0};
};

class CSVEncoder {
 public:
  //! Constructor, basically takes an encoding and the output buffer size
  CSVEncoder(ClientContext& context, const std::string& encoding_name,
             idx_t buffer_size);
  //! Main encode function, it reads the file into an encoded buffer and
  //! converts it to the output buffer
  idx_t Encode(FileHandle& file_handle_input, char* output_buffer,
               const idx_t decoded_buffer_size);
  //! Resets the encoder so the file can be read again from the beginning
  void Reset();
  std::string encoding_name;

 private:
  QueryContext context;

  //! The actual encoded buffer
  CSVEncoderBuffer encoded_buffer;
  //! Potential remaining bytes
  CSVEncoderBuffer remaining_bytes_buffer;
  //! Actual Encoding Function
  optional_ptr<EncodingFunction> encoding_function;
};

}  // namespace duckdb
