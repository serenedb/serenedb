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
#include "iresearch/utils/typedefs.hpp"
#include "server/formats/encoding/decode.hpp"

namespace duckdb {

class CSVEncoder {
 public:
  //! Constructor, basically takes an encoding and the output buffer size
  CSVEncoder(ClientContext& context, std::string_view encoding_name,
             idx_t buffer_size);
  //! Main encode function, it reads the file into an encoded buffer and
  //! converts it to the output buffer
  idx_t Encode(FileHandle& file_handle_input, char* output, idx_t output_size);
  //! Resets the encoder so the file can be read again from the beginning
  void Reset();

  std::string encoding_name;

 private:
  //! Converts what was read of the file, until 'output' is full
  void Decode(char* output, idx_t& written, idx_t output_size);

  QueryContext context;
  std::optional<TextEncoding> encoding;
  bool last_buffer = false;
  uint8_t rest_size = 0;
  //! The bytes of a character that did not fit into the last output
  char rest[3];
  //! What was read of the file, UTF-8 files are read directly
  std::unique_ptr<char[]> input;
  idx_t input_capacity = 0;
  idx_t input_size = 0;
  idx_t input_pos = 0;
};

}  // namespace duckdb
