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

#include <absl/synchronization/mutex.h>

#include <map>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/utils/compression/type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/function/function.hpp"

namespace duckdb {

struct RuntimeConfig;

class EncodingFunction;

struct CSVEncoderBuffer;
//! Decode function, basically takes information about the decoded and the
//! encoded buffers.
typedef void (*encode_t)(CSVEncoderBuffer& encoded_buffer, char* decoded_buffer,
                         idx_t& decoded_buffer_current_position,
                         const idx_t decoded_buffer_size,
                         char* remaining_bytes_buffer,
                         idx_t& remaining_bytes_size,
                         EncodingFunction* encoding_function);

//! Encoding Map Entry Struct used for byte replacement
typedef struct {
  size_t key_len;
  const char* key;
  size_t value_len;
  const char* value;
} map_entry_encoding;

class EncodingFunction {
 public:
  EncodingFunction() : encode_function(nullptr), max_bytes_per_iteration(0) {}

  EncodingFunction(const std::string& encode_name, encode_t encode_function,
                   const idx_t bytes_per_iteration, const idx_t lookup_bytes)
    : name(encode_name),
      encode_function(encode_function),
      max_bytes_per_iteration(bytes_per_iteration),
      lookup_bytes(lookup_bytes) {
    D_ASSERT(encode_function);
    D_ASSERT(bytes_per_iteration > 0);
    D_ASSERT(lookup_bytes > 0);
  };

  EncodingFunction(const std::string& encode_name, encode_t encode_function,
                   const idx_t bytes_per_iteration, const idx_t lookup_bytes,
                   const map_entry_encoding* map, const size_t map_size)
    : conversion_map(map),
      map_size(map_size),
      name(encode_name),
      encode_function(encode_function),
      max_bytes_per_iteration(bytes_per_iteration),
      lookup_bytes(lookup_bytes) {
    D_ASSERT(encode_function);
    D_ASSERT(bytes_per_iteration > 0);
    D_ASSERT(lookup_bytes > 0);
  };

  ~EncodingFunction() = default;

  std::string GetName() const { return name; }
  encode_t GetFunction() const { return encode_function; }
  idx_t GetBytesPerIteration() const { return max_bytes_per_iteration; }
  idx_t GetLookupBytes() const { return lookup_bytes; }

  //! Optional conversion map, that indicates byte replacements.
  const map_entry_encoding* conversion_map{};
  size_t map_size{};

 protected:
  //! The encoding type of this function (e.g., utf-8)
  std::string name;
  //! The actual encoding function
  encode_t encode_function;
  //! How many bytes in the decoded buffer one iteration of the encoded function
  //! can cause. e.g., one iteration of Latin-1 to UTF-8 can generate max 2
  //! bytes. However, one iteration of UTF-16 to UTF-8, can generate up to 3
  //! UTF-8 bytes.
  idx_t max_bytes_per_iteration;
  //! How many bytes we have to lookup before knowing the bytes we have to
  //! output
  idx_t lookup_bytes = 1;
};

std::span<EncodingFunction> EncodingFunctions();
optional_ptr<EncodingFunction> FindEncodingFunction(std::string_view name);

enum class TextEncoding : uint8_t {
  LATIN1,
  UTF16_LE,
  UTF16_BE,
  UTF32_LE,
  UTF32_BE,
};

enum class Utf8DecodeStatus : uint8_t {
  DONE,
  INCOMPLETE,
  FULL,
  INVALID,
};

struct Utf8DecodeResult {
  idx_t read;
  idx_t written;
  Utf8DecodeStatus status;
};

Utf8DecodeResult DecodeToUtf8(TextEncoding encoding, const char* input,
                              idx_t size, char* output, idx_t capacity);

}  // namespace duckdb
