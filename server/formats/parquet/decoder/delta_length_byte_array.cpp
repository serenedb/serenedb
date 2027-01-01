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

#include "server/formats/parquet/decoder/delta_length_byte_array.hpp"

#include <memory>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/decoder/delta_byte_array.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/formats/parquet/reader/string.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

class Vector;

DeltaLengthByteArrayDecoder::DeltaLengthByteArrayDecoder(ColumnReader& reader)
  : reader(reader), length_buffer(reader.encoding_buffers[0]) {}

void DeltaLengthByteArrayDecoder::InitializePage() {
  reads_lengths = reader.ReadsByteLengths();
  if (reader.Type().InternalType() != PhysicalType::VARCHAR && !reads_lengths) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("Delta Length Byte Array encoding is only "
                            "supported for string/blob data"));
  }
  // read the binary packed lengths
  auto& block = *reader.block;
  auto& allocator = reader.reader.allocator;
  DeltaByteArrayDecoder::ReadDbpData(allocator, block, length_buffer,
                                     byte_array_count);

  // Verify that the sum of DBP string lengths match up with the available
  // string data
  idx_t total_string_length = 0;
  const auto length_data = reinterpret_cast<uint32_t*>(length_buffer.ptr);
  for (idx_t i = 0; i < byte_array_count; i++) {
    total_string_length += length_data[i];
  }
  block.available(total_string_length);

  length_idx = 0;
}

bool TouchesUtf8Boundary(const char* data, uint32_t len) {
  if (len == 0) {
    return false;
  }
  const uint8_t first = static_cast<uint8_t>(data[0]);
  const uint8_t last = static_cast<uint8_t>(data[len - 1]);
  return irs::utf8_utils::IsContinuation(first) || (last & 0x80) != 0;
}

void DeltaLengthByteArrayDecoder::Read(
  std::shared_ptr<ResizeableBuffer>& block_ref, uint8_t* defines,
  idx_t read_count, Vector& result, idx_t result_offset) {
  if (reads_lengths) {
    if (defines) {
      ReadLengthsInternal<true>(defines, read_count, result, result_offset);
    } else {
      ReadLengthsInternal<false>(defines, read_count, result, result_offset);
    }
    return;
  }
  if (defines) {
    ReadInternal<true>(block_ref, defines, read_count, result, result_offset);
  } else {
    ReadInternal<false>(block_ref, defines, read_count, result, result_offset);
  }
}

template<bool HAS_DEFINES>
void DeltaLengthByteArrayDecoder::ReadLengthsInternal(
  uint8_t* const defines, const idx_t read_count, Vector& result,
  const idx_t result_offset) {
  auto& block = *reader.block;
  const auto length_data = reinterpret_cast<uint32_t*>(length_buffer.ptr);
  auto result_data =
    FlatVector::Writer<int64_t>(result, read_count, result_offset);
  if (!HAS_DEFINES && length_idx + read_count > byte_array_count) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("DELTA_LENGTH_BYTE_ARRAY - length mismatch between "
                            "values and byte array lengths (attempted read of ",
                            length_idx + read_count, " from ", byte_array_count,
                            " entries) - corrupt file?"));
  }
  idx_t skip_bytes = 0;
  for (idx_t row_idx = 0; row_idx < read_count; row_idx++) {
    if constexpr (HAS_DEFINES) {
      if (defines[result_offset + row_idx] != reader.MaxDefine()) {
        result_data.WriteNull();
        continue;
      }
      if (length_idx >= byte_array_count) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("DELTA_LENGTH_BYTE_ARRAY - length mismatch between values "
                  "and byte array lengths (attempted read of ",
                  length_idx, " from ", byte_array_count,
                  " entries) - corrupt file?"));
      }
    }
    const auto str_len = length_data[length_idx++];
    result_data.WriteValue(static_cast<int64_t>(str_len));
    skip_bytes += str_len;
  }
  block.inc(skip_bytes);
}

template<bool HAS_DEFINES>
void DeltaLengthByteArrayDecoder::ReadInternal(
  std::shared_ptr<ResizeableBuffer>& block_ref, uint8_t* const defines,
  const idx_t read_count, Vector& result, const idx_t result_offset) {
  auto& block = *block_ref;
  const auto length_data = reinterpret_cast<uint32_t*>(length_buffer.ptr);

  if constexpr (!HAS_DEFINES) {
    // Fast path: take this out of the loop below
    if (length_idx + read_count > byte_array_count) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("DELTA_LENGTH_BYTE_ARRAY - length mismatch between values and "
                "byte array lengths (attempted read of ",
                length_idx + read_count, " from ", byte_array_count,
                " entries) - corrupt file?"));
    }
  }

  const auto& string_column_reader = downCast<StringColumnReader>(reader);
  string_column_reader.SetCurrentResult(result);

  // JSON and non-strict modes require individual validation: bytes are
  // rewritten and the fast path discards its return value so it can't sanitize
  const bool needs_full_individual_validation =
    reader.Type().IsJSONType() ||
    downCast<StringColumnReader>(reader)
        .reader.parquet_options.utf8_validation_option !=
      Utf8Validation::STRICT_UTF8;

  const auto start_ptr = block.ptr;
  auto result_data =
    FlatVector::Writer<string_t>(result, read_count, result_offset);

  for (idx_t row_idx = 0; row_idx < read_count; row_idx++) {
    const auto result_idx = result_offset + row_idx;
    if constexpr (HAS_DEFINES) {
      if (defines[result_idx] != reader.MaxDefine()) {
        result_data.WriteNull();
        continue;
      }
      if (length_idx >= byte_array_count) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("DELTA_LENGTH_BYTE_ARRAY - length mismatch between values "
                  "and byte array lengths (attempted read of ",
                  length_idx, " from ", byte_array_count,
                  " entries) - corrupt file?"));
      }
    }
    const auto& str_len = length_data[length_idx++];

    if (needs_full_individual_validation) {
      auto verified =
        string_column_reader.VerifyString(char_ptr_cast(block.ptr), str_len);
      result_data.WriteValue(verified);
    } else {
      if (TouchesUtf8Boundary(char_ptr_cast(block.ptr), str_len)) {
        string_column_reader.VerifyString(char_ptr_cast(block.ptr), str_len);
      }
      result_data.WriteValue(string_t(char_ptr_cast(block.ptr), str_len));
    }
    block.unsafe_inc(str_len);
  }

  if (!needs_full_individual_validation) {
    string_column_reader.VerifyString(
      char_ptr_cast(start_ptr), NumericCast<uint32_t>(block.ptr - start_ptr));
  }
  StringColumnReader::ReferenceBlock(result, block_ref);
}

void DeltaLengthByteArrayDecoder::Skip(uint8_t* defines, idx_t skip_count) {
  if (defines) {
    SkipInternal<true>(defines, skip_count);
  } else {
    SkipInternal<false>(defines, skip_count);
  }
}

template<bool HAS_DEFINES>
void DeltaLengthByteArrayDecoder::SkipInternal(uint8_t* defines,
                                               idx_t skip_count) {
  auto& block = *reader.block;
  const auto length_data = reinterpret_cast<uint32_t*>(length_buffer.ptr);

  if constexpr (!HAS_DEFINES) {
    // Fast path: take this out of the loop below
    if (length_idx + skip_count > byte_array_count) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
        ERR_MSG("DELTA_LENGTH_BYTE_ARRAY - length mismatch between values and "
                "byte array lengths (attempted read of ",
                length_idx + skip_count, " from ", byte_array_count,
                " entries) - corrupt file?"));
    }
  }

  idx_t skip_bytes = 0;
  for (idx_t row_idx = 0; row_idx < skip_count; row_idx++) {
    if constexpr (HAS_DEFINES) {
      if (defines[row_idx] != reader.MaxDefine()) {
        continue;
      }
      if (length_idx >= byte_array_count) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
          ERR_MSG("DELTA_LENGTH_BYTE_ARRAY - length mismatch between values "
                  "and byte array lengths (attempted read of ",
                  length_idx, " from ", byte_array_count,
                  " entries) - corrupt file?"));
      }
    }
    skip_bytes += length_data[length_idx++];
  }
  block.inc(skip_bytes);
}

}  // namespace duckdb
