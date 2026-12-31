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

#include <magic_enum/magic_enum.hpp>
#include <memory>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/decoder/buffered.hpp"
#include "server/formats/parquet/reader.hpp"

namespace duckdb {

template<typename DECODER>
BufferedDecoder<DECODER>::BufferedDecoder(ColumnReader& reader)
  : reader(reader), decoded_data_buffer(reader.encoding_buffers[0]) {}

template<typename DECODER>
void BufferedDecoder<DECODER>::InitializePage() {
  auto& block = reader.block;
  decoder = std::make_unique<DECODER>(block->ptr, block->len);
  block->inc(block->len);
}

template<typename DECODER>
template<typename FUNC>
void BufferedDecoder<DECODER>::WithType(FUNC&& func) {
  using duckdb_parquet::Type;
  const auto type = reader.Schema().parquet_type;
  switch (type) {
    case Type::INT32:
      return func.template operator()<int32_t>();
    case Type::INT64:
      return func.template operator()<int64_t>();
    case Type::FLOAT:
      if constexpr (DECODER::DECODES_FLOATS) {
        return func.template operator()<float>();
      }
      break;
    case Type::DOUBLE:
      if constexpr (DECODER::DECODES_FLOATS) {
        return func.template operator()<double>();
      }
      break;
    default:
      break;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("Failed to read Parquet file: ", magic_enum::enum_name(type),
            " values cannot have the encoding ", DECODER::NAME));
}

template<typename DECODER>
void BufferedDecoder<DECODER>::Read(uint8_t* defines, idx_t read_count,
                                    Vector& result, idx_t result_offset) {
  const auto valid_count =
    reader.GetValidCount(defines, read_count, result_offset);
  decoded_data_buffer.reset();
  WithType([&]<typename T> IRS_FORCE_INLINE {
    decoded_data_buffer.resize(reader.reader.allocator,
                               sizeof(T) * valid_count);
    decoder->template GetBatch<T>(decoded_data_buffer.ptr, valid_count);
  });
  // Plain() will put NULLs in the right place
  reader.Plain(decoded_data_buffer, defines, read_count, result_offset, result);
}

template<typename DECODER>
void BufferedDecoder<DECODER>::Skip(uint8_t* defines, idx_t skip_count) {
  const auto valid_count = reader.GetValidCount(defines, skip_count);
  WithType([&]<typename T> IRS_FORCE_INLINE {
    decoder->template Skip<T>(valid_count);
  });
}

}  // namespace duckdb
