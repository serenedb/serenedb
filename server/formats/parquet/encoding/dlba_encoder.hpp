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

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "server/formats/parquet/encoding/dbp_encoder.hpp"

namespace duckdb {

class DlbaEncoder {
 public:
  DlbaEncoder(const idx_t total_value_count_p, const idx_t string_buffer_size_p)
    : dbp_encoder(total_value_count_p),
      string_buffer_size(string_buffer_size_p) {}

 public:
  template<typename T>
  void BeginWrite(Allocator&, WriteStream&, const T&) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("DlbaEncoder should only be used with strings"));
  }

  template<typename T>
  void WriteValue(WriteStream&, const T&) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("DlbaEncoder should only be used with strings"));
  }

  void FinishWrite(WriteStream& writer) {
    dbp_encoder.FinishWrite(writer);
    writer.WriteData(buffer.get(), stream->GetPosition());
  }

 private:
  DbpEncoder dbp_encoder;
  const idx_t string_buffer_size;
  AllocatedData buffer;
  std::unique_ptr<MemoryStream> stream;
};

template<>
inline void DlbaEncoder::BeginWrite(Allocator& allocator, WriteStream& writer,
                                    const string_t& first_value) {
  buffer = allocator.Allocate(string_buffer_size + 1);
  stream = std::make_unique<MemoryStream>(buffer.get(), buffer.GetSize());
  dbp_encoder.BeginWrite(writer,
                         UnsafeNumericCast<int64_t>(first_value.GetSize()));
  stream->WriteData(const_data_ptr_cast(first_value.GetData()),
                    first_value.GetSize());
}

template<>
inline void DlbaEncoder::WriteValue(WriteStream& writer,
                                    const string_t& value) {
  dbp_encoder.WriteValue(writer, UnsafeNumericCast<int64_t>(value.GetSize()));
  stream->WriteData(const_data_ptr_cast(value.GetData()), value.GetSize());
}

}  // namespace duckdb
