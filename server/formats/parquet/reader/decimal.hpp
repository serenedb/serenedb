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

#include <stdint.h>

#include "iresearch/utils/typedefs.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/decimal_utils.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/formats/parquet/reader/templated.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

class ParquetReader;

template<typename DUCKDB_PHYSICAL_TYPE, bool FIXED_LENGTH>
struct DecimalParquetValueConversion {
  template<bool CHECKED>
  static DUCKDB_PHYSICAL_TYPE PlainRead(ByteBuffer& plain_data,
                                        ColumnReader& reader) {
    idx_t byte_len;
    if constexpr (FIXED_LENGTH) {
      byte_len = reader.Schema().type_length;
    } else {
      byte_len = plain_data.read<uint32_t>();
    }
    plain_data.available(byte_len);
    auto res = ParquetDecimalUtils::ReadDecimalValue<DUCKDB_PHYSICAL_TYPE>(
      const_data_ptr_cast(plain_data.ptr), byte_len, reader.Schema());

    plain_data.inc(byte_len);
    return res;
  }

  template<bool CHECKED>
  static void PlainSkip(ByteBuffer& plain_data, ColumnReader& reader) {
    uint32_t decimal_len =
      FIXED_LENGTH ? reader.Schema().type_length : plain_data.read<uint32_t>();
    plain_data.inc(decimal_len);
  }

  static bool PlainAvailable(const ByteBuffer& plain_data, const idx_t count) {
    return true;
  }

  static idx_t PlainConstantSize() { return 0; }
};

template<typename DUCKDB_PHYSICAL_TYPE, bool FIXED_LENGTH>
class DecimalColumnReader
  : public TemplatedColumnReader<
      DUCKDB_PHYSICAL_TYPE,
      DecimalParquetValueConversion<DUCKDB_PHYSICAL_TYPE, FIXED_LENGTH>> {
  using BaseType = TemplatedColumnReader<
    DUCKDB_PHYSICAL_TYPE,
    DecimalParquetValueConversion<DUCKDB_PHYSICAL_TYPE, FIXED_LENGTH>>;

 public:
  DecimalColumnReader(const ParquetReader& reader,
                      const ParquetColumnSchema& schema)
    : TemplatedColumnReader<
        DUCKDB_PHYSICAL_TYPE,
        DecimalParquetValueConversion<DUCKDB_PHYSICAL_TYPE, FIXED_LENGTH>>(
        reader, schema) {}
};

}  // namespace duckdb
