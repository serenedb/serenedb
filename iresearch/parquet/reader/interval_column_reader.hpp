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

#include "iresearch/parquet/column_reader.hpp"
#include "iresearch/parquet/parquet_reader.hpp"
#include "iresearch/parquet/reader/templated_column_reader.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Interval Column Reader
//===--------------------------------------------------------------------===//
struct IntervalValueConversion {
  static constexpr const idx_t PARQUET_INTERVAL_SIZE = 12;

  template<bool CHECKED>
  static interval_t PlainRead(ByteBuffer& plain_data, ColumnReader& reader) {
    if (CHECKED) {
      plain_data.available(PARQUET_INTERVAL_SIZE);
    }
    auto res =
      Interval::FromMonthDayMillis(const_data_ptr_cast(plain_data.ptr));
    plain_data.unsafe_inc(PARQUET_INTERVAL_SIZE);
    return res;
  }

  template<bool CHECKED>
  static void PlainSkip(ByteBuffer& plain_data, ColumnReader& reader) {
    if (CHECKED) {
      plain_data.inc(PARQUET_INTERVAL_SIZE);
    } else {
      plain_data.unsafe_inc(PARQUET_INTERVAL_SIZE);
    }
  }

  static bool PlainAvailable(const ByteBuffer& plain_data, const idx_t count) {
    return plain_data.check_available(count * PARQUET_INTERVAL_SIZE);
  }

  static idx_t PlainConstantSize() { return 0; }
};

class IntervalColumnReader
  : public TemplatedColumnReader<interval_t, IntervalValueConversion> {
 public:
  IntervalColumnReader(const ParquetReader& reader,
                       const ParquetColumnSchema& schema)
    : TemplatedColumnReader<interval_t, IntervalValueConversion>(reader,
                                                                 schema) {}
};

}  // namespace duckdb
