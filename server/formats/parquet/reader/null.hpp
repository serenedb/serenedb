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

#include "iresearch/utils/helper.hpp"
#include "server/formats/parquet/column_reader.hpp"

namespace duckdb {

class NullColumnReader : public ColumnReader {
 public:
  static constexpr const PhysicalType TYPE = PhysicalType::INVALID;

 public:
  NullColumnReader(const ParquetReader& reader,
                   const ParquetColumnSchema& schema)
    : ColumnReader(reader, schema) {};

  std::shared_ptr<ResizeableBuffer> dict;

 public:
  void Plain(ByteBuffer& plain_data, uint8_t* defines, uint64_t num_values,
             idx_t result_offset, Vector& result) override {
    (void)defines;
    (void)plain_data;

    auto& result_mask = FlatVector::ValidityMutable(result);
    for (idx_t row_idx = 0; row_idx < num_values; row_idx++) {
      result_mask.SetInvalid(row_idx + result_offset);
    }
  }
};

}  // namespace duckdb
