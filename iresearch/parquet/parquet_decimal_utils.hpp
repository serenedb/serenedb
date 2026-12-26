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

#include "iresearch/common/types/decimal.hpp"
#include "iresearch/parquet/column_reader.hpp"
#include "iresearch/parquet/reader/templated_column_reader.hpp"

namespace duckdb {

class ParquetDecimalUtils {
 public:
  template<typename PHYSICAL_TYPE>
  static PHYSICAL_TYPE ReadDecimalValue(const_data_ptr_t pointer, idx_t size,
                                        const ParquetColumnSchema&) {
    PHYSICAL_TYPE res;
    if (!Decimal::TryDecodeBigEndian(pointer, size, res)) {
      throw InvalidInputException("Invalid decimal encoding in Parquet file");
    }
    return res;
  }

  static std::unique_ptr<ColumnReader> CreateReader(
    const ParquetReader& reader, const ParquetColumnSchema& schema);
};

template<>
double ParquetDecimalUtils::ReadDecimalValue(const_data_ptr_t pointer,
                                             idx_t size,
                                             const ParquetColumnSchema& schema);

}  // namespace duckdb
