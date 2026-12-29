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

#include "iresearch/types/decimal.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/reader/templated.hpp"

namespace duckdb {

class ParquetDecimalUtils {
 public:
  template<typename PHYSICAL_TYPE>
  static PHYSICAL_TYPE ReadDecimalValue(const_data_ptr_t pointer, idx_t size,
                                        const ParquetColumnSchema&) {
    PHYSICAL_TYPE res;
    if (!Decimal::TryDecodeBigEndian(pointer, size, res)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Invalid decimal encoding in Parquet file"));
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
