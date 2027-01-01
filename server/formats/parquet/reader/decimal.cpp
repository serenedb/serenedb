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

#include "server/formats/parquet/reader/decimal.hpp"

#include <cmath>
#include <memory>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "parquet_types.h"

namespace duckdb {

class ParquetReader;

template<bool FIXED>
static std::unique_ptr<ColumnReader> CreateDecimalReaderInternal(
  const ParquetReader& reader, const ParquetColumnSchema& schema) {
  return irs::Resolve<DecimalTypes::With<double>>(
    schema.type.InternalType(),
    [&]<typename T> -> std::unique_ptr<ColumnReader> {
      return std::make_unique<DecimalColumnReader<T, FIXED>>(reader, schema);
    });
}

template<>
double ParquetDecimalUtils::ReadDecimalValue(
  const_data_ptr_t pointer, idx_t size, const ParquetColumnSchema& schema_ele) {
  double res = 0;
  if (size == 0) {
    // empty byte array - value is zero, and there is no sign byte to read
    return res;
  }
  bool positive = (*pointer & 0x80) == 0;
  for (idx_t i = 0; i < size; i += sizeof(uint64_t)) {
    // the trailing chunk can hold fewer than 8 bytes - scale by the bytes
    // actually consumed
    auto byte_size = std::min<idx_t>(sizeof(uint64_t), size - i);
    uint64_t input = 0;
    for (idx_t k = 0; k < byte_size; k++) {
      auto byte = pointer[i + k];
      input =
        (input << 8) | static_cast<uint64_t>(positive ? byte : byte ^ 0xFF);
    }
    res = std::ldexp(res, static_cast<int>(8 * byte_size));
    res += static_cast<double>(input);
  }
  if (!positive) {
    res += 1;
    res /= pow(10, schema_ele.type_scale);
    return -res;
  }
  res /= pow(10, schema_ele.type_scale);
  return res;
}

std::unique_ptr<ColumnReader> ParquetDecimalUtils::CreateReader(
  const ParquetReader& reader, const ParquetColumnSchema& schema) {
  if (schema.parquet_type == Type::FIXED_LEN_BYTE_ARRAY) {
    return CreateDecimalReaderInternal<true>(reader, schema);
  } else {
    return CreateDecimalReaderInternal<false>(reader, schema);
  }
}

}  // namespace duckdb
