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

#include "iresearch/utils/compression/type.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

// LCOV_EXCL_START

std::string_view CompressionTypeToString(CompressionType type) {
  switch (type) {
    case CompressionType::COMPRESSION_AUTO:
      return "Auto";
    case CompressionType::COMPRESSION_UNCOMPRESSED:
      return "Uncompressed";
    case CompressionType::COMPRESSION_CONSTANT:
      return "Constant";
    case CompressionType::COMPRESSION_RLE:
      return "RLE";
    case CompressionType::COMPRESSION_DICTIONARY:
      return "Dictionary";
    case CompressionType::COMPRESSION_PFOR_DELTA:
      return "PFOR";
    case CompressionType::COMPRESSION_BITPACKING:
      return "BitPacking";
    case CompressionType::COMPRESSION_FSST:
      return "FSST";
    case CompressionType::COMPRESSION_ZSTD:
      return "ZSTD";
    case CompressionType::COMPRESSION_ALP:
      return "ALP";
    case CompressionType::COMPRESSION_ALPRD:
      return "ALPRD";
    case CompressionType::COMPRESSION_ROARING:
      return "Roaring";
    case CompressionType::COMPRESSION_DICT_FSST:
      return "DICT_FSST";
    case CompressionType::COMPRESSION_EMPTY:
      return "Empty Validity";
    case CompressionType::COMPRESSION_DICT_LZ4:
      return "DICT_LZ4";
    case CompressionType::COMPRESSION_DICT_ZSTD:
      return "DICT_ZSTD";
    case CompressionType::COMPRESSION_LZ4:
      return "LZ4";
    case CompressionType::COMPRESSION_COL_DICT_FSST_PLUS:
      return "DICT_FSST_PLUS";
    case CompressionType::COMPRESSION_COL_FSST_PLUS:
      return "FSST_PLUS";
    case CompressionType::COMPRESSION_COL_DICT_ONPAIR:
      return "DICT_ONPAIR";
    case CompressionType::COMPRESSION_COL_ONPAIR:
      return "ONPAIR";
    case CompressionType::COMPRESSION_COL_DICT_FSST12:
      return "DICT_FSST12";
    case CompressionType::COMPRESSION_COL_FSST12:
      return "FSST12";
    case CompressionType::COMPRESSION_COL_DELTA:
      return "DELTA";
    case CompressionType::COMPRESSION_COL_DICT:
      return "DICT";
    case CompressionType::COMPRESSION_COL_DELTA_LZ4:
      return "DELTA_LZ4";
    case CompressionType::COMPRESSION_COL_RLE_LZ4:
      return "RLE_LZ4";
    case CompressionType::COMPRESSION_COL_DELTA_ZSTD:
      return "DELTA_ZSTD";
    case CompressionType::COMPRESSION_COL_RLE_ZSTD:
      return "RLE_ZSTD";
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unrecognized compression type!"));
  }
}
// LCOV_EXCL_STOP

}  // namespace duckdb
