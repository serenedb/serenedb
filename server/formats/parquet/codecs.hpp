////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/algorithm/container.h>

#include "iresearch/utils/compression/block_codecs.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "parquet_types.h"

namespace duckdb {

struct ParquetCodec {
  duckdb_parquet::CompressionCodec::type parquet;
  BlockCodec block;
};

inline constexpr ParquetCodec kParquetCodecs[] = {
  {duckdb_parquet::CompressionCodec::GZIP, BlockCodec::GZIP},
  {duckdb_parquet::CompressionCodec::LZ4_RAW, BlockCodec::LZ4},
  {duckdb_parquet::CompressionCodec::LZ4, BlockCodec::LZ4_HADOOP},
  {duckdb_parquet::CompressionCodec::SNAPPY, BlockCodec::SNAPPY},
  {duckdb_parquet::CompressionCodec::ZSTD, BlockCodec::ZSTD},
  {duckdb_parquet::CompressionCodec::BROTLI, BlockCodec::BROTLI},
};

inline bool TryGetParquetBlockCodec(
  duckdb_parquet::CompressionCodec::type codec, BlockCodec& result) {
  const auto* const entry = absl::c_find_if(
    kParquetCodecs,
    [&](const ParquetCodec& each) { return each.parquet == codec; });
  if (entry == std::end(kParquetCodecs)) {
    return false;
  }
  result = entry->block;
  return true;
}

inline duckdb_parquet::CompressionCodec::type ParquetCompressionCodec(
  BlockCodec codec) {
  const auto* const entry = absl::c_find_if(
    kParquetCodecs,
    [&](const ParquetCodec& each) { return each.block == codec; });
  if (entry == std::end(kParquetCodecs)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Parquet writes no blocks with this codec"));
  }
  return entry->parquet;
}

}  // namespace duckdb
