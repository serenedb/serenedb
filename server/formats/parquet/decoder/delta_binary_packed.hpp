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

#include <memory>

#include "iresearch/utils/typedefs.hpp"
#include "server/formats/parquet/encoding/dbp_decoder.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

class ColumnReader;
class ResizeableBuffer;
class Vector;

class DeltaBinaryPackedDecoder {
 public:
  explicit DeltaBinaryPackedDecoder(ColumnReader& reader);

 public:
  void InitializePage();
  void Read(uint8_t* defines, idx_t read_count, Vector& result,
            idx_t result_offset);
  void Skip(uint8_t* defines, idx_t skip_count);

 private:
  ColumnReader& reader;
  ResizeableBuffer& decoded_data_buffer;
  std::unique_ptr<DbpDecoder> dbp_decoder;
};

}  // namespace duckdb
