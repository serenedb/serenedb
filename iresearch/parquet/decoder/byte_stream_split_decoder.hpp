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

#include <stdint.h>

#include <memory>

#include "iresearch/common/typedefs.hpp"
#include "iresearch/parquet/parquet_bss_decoder.hpp"

namespace duckdb {

class ColumnReader;
class ResizeableBuffer;
class Vector;

class ByteStreamSplitDecoder {
 public:
  explicit ByteStreamSplitDecoder(ColumnReader& reader);

 public:
  void InitializePage();
  void Read(uint8_t* defines, idx_t read_count, Vector& result,
            idx_t result_offset);
  void Skip(uint8_t* defines, idx_t skip_count);

 private:
  ColumnReader& reader;
  ResizeableBuffer& decoded_data_buffer;
  std::unique_ptr<BssDecoder> bss_decoder;
};

}  // namespace duckdb
