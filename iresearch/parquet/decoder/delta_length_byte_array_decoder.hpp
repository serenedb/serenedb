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
#include "iresearch/parquet/parquet_dbp_decoder.hpp"
#include "iresearch/parquet/resizable_buffer.hpp"

namespace duckdb {

class ColumnReader;
class ResizeableBuffer;
class Vector;

class DeltaLengthByteArrayDecoder {
 public:
  explicit DeltaLengthByteArrayDecoder(ColumnReader& reader);

 public:
  void InitializePage();

  void Read(std::shared_ptr<ResizeableBuffer>& block, uint8_t* defines,
            idx_t read_count, Vector& result, idx_t result_offset);
  void Skip(uint8_t* defines, idx_t skip_count);

 private:
  template<bool HAS_DEFINES>
  void ReadInternal(std::shared_ptr<ResizeableBuffer>& block, uint8_t* defines,
                    idx_t read_count, Vector& result, idx_t result_offset);
  template<bool HAS_DEFINES>
  void ReadLengthsInternal(uint8_t* defines, idx_t read_count, Vector& result,
                           idx_t result_offset);
  template<bool HAS_DEFINES>
  void SkipInternal(uint8_t* defines, idx_t skip_count);

 private:
  ColumnReader& reader;
  ResizeableBuffer& length_buffer;
  idx_t byte_array_count = 0;
  idx_t length_idx;
  bool reads_lengths = false;
};

}  // namespace duckdb
