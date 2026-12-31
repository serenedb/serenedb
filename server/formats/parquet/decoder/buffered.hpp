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

#include <memory>

#include "iresearch/utils/typedefs.hpp"
#include "server/formats/parquet/encoding/bss_decoder.hpp"
#include "server/formats/parquet/encoding/dbp_decoder.hpp"
#include "server/formats/parquet/resizable_buffer.hpp"

namespace duckdb {

class ColumnReader;
class Vector;

template<typename DECODER>
class BufferedDecoder {
 public:
  explicit BufferedDecoder(ColumnReader& reader);

  void InitializePage();
  void Read(uint8_t* defines, idx_t read_count, Vector& result,
            idx_t result_offset);
  void Skip(uint8_t* defines, idx_t skip_count);

 private:
  template<typename FUNC>
  void WithType(FUNC&& func);

  ColumnReader& reader;
  ResizeableBuffer& decoded_data_buffer;
  std::unique_ptr<DECODER> decoder;
};

using ByteStreamSplitDecoder = BufferedDecoder<BssDecoder>;
using DeltaBinaryPackedDecoder = BufferedDecoder<DbpDecoder>;

}  // namespace duckdb
