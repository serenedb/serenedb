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

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "server/formats/parquet/decode_utils.hpp"

namespace duckdb {

class BssEncoder final : public WriteStream {
 public:
  BssEncoder(idx_t total_value_count, idx_t value_size)
    : total_value_count(total_value_count), value_size(value_size) {}

 public:
  void BeginWrite(Allocator& allocator) {
    buffer = allocator.Allocate(total_value_count * value_size + 1);
  }

  void FinishWrite(WriteStream& writer) {
    writer.WriteData(buffer.get(), total_value_count * value_size);
  }

 protected:
  void Overflow(const_data_ptr_t values, idx_t size) override {
    const auto added = size / value_size;
    irs::codecs::numeric::Shuffle(values, total_value_count, added,
                                  static_cast<uint8_t>(value_size),
                                  buffer.get() + count);
    count += added;
  }

 private:
  const idx_t total_value_count;
  const idx_t value_size;

  idx_t count = 0;
  AllocatedData buffer;
};

}  // namespace duckdb
