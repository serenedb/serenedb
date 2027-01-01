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

#include <span>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"
#include "server/formats/parquet/encoding/dbp_encoder.hpp"

namespace duckdb {

class DlbaEncoder {
 public:
  DlbaEncoder(Allocator& allocator, idx_t total_count, idx_t text_bytes)
    : _lengths{total_count},
      _buffer{allocator.Allocate(text_bytes + 1)},
      _texts{_buffer.get(), _buffer.GetSize()} {}

  void Write(WriteStream& writer, std::span<const string_t> values) {
    _lengths.Write(writer, values,
                   [](const string_t& value) { return value.GetSize(); });
    for (const auto& value : values) {
      _texts.WriteData(const_data_ptr_cast(value.GetData()), value.GetSize());
    }
  }

  void Finish(WriteStream& writer) {
    _lengths.Finish(writer);
    writer.WriteData(_buffer.get(), _texts.GetPosition());
  }

 private:
  DbpEncoder _lengths;
  AllocatedData _buffer;
  MemoryStream _texts;
};

}  // namespace duckdb
