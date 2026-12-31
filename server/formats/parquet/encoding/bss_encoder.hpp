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

#include "iresearch/formats/column/codecs/numeric/kernels.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"

namespace duckdb {

class BssEncoder {
 public:
  BssEncoder(Allocator& allocator, idx_t total_count, idx_t value_size)
    : _total_count{total_count},
      _buffer{allocator.Allocate(total_count * value_size + 1)} {}

  template<typename T>
  void Write(WriteStream&, std::span<const T> values) {
    irs::codecs::numeric::Shuffle(const_data_ptr_cast(values.data()),
                                  _total_count, values.size(), sizeof(T),
                                  _buffer.get() + _count);
    _count += values.size();
  }

  void Finish(WriteStream& writer) {
    writer.WriteData(_buffer.get(), _buffer.GetSize() - 1);
  }

 private:
  const idx_t _total_count;
  idx_t _count = 0;
  AllocatedData _buffer;
};

}  // namespace duckdb
