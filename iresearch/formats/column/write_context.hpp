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

#include "iresearch/formats/column/codecs/encoder_pool.hpp"
#include "iresearch/formats/column/file_writer.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"

namespace irs {

class WriteContext final {
 public:
  WriteContext(duckdb::BufferManager& buffers, ColFileWriter& blocks) noexcept
    : _buffers{&buffers}, _blocks{&blocks} {}

  WriteContext(const WriteContext&) = delete;
  WriteContext& operator=(const WriteContext&) = delete;

  duckdb::BufferManager& BufferManager() noexcept { return *_buffers; }
  ColFileWriter& Blocks() noexcept { return *_blocks; }
  codecs::EncoderPool& Encoders() noexcept { return _encoders; }

 private:
  duckdb::BufferManager* _buffers;
  ColFileWriter* _blocks;
  codecs::EncoderPool _encoders;
};

}  // namespace irs
