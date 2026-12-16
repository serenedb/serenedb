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

#include <iresearch/common/serializer/write_stream.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <memory>

#include "iresearch/formats/format_utils.hpp"

namespace irs::codecs {

struct State;

}  // namespace irs::codecs
namespace irs {

class WriteContext final {
 public:
  WriteContext(duckdb::BufferManager& buffers,
               format_utils::LazyOutput& out) noexcept
    : _buffers{&buffers}, _out{&out} {}

  WriteContext(const WriteContext&) = delete;
  WriteContext& operator=(const WriteContext&) = delete;

  duckdb::BufferManager& BufferManager() noexcept { return *_buffers; }
  duckdb::WriteStream& Out() { return _out->Get(); }
  std::shared_ptr<codecs::State>& CodecScratch() noexcept {
    return _codec_scratch;
  }

 private:
  duckdb::BufferManager* _buffers;
  format_utils::LazyOutput* _out;
  std::shared_ptr<codecs::State> _codec_scratch;
};

}  // namespace irs
