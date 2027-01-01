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

#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "iresearch/io/files/compression_type.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/formats/encoding/decode.hpp"
#include "server/function/copy_function.hpp"

namespace duckdb {

class CopyRowsEncoder {
 public:
  virtual ~CopyRowsEncoder() = default;
  virtual void Encode(DataChunk& chunk, message::Buffer& out) = 0;
  virtual void Finish(message::Buffer& out) {}
};

struct CopyRowsBindData : public TableFunctionData {
  virtual std::unique_ptr<CopyRowsEncoder> MakeEncoder(
    ClientContext& context) const = 0;
  virtual void WriteHeader(ClientContext& context, message::Buffer& out) const {
  }
  virtual void WriteTrailer(bool rows, message::Buffer& out) const {}

  bool whole_document = false;
  std::optional<TextEncoding> encoding;
  FileCompressionType compression = FileCompressionType::AUTO_DETECT;
  std::optional<int64_t> compression_level;
  std::string row_separator;
  optional_idx desired_batch_size;
};

void SetCopyRowsCallbacks(CopyFunction& function);

}  // namespace duckdb
