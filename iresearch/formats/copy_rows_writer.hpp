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

#include <optional>
#include <string_view>

#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/common/message_buffer.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/function/encoding_function.hpp"

namespace duckdb {

class CopyRowsEncoder {
 public:
  virtual ~CopyRowsEncoder() = default;
  virtual void Encode(DataChunk& chunk, message::Buffer& out) = 0;
  virtual void Finish(message::Buffer& out) {}
};

class CopyRowsBindData : public TableFunctionData {
 public:
  virtual std::unique_ptr<CopyRowsEncoder> MakeEncoder(
    ClientContext& context) const = 0;
  virtual void WriteHeader(ClientContext& context, message::Buffer& out) const {
  }
  virtual void WriteHeaderRows(ClientContext& context,
                               message::Buffer& out) const {}
  virtual void WriteTrailer(bool rows, message::Buffer& out) const {}
  virtual FileCompressionType Compression() const {
    return FileCompressionType::AUTO_DETECT;
  }
  virtual std::optional<int64_t> CompressionLevel() const {
    return std::nullopt;
  }
  virtual std::string_view RowSeparator() const { return {}; }
  virtual std::optional<TextEncoding> Encoding() const { return std::nullopt; }
  virtual optional_idx DesiredBatchSize() const { return optional_idx(); }
  virtual bool WholeDocument() const { return false; }
};

void SetCopyRowsCallbacks(CopyFunction& function);

}  // namespace duckdb
