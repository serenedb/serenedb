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

#include "iresearch/formats/posting/block_io.hpp"

#include <algorithm>
#include <cstring>

namespace irs::block_io {
namespace {

const byte_type* FetchStraddling(duckdb::InputFileReader& in, uint32_t* buf,
                                 BlockShape shape) {
  SDB_ASSERT(buf != nullptr);
  auto* const data = reinterpret_cast<byte_type*>(buf);
  data[0] = in.Read<byte_type>();
  data[1] = 0;
  data[2] = 0;
  const uint32_t head = shape.Prefix(data[0]);
  if (head > 1) {
    in.ReadData(data + 1, head - 1);
  }
  const uint32_t total = shape.Size(data);
  SDB_ASSERT(head <= total && total <= block_codec::kMaxBlockBytes);
  if (total > head) {
    in.ReadData(data + head, total - head);
  }
  std::memset(data + total, 0, block_codec::kInSlack);
  return data;
}

const byte_type* PeekHeader(duckdb::InputFileReader& in, BlockShape shape) {
  const auto* const token = in.Peek(1);
  return token ? in.Peek(std::max<uint32_t>(shape.Prefix(token[0]), 3))
               : nullptr;
}

}  // namespace

Encoded<duckdb::InputFileReader> BeginShort(duckdb::InputFileReader& in,
                                            uint32_t* buf, BlockShape shape) {
  if (const auto* const header = PeekHeader(in, shape)) {
    if (const auto* const block =
          in.Peek(shape.Size(header) + block_codec::kInSlack)) {
      return {block, &in};
    }
  }
  return {FetchStraddling(in, buf, shape), nullptr};
}

void PassShort(duckdb::InputFileReader& in, BlockShape shape) {
  if (const auto* const header = PeekHeader(in, shape)) {
    if (const auto total = shape.Size(header); in.Peek(total)) {
      in.Consume(total);
      return;
    }
  }
  uint32_t buf[kEncWords];
  FetchStraddling(in, buf, shape);
}

}  // namespace irs::block_io
