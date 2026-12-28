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

#include <absl/base/internal/endian.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/containers/message_buffer.hpp"
#include "server/network/pg/wire.hpp"

namespace irs::pg {

struct FrameHead {
  char type = 0;
  uint32_t length = 0;
};

struct Frame {
  std::string_view payload;
  size_t recv_consume = 0;
  char type = 0;
  FrameStatus status = FrameStatus::NeedMore;
};

class FrameReader {
 public:
  explicit FrameReader(duckdb::message::Buffer& recv) noexcept : _recv{recv} {}

  std::optional<FrameHead> Peek(FrameKind kind) const;
  Frame TryAssemble(FrameKind kind, uint32_t max_len);

  void Consume(const Frame& frame) noexcept {
    if (frame.recv_consume) {
      _recv.Consume(frame.recv_consume);
    }
  }

 private:
  duckdb::message::Buffer& _recv;
  std::string _scratch;
  duckdb::message::ReadCursor _wait;
};

inline std::optional<FrameHead> FrameReader::Peek(FrameKind kind) const {
  const size_t tag = kind == FrameKind::Typed ? kFrameTag : 0;
  const size_t header = tag + kInt32;
  std::array<uint8_t, kFrameHeader> bytes;
  if (const auto front = _recv.Front(); front.size() >= header) {
    std::memcpy(bytes.data(), front.data(), header);
  } else if (const auto view = _recv.ReadableView(header); !view.Empty()) {
    view.CopyTo(bytes.data());
  } else {
    return std::nullopt;
  }
  return FrameHead{
    .type = tag == 0 ? '\0' : static_cast<char>(bytes[0]),
    .length = absl::big_endian::Load32(bytes.data() + tag),
  };
}

inline Frame FrameReader::TryAssemble(FrameKind kind, uint32_t max_len) {
  const auto parsed = ParseFrame(_recv.Front(), kind, max_len);
  if (parsed.status == FrameStatus::Ok) {
    return Frame{
      .payload = parsed.payload,
      .recv_consume = parsed.consumed,
      .type = parsed.type,
      .status = FrameStatus::Ok,
    };
  }
  if (parsed.status != FrameStatus::NeedMore) {
    return Frame{.status = parsed.status};
  }
  const auto head = Peek(kind);
  if (!head) {
    return {};
  }
  if (head->length < kInt32) {
    return Frame{.status = FrameStatus::Malformed};
  }
  if (head->length > max_len) {
    return Frame{.status = FrameStatus::TooLarge};
  }
  const size_t total =
    (kind == FrameKind::Typed ? kFrameTag : 0) + head->length;
  const auto view = _recv.ReadableView(total, _wait);
  if (view.Empty()) {
    return {};
  }
  const auto flat = view.Copy(_scratch);
  _recv.Consume(total);
  const auto split = ParseFrame(flat, kind, max_len);
  return Frame{
    .payload = split.payload,
    .type = split.type,
    .status = split.status,
  };
}

}  // namespace irs::pg
