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

#include <llhttp.h>

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "server/network/http/common.hpp"
#include "server/network/http/request.hpp"
#include "iresearch/utils/containers/message_buffer.hpp"

namespace sdb::network {

enum class H1Event : uint8_t {
  NeedMore,
  Head,
  Error,
};

struct H1FeedResult {
  size_t consumed;
  H1Event event;
};

struct H1BodyResult {
  size_t consumed;
  bool done;
  bool error;
};

struct H1Limits {
  size_t max_head_bytes = 64u * 1024;
  uint64_t max_body_bytes = http::kEsMaxBodyBytes;
};

class H1Codec final {
 public:
  explicit H1Codec(H1Limits limits = {});

  [[nodiscard]] H1FeedResult ParseHead(std::string_view input) noexcept;

  [[nodiscard]] size_t HeadSize() const noexcept { return _head_size; }

  [[nodiscard]] HttpRequest TakeHead(message::SequenceView head);

  [[nodiscard]] H1BodyResult DecodeBody(std::string_view input,
                                        message::Writer& out) noexcept;

  [[nodiscard]] uint64_t ContentLength() const noexcept {
    return _content_length;
  }
  [[nodiscard]] bool IsChunked() const noexcept { return _chunked; }
  [[nodiscard]] bool ExpectsContinue() const noexcept {
    return _expects_continue;
  }
  [[nodiscard]] uint64_t MaxBodyBytes() const noexcept {
    return _limits.max_body_bytes;
  }
  [[nodiscard]] bool KeepAlive() const noexcept { return _keep_alive; }
  [[nodiscard]] bool Failed() const noexcept {
    return _error_status != http::HttpStatus::None;
  }
  [[nodiscard]] http::HttpStatus ErrorStatus() const noexcept {
    return Failed() ? _error_status : http::HttpStatus::BadRequest;
  }

  void Reset() noexcept;

 private:
  struct Range {
    uint32_t offset = 0;
    uint32_t size = 0;
  };
  struct FieldRange {
    Range raw;
    Range value;
  };

  static int OnUrl(llhttp_t* parser, const char* at, size_t length);
  static int OnHeaderField(llhttp_t* parser, const char* at, size_t length);
  static int OnHeaderValue(llhttp_t* parser, const char* at, size_t length);
  static int OnHeadersComplete(llhttp_t* parser);
  static int OnBody(llhttp_t* parser, const char* at, size_t length);
  static int OnMessageComplete(llhttp_t* parser);

  int Fail(http::HttpStatus status) noexcept;
  void Extend(Range& range, const char* at, size_t length) noexcept;

  H1Limits _limits;
  llhttp_t _parser;
  const char* _input{nullptr};
  Range _target;
  std::vector<FieldRange> _ranges;
  std::vector<HttpRequest::Field> _fields;
  std::string _head_copy;
  uint64_t _content_length{0};
  uint64_t _body_bytes{0};
  size_t _head_size{0};
  message::Writer* _body_out{nullptr};
  bool _chunked{false};
  bool _expects_continue{false};
  bool _last_was_value{false};
  bool _keep_alive{true};
  bool _paused{false};
  bool _body_done{false};
  http::HttpStatus _error_status = http::HttpStatus::None;
};

}  // namespace sdb::network
