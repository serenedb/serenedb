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

#include <absl/functional/function_ref.h>
#include <zxc.h>

#include <cstddef>
#include <cstdint>
#include <iresearch/utils/noncopyable.hpp>
#include <memory>
#include <string_view>

#include "network/http/compression.h"

namespace sdb::network::http {

inline constexpr size_t kOutBlock = 16 * 1024;

inline constexpr LevelRange kZstdLevels{.min = -(1 << 17), .max = 8};
inline constexpr LevelRange kBrotliLevels{.min = 1, .max = 6};
inline constexpr LevelRange kDeflateLevels{.min = 1, .max = 9};
inline constexpr LevelRange kZxcLevels{.min = 1, .max = 7};
inline constexpr LevelRange kLz4Levels{.min = 0, .max = 9};

[[noreturn]] void ThrowCodecError(std::string_view coding,
                                  std::string_view detail);
[[noreturn]] void ThrowCorrupt(std::string_view coding,
                               std::string_view detail);

using DecodeSink = absl::FunctionRef<void(std::string_view)>;

class ZxcEncoder : irs::util::Noncopyable {
 public:
  explicit ZxcEncoder(int level);
  ~ZxcEncoder();

  void Encode(std::string_view in, bool finish, message::Writer& out);

 private:
  zxc_cstream* _stream;
};

class ZxcDecoder : irs::util::Noncopyable {
 public:
  ZxcDecoder();

  void Decode(std::string_view in, bool finish, DecodeSink sink);

 private:
  struct Deleter {
    void operator()(zxc_dstream* stream) const noexcept;
  };

  std::unique_ptr<zxc_dstream, Deleter> _stream;
  size_t _out_size;
  std::unique_ptr<uint8_t[]> _out;
};

}  // namespace sdb::network::http
