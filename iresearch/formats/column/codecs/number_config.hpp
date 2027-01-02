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

#include "iresearch/index/column_info.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/text_writer.hpp"

namespace irs::codecs {

inline encoding::NumberConfig NumberConfigFor(
  const Compression& compression) noexcept {
  encoding::NumberConfig config{.bit_price = compression.ns_per_bit};
  if (compression.kind == CompressionKind::Compact) {
    config.sampled_blocks = 4;
    config.looks_twice = true;
  }
  return config;
}

inline encoding::TextConfig TextConfigFor(
  const Compression& compression) noexcept {
  auto config = encoding::TextConfig::At(compression.ns_per_bit);
  if (compression.kind == CompressionKind::Compact) {
    config.learn = {.share = 0.4, .least = 4};
  }
  return config;
}

}  // namespace irs::codecs
