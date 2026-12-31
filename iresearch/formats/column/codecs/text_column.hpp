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

#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/utils/basic_types.hpp"

namespace irs::codecs {

struct TextHead {
  static TextHead From(byte_type byte) noexcept {
    return {(byte & 1) != 0, static_cast<NullsIn>(byte >> 1)};
  }

  byte_type Byte() const noexcept {
    return static_cast<byte_type>((dictionary ? 1 : 0) |
                                  static_cast<unsigned>(nulls) << 1);
  }

  bool dictionary;
  NullsIn nulls;
};

}  // namespace irs::codecs
