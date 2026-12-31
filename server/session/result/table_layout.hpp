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
#include <string>
#include <string_view>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

enum class ValueRenderAlignment : uint8_t {
  LEFT,
  MIDDLE,
  RIGHT,
};

inline idx_t LeftPadding(idx_t padding, ValueRenderAlignment alignment) {
  switch (alignment) {
    case ValueRenderAlignment::LEFT:
      return 0;
    case ValueRenderAlignment::MIDDLE:
      return padding / 2;
    case ValueRenderAlignment::RIGHT:
      return padding;
  }
  SDB_UNREACHABLE();
}

IRS_FORCE_INLINE inline void AppendAligned(std::string& out,
                                           std::string_view text,
                                           idx_t text_width, idx_t column_width,
                                           ValueRenderAlignment alignment) {
  const auto padding =
    column_width > text_width ? column_width - text_width : 0;
  const auto left = LeftPadding(padding, alignment);
  if (left > 0) {
    out.append(left, ' ');
  }
  out += text;
  if (padding > left) {
    out.append(padding - left, ' ');
  }
}

}  // namespace duckdb
