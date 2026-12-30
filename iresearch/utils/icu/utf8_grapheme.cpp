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

#include "iresearch/utils/icu/utf8_grapheme.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/compiler.hpp"

namespace irs::utf8_utils {

size_t CountGraphemes(const char* data, size_t size) noexcept {
  size_t count = size != 0 ? 1 : 0;
  grapheme::Scan(
    reinterpret_cast<const byte_type*>(data), size,
    [&](size_t, auto starts) IRS_FORCE_INLINE {
      count += std::popcount(starts);
      return true;
    },
    [&](size_t) IRS_FORCE_INLINE {
      ++count;
      return true;
    });
  return count;
}

size_t NextGraphemeBoundary(const char* data, size_t size,
                            size_t pos) noexcept {
  if (pos >= size) {
    return size;
  }
  const auto* b = reinterpret_cast<const byte_type*>(data);
  auto unit = grapheme::DecodeUnit(b, size, pos);
  auto state = grapheme::Base(unit.props & kGcClassMask);
  for (pos += unit.length; pos < size; pos += unit.length) {
    unit = grapheme::DecodeUnit(b, size, pos);
    const uint8_t t = grapheme::kTransitions[std::to_underlying(state)]
                                            [unit.props & kGcClassMask];
    if ((t & grapheme::kBreak) != 0) {
      return pos;
    }
    state = static_cast<grapheme::State>(t & grapheme::kStateMask);
  }
  return size;
}

size_t PrevGraphemeBoundary(const char* data, size_t size,
                            size_t pos) noexcept {
  if (!IsValid(data, size)) {
    return pos - 1;
  }
  size_t last = 0;
  ForEachGrapheme(data, size, [&](size_t begin, size_t) {
    if (begin >= pos) {
      return false;
    }
    last = begin;
    return true;
  });
  return last;
}

size_t CharRenderWidth(const char* data, size_t size, size_t pos) noexcept {
  return grapheme::DecodeUnit(reinterpret_cast<const byte_type*>(data), size,
                              pos)
           .props >>
         kGcWidthShift;
}

size_t RenderWidth(std::string_view text) noexcept {
  if (absl::c_all_of(text, [](unsigned char byte) {
        return byte >= 0x20 && byte <= 0x7E;
      })) {
    return text.size();
  }
  size_t width = 0;
  ForEachGrapheme(text.data(), text.size(), [&](size_t begin, size_t) {
    width += CharRenderWidth(text.data(), text.size(), begin);
  });
  return width;
}

}  // namespace irs::utf8_utils
