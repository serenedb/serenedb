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

namespace irs {

struct HtmlCharRef {
  const char* end = nullptr;
  uint32_t cp[2] = {0, 0};
};

HtmlCharRef ParseHtmlNumericRef(const char* p, const char* end) noexcept;
HtmlCharRef ParseHtmlNamedRef(const char* p, const char* end) noexcept;

inline HtmlCharRef ParseHtmlCharRef(const char* amp, const char* end) noexcept {
  const char* p = amp + 1;
  return p != end && *p == '#' ? ParseHtmlNumericRef(p + 1, end)
                               : ParseHtmlNamedRef(p, end);
}

}  // namespace irs
