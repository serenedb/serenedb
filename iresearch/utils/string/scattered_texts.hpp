////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2027 SereneDB GmbH, Berlin, Germany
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

#include <cstddef>
#include <cstdlib>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs {

inline constexpr size_t kTextsAhead = 16;

inline const char* DataOf(const duckdb::string_t& text) noexcept {
  return __builtin_unpredictable(text.IsInlined()) ? text.GetPrefix()
                                                   : text.GetPointer();
}

template<typename TextAt>
bool AreTextsScattered(size_t count, TextAt text_at) noexcept {
  constexpr size_t kProbes = 4;
  constexpr ptrdiff_t kNear = ptrdiff_t{1} << 20;
  if (count <= 2 * kTextsAhead) {
    return false;
  }
  const size_t step = count / kProbes;
  for (size_t i = step / 2; i + 1 < count; i += step) {
    const duckdb::string_t* const text = text_at(i);
    const duckdb::string_t* const next = text_at(i + 1);
    if (text && next && text->IsInlined() == next->IsInlined() &&
        std::abs(DataOf(*next) - DataOf(*text)) > kNear) {
      return true;
    }
  }
  return false;
}

template<typename TextAt>
IRS_FORCE_INLINE void PrefetchTextAhead(size_t i, size_t count,
                                        TextAt text_at) noexcept {
  if (i + 2 * kTextsAhead >= count) {
    return;
  }
  if (const duckdb::string_t* const text = text_at(i + kTextsAhead)) {
    const char* const data = DataOf(*text);
    __builtin_prefetch(data);
    __builtin_prefetch(data + text->GetSize());
  }
  __builtin_prefetch(text_at(i + 2 * kTextsAhead));
}

}  // namespace irs
