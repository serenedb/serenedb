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

#include <cstdlib>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

inline constexpr idx_t kTextsAhead = 16;
inline const int kTry = getenv("SDB_TRY") ? atoi(getenv("SDB_TRY")) : 0;

IRS_FORCE_INLINE inline void PrefetchText(const string_t& text) {
  const auto* const bytes =
    text.IsInlined() ? text.GetPrefix() : text.GetPointer();
  __builtin_prefetch(bytes);
  __builtin_prefetch(bytes + text.GetSize() / 2);
}

}  // namespace duckdb
