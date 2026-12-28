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

#include <cstring>

#include "iresearch/common/read_within_page.hpp"
#include "iresearch/common/types/string_type.hpp"

namespace duckdb {

static constexpr idx_t STRING_COPY_SLACK = 64;

//! Copies [size] bytes to [out], which has STRING_COPY_SLACK bytes of room past
//! them: as one constant-size copy where the source can be read that far within
//! its page
[[gnu::always_inline]] inline void CopyBytesWithSlack(void* out,
                                                      const char* data,
                                                      idx_t size) {
  if (size <= STRING_COPY_SLACK) {
    if (const char* readable = ReadableWithinPage(data, STRING_COPY_SLACK)) {
      memcpy(out, readable, STRING_COPY_SLACK);
      return;
    }
  }
  memcpy(out, data, size);
}

[[gnu::always_inline]] inline void CopyStringWithSlack(data_ptr_t out,
                                                       const string_t& value) {
  if (value.IsInlined()) {
    memcpy(out, value.GetData(), string_t::INLINE_LENGTH);
  } else {
    CopyBytesWithSlack(out, value.GetData(), value.GetSize());
  }
}

}  // namespace duckdb
