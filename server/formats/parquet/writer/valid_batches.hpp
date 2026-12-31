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

#include <algorithm>
#include <cstring>
#include <span>

#include "iresearch/vector/validity_mask.hpp"

namespace duckdb {

template<typename T, typename ValueOf, typename Sink>
void ForEachValidBatch(const ValidityMask& mask, idx_t begin, idx_t end,
                       ValueOf&& value_of, Sink&& sink) {
  constexpr idx_t kBatchValues = 8192 / sizeof(T);
  T values[kBatchValues];
  while (begin != end) {
    const auto batch_end = std::min<idx_t>(end, begin + kBatchValues);
    idx_t count = 0;
    if (mask.CannotHaveNull()) {
      for (; begin != batch_end; ++begin) {
        values[count++] = value_of(begin);
      }
    } else {
      for (; begin != batch_end; ++begin) {
        if (mask.RowIsValid(begin)) {
          values[count++] = value_of(begin);
        }
      }
    }
    if (count != 0) {
      sink(std::span<const T>{values, count});
    }
  }
}

template<typename T, typename SRC, typename Convert, typename Sink>
void ForEachBatch(std::span<const SRC> sources, Convert&& convert,
                  Sink&& sink) {
  constexpr idx_t kBatchValues = 8192 / sizeof(T);
  T values[kBatchValues];
  while (!sources.empty()) {
    const auto count = std::min<idx_t>(sources.size(), kBatchValues);
    for (idx_t i = 0; i < count; ++i) {
      values[i] = convert(sources[i]);
    }
    sink(std::span<const T>{values, count});
    sources = sources.subspan(count);
  }
}

template<typename T, typename Sink>
void ForEachValidBatch(const ValidityMask& mask, const T* data, idx_t begin,
                       idx_t end, Sink&& sink) {
  if (mask.CannotHaveNull()) {
    sink(std::span<const T>{data + begin, end - begin});
    return;
  }
  constexpr idx_t kBatchValues = 8192 / sizeof(T);
  T values[kBatchValues];
  while (begin != end) {
    const auto batch_end = std::min<idx_t>(end, begin + kBatchValues);
    idx_t count = 0;
    for (; begin != batch_end; ++begin) {
      std::memcpy(values + count, data + begin, sizeof(T));
      count += mask.RowIsValidUnsafe(begin);
    }
    if (count != 0) {
      sink(std::span<const T>{values, count});
    }
  }
}

}  // namespace duckdb
