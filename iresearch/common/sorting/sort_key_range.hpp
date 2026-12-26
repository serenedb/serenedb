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

#include <absl/algorithm/container.h>

#include <span>

#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/sorting/sort_key.hpp"
#include "iresearch/main/client_context.hpp"
#include "ska_sort.hpp"
#include "vergesort.h"

namespace duckdb {

template<typename SORT_KEY>
struct SkaExtractKey {
  using result_type = uint64_t;

  const result_type& operator()(const SORT_KEY& key) const {
    return key.part0;  // FIXME: this should only be used if there is a part0
  }

  bool ByteIsSkippable(const idx_t& offset) const {
    return absl::c_linear_search(sort_skippable_bytes, offset);
  }

  bool Interrupted() const {
    return interrupt_state &&
           interrupt_state->load(std::memory_order_relaxed) ==
             ClientInterruptState::INTERRUPTED;
  }

  bool requires_next_sort;
  idx_t ska_sort_width;
  std::span<const idx_t> sort_skippable_bytes;
  optional_ptr<std::atomic<ClientInterruptState>> interrupt_state;
};

template<typename SORT_KEY, typename ITERATOR>
void SortKeyRange(
  ITERATOR begin, ITERATOR end, idx_t sort_width, bool is_index_sort,
  std::span<const idx_t> sort_skippable_bytes,
  optional_ptr<std::atomic<ClientInterruptState>> interrupt_state) {
  const SkaExtractKey<SORT_KEY> extract_key{
    .requires_next_sort =
      !is_index_sort &&
      (!SORT_KEY::CONSTANT_SIZE || SORT_KEY::INLINE_LENGTH != sizeof(uint64_t)),
    .ska_sort_width = std::min<idx_t>(sort_width, sizeof(uint64_t)),
    .sort_skippable_bytes = sort_skippable_bytes,
    .interrupt_state = interrupt_state,
  };
  const auto fallback = [&extract_key](const ITERATOR& fallback_begin,
                                       const ITERATOR& fallback_end) {
    duckdb_ska_sort::ska_sort(fallback_begin, fallback_end, extract_key);
  };
  duckdb_vergesort::vergesort(begin, end, std::less<SORT_KEY>(), fallback);
}

}  // namespace duckdb
