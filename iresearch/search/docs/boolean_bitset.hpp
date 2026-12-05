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
#include <cstdint>
#include <utility>

#include "iresearch/search/detail/bitset_build.hpp"
#include "iresearch/search/detail/bitset_of.hpp"
#include "iresearch/search/detail/bitset_storage.hpp"
#include "iresearch/search/docs/root.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::docs {

class BooleanBitset : public Root {
 public:
  explicit BooleanBitset(detail::BitsetStorage&& set) noexcept
    : _set{std::move(set)} {}

  uint32_t Run(doc_id_t min, doc_id_t max, doc_id_t* IRS_RESTRICT out) final {
    constexpr auto kBits = detail::BitsetStorage::kBits;
    const auto* const words = _set.Words();
    const uint64_t total = uint64_t{_set.WordCount()} * kBits;
    const uint64_t lo = min;
    const uint64_t hi =
      std::min<uint64_t>(doc_limits::eof(max) ? total : max, total);
    if (lo >= hi) {
      return 0;
    }
    const auto first = static_cast<uint32_t>(lo / kBits);
    const auto last = static_cast<uint32_t>((hi - 1) / kBits);
    if (lo % kBits == 0 && hi % kBits == 0) {
      return static_cast<uint32_t>(MaterializeRange(static_cast<doc_id_t>(lo),
                                                    words + first,
                                                    last - first + 1, out) -
                                   out);
    }
    const auto head = words[first] & HeadMask(lo);
    if (first == last) {
      return static_cast<uint32_t>(
        MaterializeWord(first * kBits, head & TailMask(hi), out) - out);
    }
    auto* end = MaterializeWord(first * kBits, head, out);
    end = MaterializeRange((first + 1) * kBits, words + first + 1,
                           last - first - 1, end);
    end = MaterializeWord(last * kBits, words[last] & TailMask(hi), end);
    return static_cast<uint32_t>(end - out);
  }

 private:
  detail::BitsetStorage _set;
};

}  // namespace irs::docs
namespace irs::detail {

template<>
inline constexpr uint64_t kFoldPostings<docs::Root::ptr> = 4;
template<>
inline constexpr FoldEmit kFoldEmit<docs::Root::ptr>{0.0, 1.0, true};

template<>
struct BitsetNode<docs::Root::ptr> {
  template<typename P>
  static docs::Root::ptr Make(BitsetBuckets&& buckets,
                              const duckdb::InputFile* doc, doc_id_t docs_count,
                              TableFilter*) {
    return memory::make_managed<docs::BooleanBitset>(
      BuildBitset<P>(buckets, doc, docs_count));
  }
};

}  // namespace irs::detail
