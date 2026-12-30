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
#include <bit>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/search/bitset/exclude_block.hpp"
#include "iresearch/search/bitset/window.hpp"
#include "iresearch/search/fill/concept.hpp"
#include "iresearch/search/leaf/posting_fill.hpp"
#include "iresearch/search/probe/concept.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::fill {

template<Producer Leaf, size_t N = 0>
class AndLeaves {
 public:
  template<typename Init>
  AndLeaves(size_t size, Init&& init)
    : _leaves{size, std::forward<Init>(init)} {
    SDB_ASSERT(!_leaves.empty());
  }

  doc_id_t Restrict(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    const auto words = detail::WindowWords(min, max);
    doc_id_t next = 0;
    auto live = static_cast<uint32_t>(std::popcount(LiveWordMask(mask, words)));
    detail::Scratch own;
    for (size_t i = 0, last = _leaves.size() - 1;; ++i) {
      if (live == 0) {
        return next;
      }
      if (Probes(live, _leaves[i], min, max, mask, words)) {
        SlackBuf<doc_id_t, detail::kProbeWindow, doc_limits::kDocsSlack> docs;
        auto n = detail::TakeDocs(min, mask, words, docs.data());
        n = Keep(docs.data(), n, docs.data(), i);
        detail::PutDocs(min, docs.data(), n, mask);
        return next;
      }
      detail::Clear(own.data(), words);
      next = std::max(next, _leaves[i].FillOr(min, max, own.data()));
      if (i == last) {
        detail::And(mask, own.data(), words);
        return next;
      }
      live = detail::AndLive(mask, own.data(), words);
    }
  }

  uint32_t Keep(const doc_id_t* in, uint32_t n, doc_id_t* out,
                size_t from = 0) {
    SDB_ASSERT(from < _leaves.size());
    for (auto i = from; i != _leaves.size(); ++i) {
      n = _leaves[i].Keep(in, n, out);
      in = out;
      if (n == 0) {
        return 0;
      }
    }
    return n;
  }

 private:
  IRS_FORCE_INLINE static bool Probes(uint32_t live, Leaf& leaf, doc_id_t min,
                                      doc_id_t max,
                                      const uint64_t* IRS_RESTRICT mask,
                                      size_t words) {
    if (!leaf.FillCostAbove(live * detail::kProbeSteps, min, max)) {
      return false;
    }
    const auto card = static_cast<uint32_t>(CountBits(mask, words));
    return card < detail::kProbeWindow &&
           leaf.FillCostAbove(card * detail::kProbeSteps, min, max);
  }

  containers::Fixed<Leaf, N> _leaves;
};

extern template class AndLeaves<detail::PostingFill<duckdb::MemoryReader>>;
extern template class AndLeaves<detail::PostingFill<duckdb::InputFileReader>>;

template<probe::Type Leaf>
class ProbedAndNot {
 public:
  template<typename Args>
  ProbedAndNot(std::piecewise_construct_t, Args&& probe)
    : _probe{std::make_from_tuple<Leaf>(std::forward<Args>(probe))} {}

  ProbedAndNot(ProbedAndNot&&) = delete;
  ProbedAndNot& operator=(ProbedAndNot&&) = delete;

  IRS_FORCE_INLINE doc_id_t Probe(doc_id_t target) {
    return _probe.Probe(target);
  }

  IRS_FORCE_INLINE bool Test(doc_id_t doc)
    requires requires(Leaf& probe) { probe.Test(doc); }
  {
    return _probe.Test(doc);
  }

  void Remove(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    RemoveBits(min, max, mask, [](size_t, uint32_t) IRS_FORCE_INLINE {});
  }

  void Remove(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
              score_t* IRS_RESTRICT scores, score_t reset) {
    RemoveBits(min, max, mask, [&](size_t w, uint32_t bit) IRS_FORCE_INLINE {
      scores[w * detail::kWindowBits + bit] = reset;
    });
  }

 private:
  template<typename OnRemoved>
  IRS_FORCE_INLINE void RemoveBits(doc_id_t min, doc_id_t max,
                                   uint64_t* IRS_RESTRICT mask,
                                   OnRemoved&& on_removed) {
    const auto words = detail::WindowWords(min, max);
    if constexpr (kWords) {
      for (uint32_t w = 0; w != words; ++w) {
        const auto removed = mask[w] & Excluded(min, w);
        mask[w] &= ~removed;
        ForEachSetBit(
          removed, [&](uint32_t bit) IRS_FORCE_INLINE { on_removed(w, bit); });
      }
      return;
    } else {
      auto base = min;
      if constexpr (requires(Leaf& probe) { probe.Test(min); }) {
        for (size_t w = 0; w != words; ++w, base += detail::kWindowBits) {
          auto live = mask[w];
          ForEachSetBit(mask[w], [&](uint32_t bit) IRS_FORCE_INLINE {
            if (_probe.Test(base + bit)) {
              UnsetBit(live, bit);
              on_removed(w, bit);
            }
          });
          mask[w] = live;
        }
        return;
      } else {
        auto next = _probe.Probe(min);
        for (size_t w = 0; w != words && next < max;
             ++w, base += detail::kWindowBits) {
          if (next >= base + static_cast<doc_id_t>(detail::kWindowBits)) {
            continue;
          }
          auto live = mask[w];
          ForEachSetBit(mask[w], [&](uint32_t bit) IRS_FORCE_INLINE {
            const doc_id_t doc = base + bit;
            if (doc < next) {
              return;
            }
            next = _probe.Probe(doc);
            if (next == doc) {
              UnsetBit(live, bit);
              on_removed(w, bit);
            }
          });
          mask[w] = live;
        }
      }
    }
  }

  static constexpr bool kWords = requires(const Leaf& probe) {
    probe.Words();
    probe.WordCount();
  };

  IRS_FORCE_INLINE uint64_t Excluded(doc_id_t min, uint32_t w) const noexcept {
    return detail::WordAt(_probe.Words(), _probe.WordCount(),
                          min + w * detail::kWindowBits);
  }

  Leaf _probe;
};

template<typename Leaves>
class FilledAndNot {
 public:
  template<typename LeavesArgs>
  FilledAndNot(std::piecewise_construct_t, LeavesArgs&& leaves)
    : _leaves{std::make_from_tuple<Leaves>(std::forward<LeavesArgs>(leaves))} {}

  FilledAndNot(FilledAndNot&&) = delete;
  FilledAndNot& operator=(FilledAndNot&&) = delete;

  void Remove(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask) {
    _leaves.Visit(max,
                  [&](auto& leaf) { return leaf.FillAndNot(min, max, mask); });
  }

  uint32_t Drop(const doc_id_t* in, uint32_t n, doc_id_t* out) {
    if (in != out) {
      std::copy_n(in, n, out);
    }
    _leaves.Each([&](auto& leaf) {
      if (n != 0) {
        n = leaf.Drop(out, n, out);
      }
    });
    return n;
  }

  void Remove(doc_id_t min, doc_id_t max, uint64_t* IRS_RESTRICT mask,
              score_t* IRS_RESTRICT scores, score_t reset) {
    const auto words = detail::WindowWords(min, max);
    uint64_t before[detail::kWindowWords];
    std::copy_n(mask, words, before);
    Remove(min, max, mask);
    for (size_t w = 0; w != words; ++w) {
      ForEachSetBit(before[w] & ~mask[w], [&](uint32_t bit) IRS_FORCE_INLINE {
        scores[w * detail::kWindowBits + bit] = reset;
      });
    }
  }

 private:
  Leaves _leaves;
};

}  // namespace irs::fill
