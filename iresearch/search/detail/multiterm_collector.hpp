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

#include <absl/hash/hash.h>

#include <algorithm>
#include <cstring>
#include <memory>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/collectors.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/filters/filter_visitor.hpp"
#include "iresearch/search/queries/multiterm_state.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/noncopyable.hpp"
#include "iresearch/utils/string.hpp"

namespace irs {

class MultiTermCollector final : public FieldPrepareCollector {
 public:
  MultiTermCollector(const Scorer* scorer, StatsArena& stats, uint32_t threads)
    : FieldPrepareCollector{scorer, stats, threads, 0, false},
      _slot{StatsSlot(scorer)},
      _threads(threads) {}

  const byte_type* Collect(uint32_t thread, bytes_view term,
                           const PostingMeta& meta) {
    SDB_ASSERT(thread < _threads.size());
    auto& own = _threads[thread];
    auto [it, inserted] = own.terms.try_emplace(term);
    if (inserted) {
      it->second.stats = Allocate(own);
    }
    it->second.counter.Collect(meta);
    return it->second.stats;
  }

  void Finish(StatsArena& stats) final {
    const auto field = _counters.TotalField();
    struct Merged {
      TermCollector counter;
      std::vector<byte_type*> slots;
    };
    TermMap<Merged> merged;
    for (auto& own : _threads) {
      for (auto& [term, slot] : own.terms) {
        auto& one = merged[term];
        one.counter.docs_with_term += slot.counter.docs_with_term;
        one.counter.total_term_freq += slot.counter.total_term_freq;
        one.slots.push_back(slot.stats);
      }
    }
    for (auto& [term, one] : merged) {
      auto* const first = one.slots.front();
      _scorer->collect(first, &field, &one.counter, stats);
      for (size_t i = 1; i != one.slots.size(); ++i) {
        std::memcpy(one.slots[i], first, _slot);
      }
    }
  }

  void Describe(field_id field, TermAt term,
                explain::StatsIndex& out) const final;

  template<typename Visitor>
  void VisitTerms(Visitor&& visitor) const {
    TermMap<TermCollector> merged;
    for (const auto& own : _threads) {
      for (const auto& [term, slot] : own.terms) {
        Accumulate(merged[term], slot.counter);
      }
    }
    for (const auto& own : _threads) {
      for (const auto& [term, slot] : own.terms) {
        visitor(bytes_view{term}, merged.find(term)->second, slot.stats);
      }
    }
  }

 private:
  static constexpr size_t kChunkSlots = 64;

  struct Slot {
    TermCollector counter;
    byte_type* stats = nullptr;
  };

  struct Thread {
    TermMap<Slot> terms;
    std::vector<std::unique_ptr<byte_type[]>> chunks;
    size_t used = 0;
  };

  byte_type* Allocate(Thread& own) {
    if (own.used == own.chunks.size() * kChunkSlots) {
      own.chunks.emplace_back(
        std::make_unique<byte_type[]>(_slot * kChunkSlots));
    }
    auto* const slot =
      own.chunks.back().get() + (own.used % kChunkSlots) * _slot;
    ++own.used;
    return slot;
  }

  size_t _slot;
  containers::Fixed<Thread> _threads;
};

class BlendedTermsCollector final : public FieldPrepareCollector {
 public:
  BlendedTermsCollector(const Scorer* scorer, StatsArena& stats,
                        uint32_t threads)
    : FieldPrepareCollector{scorer, stats, threads}, _threads(threads) {}

  void Collect(uint32_t thread, bytes_view term, const PostingMeta& meta) {
    SDB_ASSERT(thread < _threads.size());
    _threads[thread].try_emplace(term).first->second.Collect(meta);
  }

  void Finish(StatsArena& stats) final {
    const auto field = _counters.TotalField();
    const auto blended = Blended();
    _scorer->collect(const_cast<byte_type*>(_stats), &field, &blended, stats);
  }

  void Describe(field_id field, TermAt term,
                explain::StatsIndex& out) const final;

  TermCollector Blended() const {
    Terms merged;
    for (const auto& terms : _threads) {
      for (const auto& [term, counter] : terms) {
        Accumulate(merged[term], counter);
      }
    }
    TermCollector blended;
    for (const auto& [term, counter] : merged) {
      blended.docs_with_term =
        std::max(blended.docs_with_term, counter.docs_with_term);
      blended.total_term_freq += counter.total_term_freq;
    }
    return blended;
  }

 private:
  using Terms = TermMap<TermCollector>;

  containers::Fixed<Terms> _threads;
};

class MultiTermVisitor : util::Noncopyable {
 public:
  MultiTermVisitor(const PrepareContext& ctx, MultiTermState& state,
                   const TermReader& field)
    : _state{state}, _thread{ctx.thread}, _positions{ctx.needs_terms} {
    _state.Prepare(&field);
    if (ctx.collector == nullptr) {
      return;
    }
    const auto record = ctx.Record();
    if (!ScoresPerDoc(record.scorer)) {
      _stats = record.stats;
      return;
    }
    _collector = &irs::utils::downCast<MultiTermCollector>(*ctx.collector);
    _collector->Field(_thread).Collect(field);
  }

  void Visit(bytes_view term, const PostingMeta& meta, score_t boost,
             TermReader::PositionsOf positions) {
    const byte_type* stats = _stats;
    if (_collector != nullptr) {
      stats = _collector->Collect(_thread, term, meta);
    }
    if (_positions) {
      _state.Push(meta, positions(), boost, stats);
    } else {
      _state.Push(meta, boost, stats);
    }
  }

 private:
  MultiTermState& _state;
  MultiTermCollector* _collector = nullptr;
  const byte_type* _stats = nullptr;
  uint32_t _thread;
  bool _positions;
};

template<typename Terms>
void VisitTerms(Terms& terms, MultiTermVisitor& visitor) {
  do {
    visitor.Visit(terms.value(), terms.cookie(), BoostOf(terms),
                  [&] { return terms.positions(); });
  } while (terms.next());
}

inline PrepareCollector::ptr MakeMultiTermCollector(const Scorer* scorer,
                                                    StatsArena& stats,
                                                    uint32_t threads) {
  if (!ScoresPerDoc(scorer)) {
    return std::make_unique<AllCollector>(scorer, stats);
  }
  return std::make_unique<MultiTermCollector>(scorer, stats, threads);
}

}  // namespace irs
