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

#include <absl/container/inlined_vector.h>

#include <algorithm>
#include <cstring>
#include <memory>
#include <span>
#include <utility>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/filters/visitor.hpp"
#include "iresearch/search/queries/multiterm_state.hpp"
#include "iresearch/search/scorers/collectors.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/noncopyable.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs {

class MultiTermCollector final : public FieldPrepareCollector {
 public:
  MultiTermCollector(const Scorer* scorer, StatsArena& stats, uint32_t threads)
    : FieldPrepareCollector{scorer, stats, threads, 0, false},
      _arena{stats},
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
    VisitMerged([&](bytes_view, const TermCollector& counter, Slots slots) {
      auto* const first = slots.front();
      _scorer->collect(first, &field, &counter, stats);
      for (auto* slot : slots.subspan(1)) {
        std::memcpy(slot, first, _slot);
      }
    });
  }

  void Describe(field_id field, TermAt term,
                explain::StatsIndex& out) const final;

  template<typename Visitor>
  void VisitTerms(Visitor&& visitor) const {
    VisitMerged(
      [&](bytes_view term, const TermCollector& counter, Slots slots) {
        for (const auto* stats : slots) {
          visitor(term, counter, stats);
        }
      });
  }

 private:
  static constexpr size_t kChunkSlots = 64;

  using Slots = std::span<byte_type* const>;

  struct Slot {
    TermCollector counter;
    byte_type* stats = nullptr;
  };

  struct Thread {
    TermMap<Slot> terms;
    byte_type* chunk = nullptr;
    size_t left = 0;
  };

  struct Merged {
    TermCollector counter;
    absl::InlinedVector<byte_type*, 1> slots;
  };

  //! Visits every term once, with its counts in all threads and its slot in each
  template<typename Visitor>
  void VisitMerged(Visitor&& visitor) const {
    const auto* only =
      OnlyFilled(_threads.size(), [&](size_t thread) -> const auto& {
        return _threads[thread].terms;
      });
    if (only) {
      for (const auto& [term, slot] : *only) {
        visitor(term, slot.counter, Slots{&slot.stats, 1});
      }
      return;
    }
    containers::FlatHashMap<bytes_view, Merged> merged;
    for (const auto& own : _threads) {
      merged.reserve(own.terms.size());
      for (const auto& [term, slot] : own.terms) {
        auto& one = merged[term];
        Accumulate(one.counter, slot.counter);
        one.slots.push_back(slot.stats);
      }
    }
    for (const auto& [term, one] : merged) {
      visitor(term, one.counter, Slots{one.slots});
    }
  }

  byte_type* Allocate(Thread& own) {
    if (own.left == 0) {
      own.chunk = _arena.Allocate(_slot * kChunkSlots);
      own.left = kChunkSlots;
    }
    --own.left;
    return std::exchange(own.chunk, own.chunk + _slot);
  }

  StatsArena& _arena;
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
    TermCollector blended;
    const auto blend = [&](const auto& terms) {
      for (const auto& [term, counter] : terms) {
        blended.docs_with_term =
          std::max(blended.docs_with_term, counter.docs_with_term);
        blended.total_term_freq += counter.total_term_freq;
      }
    };
    const auto* only =
      OnlyFilled(_threads.size(), [&](size_t thread) -> const auto& {
        return _threads[thread];
      });
    if (only) {
      blend(*only);
      return blended;
    }
    containers::FlatHashMap<bytes_view, TermCollector> merged;
    for (const auto& terms : _threads) {
      for (const auto& [term, counter] : terms) {
        Accumulate(merged[term], counter);
      }
    }
    blend(merged);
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
