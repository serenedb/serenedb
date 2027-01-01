////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2020 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/base/optimization.h>
#include <absl/functional/function_ref.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <memory>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/search/explain/stats.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/search/scorers/stats_arena.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"

namespace irs {

inline size_t GetStatsSize(const Scorer* scorer) noexcept {
  return scorer ? scorer->stats_size() : 0;
}

inline size_t StatsSlot(const Scorer* scorer) noexcept {
  return (std::max<size_t>(GetStatsSize(scorer), 8) + 7) / 8 * 8;
}

struct FieldCollector {
  void Collect(const TermReader& field) noexcept;

  uint64_t docs_with_field = 0;
  uint64_t total_term_freq = 0;
};

template<typename T>
using TermMap =
  containers::FlatHashMap<bstring, T,
                          absl::TransparentHash<bstring, bytes_view>>;

//! The only table of `count` that isn't empty, or nullptr
template<typename TableOf>
auto OnlyFilled(size_t count, const TableOf& table_of)
  -> decltype(&table_of(size_t{0})) {
  decltype(&table_of(size_t{0})) only = nullptr;
  for (size_t i = 0; i != count; ++i) {
    const auto& table = table_of(i);
    if (table.empty()) {
      continue;
    }
    if (only) {
      return nullptr;
    }
    only = &table;
  }
  return only;
}

struct TermCollector {
  void Collect(const PostingMeta& meta) noexcept {
    docs_with_term += meta.docs_count;
    total_term_freq += meta.freq;
  }

  uint64_t docs_with_term = 0;
  uint64_t total_term_freq = 0;
};

inline void Accumulate(FieldCollector& into,
                       const FieldCollector& from) noexcept {
  into.docs_with_field += from.docs_with_field;
  into.total_term_freq += from.total_term_freq;
}

inline void Accumulate(TermCollector& into,
                       const TermCollector& from) noexcept {
  into.docs_with_term += from.docs_with_term;
  into.total_term_freq += from.total_term_freq;
}

struct ABSL_CACHELINE_ALIGNED CounterBlock {
  static constexpr size_t kTerms =
    (ABSL_CACHELINE_SIZE - sizeof(FieldCollector)) / sizeof(TermCollector);

  FieldCollector field;
  TermCollector terms[kTerms];
};

class CounterSlots {
 public:
  CounterSlots(uint32_t threads, size_t terms)
    : _blocks(static_cast<size_t>(threads) * BlocksPerThread(terms)),
      _per_thread{BlocksPerThread(terms)},
      _terms{terms},
      _threads{threads} {
    SDB_ASSERT(threads >= 1);
  }

  uint32_t Threads() const noexcept { return _threads; }

  size_t Terms() const noexcept { return _terms; }

  FieldCollector& Field(uint32_t thread) noexcept {
    SDB_ASSERT(thread < _threads);
    return _blocks[static_cast<size_t>(thread) * _per_thread].field;
  }

  TermCollector& Term(uint32_t thread, size_t i) noexcept {
    SDB_ASSERT(thread < _threads);
    SDB_ASSERT(i < _terms);
    return _blocks[static_cast<size_t>(thread) * _per_thread +
                   i / CounterBlock::kTerms]
      .terms[i % CounterBlock::kTerms];
  }

  FieldCollector TotalField() const noexcept {
    FieldCollector out;
    for (size_t t = 0; t != _threads; ++t) {
      Accumulate(out, _blocks[t * _per_thread].field);
    }
    return out;
  }

  TermCollector TotalTerm(size_t i) const noexcept {
    SDB_ASSERT(i < _terms);
    TermCollector out;
    for (size_t t = 0; t != _threads; ++t) {
      Accumulate(out, _blocks[t * _per_thread + i / CounterBlock::kTerms]
                        .terms[i % CounterBlock::kTerms]);
    }
    return out;
  }

 private:
  static size_t BlocksPerThread(size_t terms) noexcept {
    return std::max<size_t>(
      1, (terms + CounterBlock::kTerms - 1) / CounterBlock::kTerms);
  }

  containers::Fixed<CounterBlock> _blocks;
  size_t _per_thread;
  size_t _terms;
  uint32_t _threads;
};

class CompoundCollector;

class PrepareCollector {
 public:
  using ptr = std::unique_ptr<PrepareCollector>;
  using TermAt = absl::FunctionRef<bytes_view(size_t i)>;

  PrepareCollector(const Scorer* scorer, bool counts) noexcept
    : _scorer{scorer}, _counts{counts} {
    SDB_ASSERT(_scorer);
  }

  virtual ~PrepareCollector() = default;

  virtual void Finish(StatsArena& stats) = 0;

  virtual void Describe(field_id field, TermAt term,
                        explain::StatsIndex& out) const;

  virtual CompoundCollector* AsCompound() noexcept { return nullptr; }

  const Scorer* GetScorer() const noexcept { return _scorer; }

  bool Counts() const noexcept { return _counts; }

  detail::StatsRecord Record() const noexcept { return {_stats, _scorer}; }

 protected:
  const byte_type* _stats = nullptr;
  const Scorer* _scorer = nullptr;
  bool _counts = false;
};

class FieldPrepareCollector : public PrepareCollector {
 public:
  FieldPrepareCollector(const Scorer* scorer, StatsArena& stats,
                        uint32_t threads)
    : FieldPrepareCollector{scorer, stats, threads, 0, true} {}

  FieldCollector& Field(uint32_t thread) noexcept {
    return _counters.Field(thread);
  }

  FieldCollector FieldTotal() const noexcept { return _counters.TotalField(); }

  TermCollector TermTotal(size_t i) const noexcept {
    return _counters.TotalTerm(i);
  }

 protected:
  FieldPrepareCollector(const Scorer* scorer, StatsArena& stats,
                        uint32_t threads, size_t terms, bool own_slot)
    : PrepareCollector{scorer, true}, _counters{threads, terms} {
    if (own_slot) {
      _stats = stats.Allocate(StatsSlot(scorer));
    }
  }

  CounterSlots _counters;
};

class ByTermsCollector final : public FieldPrepareCollector {
 public:
  ByTermsCollector(const Scorer* scorer, size_t size, StatsArena& stats,
                   uint32_t threads);

  using PrepareCollector::Record;

  detail::StatsRecord Record(size_t i) const noexcept {
    SDB_ASSERT(i < _size);
    return {_stats + i * _slot, _scorer};
  }

  TermCollector& Term(uint32_t thread, size_t i) noexcept {
    return _counters.Term(thread, i);
  }

  size_t Size() const noexcept { return _size; }

  void Finish(StatsArena& stats) final;

  void Describe(field_id field, TermAt term,
                explain::StatsIndex& out) const final;

 private:
  size_t _size;
  size_t _slot;
};

class SlotsCollector : public FieldPrepareCollector {
 public:
  SlotsCollector(const Scorer* scorer, size_t terms, StatsArena& stats,
                 uint32_t threads)
    : FieldPrepareCollector{scorer, stats, threads, terms, true} {}

  TermCollector& Term(uint32_t thread, size_t i) noexcept {
    return _counters.Term(thread, i);
  }

  void Finish(StatsArena& stats) override;

  void Describe(field_id field, TermAt term,
                explain::StatsIndex& out) const override;
};

class ExpandedSlotsCollector final : public SlotsCollector {
 public:
  using Terms = TermMap<TermCollector>;

  ExpandedSlotsCollector(const Scorer* scorer, size_t terms, size_t expanded,
                         StatsArena& stats, uint32_t threads)
    : SlotsCollector{scorer, terms, stats, threads},
      _expanded_size{expanded},
      _expanded(static_cast<size_t>(threads) * expanded) {}

  template<typename Self>
  auto& Expanded(this Self& self, uint32_t thread, size_t i) noexcept {
    SDB_ASSERT(i < self._expanded_size);
    return self._expanded[thread * self._expanded_size + i];
  }

  void VisitExpanded(
    absl::FunctionRef<void(bytes_view term, const TermCollector& counts)>
      visitor) const;

  void Finish(StatsArena& stats) final;

  void Describe(field_id field, TermAt term,
                explain::StatsIndex& out) const final;

 private:
  template<typename Visitor>
  void WalkExpanded(Visitor&& visitor) const;

  size_t _expanded_size;
  containers::Fixed<Terms> _expanded;
};

class AllCollector final : public PrepareCollector {
 public:
  AllCollector(const Scorer* scorer, StatsArena& stats)
    : PrepareCollector{scorer, false} {
    _stats = stats.Allocate(StatsSlot(scorer));
  }

  void Finish(StatsArena& stats) final;
};

class CompoundCollector final : public PrepareCollector {
 public:
  explicit CompoundCollector(const Scorer* scorer) noexcept
    : PrepareCollector{scorer, false} {}

  void Add(PrepareCollector::ptr child) {
    _counts |= child && child->Counts();
    _children.emplace_back(std::move(child));
  }

  CompoundCollector* AsCompound() noexcept final { return this; }

  PrepareCollector* Child(size_t i) const noexcept {
    return _children[i].get();
  }

  auto Size() const noexcept { return _children.size(); }

  void Finish(StatsArena& stats) final;

 private:
  std::vector<PrepareCollector::ptr> _children;
};

}  // namespace irs
