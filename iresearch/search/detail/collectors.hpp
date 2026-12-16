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
#include <concepts>
#include <cstddef>
#include <cstring>
#include <memory>
#include <span>
#include <tuple>
#include <vector>

#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/detail/stats_arena.hpp"
#include "iresearch/search/explain/stats.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/tracked.hpp"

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

struct TermHash {
  using is_transparent = void;

  size_t operator()(bytes_view term) const noexcept {
    return absl::HashOf(term);
  }
};

struct TermEq {
  using is_transparent = void;

  bool operator()(bytes_view lhs, bytes_view rhs) const noexcept {
    return lhs == rhs;
  }
};

template<typename T>
using TermMap =
  irs::containers::TrackedFlatHashMap<bytes_view, T, TermHash, TermEq>;

template<typename T, typename Make>
T& Intern(TermMap<T>& terms, ArenaAllocator& keys, bytes_view term,
          size_t prefix, Make&& make) {
  const auto bytes = prefix + term.size();
  auto* const mem = static_cast<byte_type*>(
    prefix == 0 ? keys.Allocate(bytes)
                : keys.AllocateAligned(bytes, alignof(std::max_align_t)));
  bool inserted = false;
  const auto it = terms.lazy_emplace(term, [&](const auto& ctor) noexcept {
    if (!term.empty()) {
      std::memcpy(mem + prefix, term.data(), term.size());
    }
    ctor(bytes_view{mem + prefix, term.size()}, make(mem));
    inserted = true;
  });
  if (!inserted) {
    keys.Shrink(mem, bytes, 0);
  }
  return it->second;
}

struct TermCollector {
  void Collect(const PostingMeta& meta) noexcept {
    docs_with_term += meta.docs_count;
    total_term_freq += meta.freq;
  }

  uint64_t docs_with_term = 0;
  uint64_t total_term_freq = 0;
};

template<typename Value>
struct TermThread {
  explicit TermThread(TrackedAllocator<> account)
    : budget{account}, keys{budget}, terms{TrackedAllocator<>{budget}} {}

  TermCollector& Intern(bytes_view term)
    requires std::same_as<Value, TermCollector>
  {
    return irs::Intern(terms, keys, term, 0,
                       [](byte_type*) noexcept { return TermCollector{}; });
  }

  LocalBudget budget;
  ArenaAllocator keys;
  TermMap<Value> terms;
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

template<typename Thread>
containers::Fixed<Thread> PerThread(StatsArena& stats, uint32_t threads) {
  return {stats.Arena(), threads, std::piecewise_construct,
          [&](size_t) { return std::tuple{stats.Allocator()}; }};
}

struct alignas(ABSL_CACHELINE_SIZE) CounterBlock {
  static constexpr size_t kTerms =
    (ABSL_CACHELINE_SIZE - sizeof(FieldCollector)) / sizeof(TermCollector);

  FieldCollector field;
  TermCollector terms[kTerms];
};

class CounterSlots {
 public:
  CounterSlots(ArenaAllocator& arena, uint32_t threads, size_t terms)
    : _blocks{arena, static_cast<size_t>(threads) * BlocksPerThread(terms)},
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
  using ptr = ArenaUniquePtr<PrepareCollector>;
  using TermAt = absl::FunctionRef<bytes_view(size_t i)>;

  explicit PrepareCollector(const Scorer* scorer) noexcept : _scorer{scorer} {
    SDB_ASSERT(_scorer);
  }

  virtual ~PrepareCollector() = default;

  virtual void Finish(StatsArena& stats) = 0;

  virtual void Describe(field_id field, TermAt term,
                        explain::StatsIndex& out) const;

  virtual CompoundCollector* AsCompound() noexcept { return nullptr; }

  const Scorer* GetScorer() const noexcept { return _scorer; }

  detail::StatsRecord Record() const noexcept { return {_stats, _scorer}; }

 protected:
  const byte_type* _stats = nullptr;
  const Scorer* _scorer = nullptr;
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
    : PrepareCollector{scorer}, _counters{stats.Arena(), threads, terms} {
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

 protected:
  ArenaAppender<explain::TermStats> SlotTerms(TermAt term,
                                              ArenaAllocator& arena) const;
};

class ExpandedSlotsCollector final : public SlotsCollector {
 public:
  ExpandedSlotsCollector(const Scorer* scorer, size_t terms, size_t expanded,
                         StatsArena& stats, uint32_t threads)
    : SlotsCollector{scorer, terms, stats, threads},
      _account{stats.Allocator()},
      _expanded_size{expanded},
      _threads{PerThread<Thread>(stats, threads)} {}

  void CollectExpanded(uint32_t thread, size_t slot, bytes_view term,
                       const PostingMeta& meta) {
    SDB_ASSERT(slot < _expanded_size);
    _threads[thread].Collect(static_cast<uint32_t>(slot), term, meta);
  }

  void VisitExpanded(
    absl::FunctionRef<void(bytes_view term, const TermCollector& counts)>
      visitor) const;

  void Finish(StatsArena& stats) final;

  void Describe(field_id field, TermAt term,
                explain::StatsIndex& out) const final;

 private:
  struct Thread : TermThread<TermCollector> {
    explicit Thread(TrackedAllocator<> account)
      : TermThread{account}, key{TrackedAllocator<byte_type>{budget}} {}

    void Collect(uint32_t slot, bytes_view term, const PostingMeta& meta) {
      key.resize(sizeof(slot) + term.size());
      std::memcpy(key.data(), &slot, sizeof(slot));
      if (!term.empty()) {
        std::memcpy(key.data() + sizeof(slot), term.data(), term.size());
      }
      Intern(key).Collect(meta);
    }

    TrackedBstring key;
  };

  template<typename Visitor>
  void WalkExpanded(Visitor&& visitor) const;

  TrackedAllocator<> _account;
  size_t _expanded_size;
  containers::Fixed<Thread> _threads;
};

class AllCollector final : public PrepareCollector {
 public:
  AllCollector(const Scorer* scorer, StatsArena& stats)
    : PrepareCollector{scorer} {
    _stats = stats.Allocate(StatsSlot(scorer));
  }

  void Finish(StatsArena& stats) final;
};

class CompoundCollector final : public PrepareCollector {
 public:
  CompoundCollector(const Scorer* scorer,
                    ArenaVector<PrepareCollector::ptr>&& children) noexcept
    : PrepareCollector{scorer}, _children{std::move(children)} {}

  CompoundCollector* AsCompound() noexcept final { return this; }

  PrepareCollector* Child(size_t i) const noexcept {
    return _children[i].get();
  }

  auto Size() const noexcept { return _children.size(); }

  void Finish(StatsArena& stats) final;

 private:
  ArenaVector<PrepareCollector::ptr> _children;
};

}  // namespace irs
