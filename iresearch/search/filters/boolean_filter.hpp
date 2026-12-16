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
#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <iresearch/common/types/string_type.hpp>
#include <span>
#include <tuple>
#include <utility>

#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/system_compiler.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

enum class Occur : uint8_t {
  Must,
  Should,
  MustNot,
};

inline constexpr size_t kNumOccur = 3;

inline constexpr size_t OccurIndex(Occur occur) noexcept {
  return static_cast<size_t>(occur);
}

inline constexpr std::array kAllOccur{Occur::Must, Occur::Should,
                                      Occur::MustNot};

inline void MergeBoost(score_t& boost, score_t other,
                       ScoreMergeType type) noexcept {
  switch (type) {
    case ScoreMergeType::Sum:
      boost += other;
      break;
    case ScoreMergeType::Max:
      boost = std::max(boost, other);
      break;
    case ScoreMergeType::Noop:
      break;
  }
}

struct TermClause {
  field_id field = field_limits::invalid();
  DictRef dict;
  const Scorer* scorer = nullptr;
  duckdb::string_t term{uint32_t{0}};
  score_t boost = kNoBoost;

  bool operator==(const TermClause& rhs) const noexcept = default;
};

inline bool SameField(const TermClause& lhs, const TermClause& rhs) noexcept {
  return lhs.field == rhs.field && lhs.dict == rhs.dict;
}

struct TermPostingLess {
  bool operator()(const TermClause& lhs, const TermClause& rhs) const noexcept {
    return std::tie(lhs.field, lhs.dict, lhs.term) <
           std::tie(rhs.field, rhs.dict, rhs.term);
  }
};

struct TermClauseLess {
  bool operator()(const TermClause& lhs, const TermClause& rhs) const noexcept {
    return std::tie(lhs.field, lhs.dict, lhs.term, lhs.scorer) <
           std::tie(rhs.field, rhs.dict, rhs.term, rhs.scorer);
  }
};

class TermClauses {
 public:
  explicit TermClauses(TrackedAllocator<> alloc) noexcept
    : _items{TrackedAllocator<TermClause>{alloc}} {}

  TermClauses(TermClauses&& other) noexcept : _items{std::move(other._items)} {}

  TermClauses& operator=(TermClauses&& other) noexcept {
    _items.swap(other._items);
    return *this;
  }

  ~TermClauses() { clear(); }

  TrackedAllocator<> get_allocator() const noexcept {
    return _items.get_allocator();
  }

  size_t size() const noexcept { return _items.size(); }
  bool empty() const noexcept { return _items.empty(); }

  template<typename Self>
  auto* data(this Self& self) noexcept {
    return self._items.data();
  }

  template<typename Self>
  auto* begin(this Self& self) noexcept {
    return self._items.data();
  }

  template<typename Self>
  auto* end(this Self& self) noexcept {
    return self._items.data() + self._items.size();
  }

  template<typename Self>
  auto& operator[](this Self& self, size_t i) noexcept {
    return self._items[i];
  }

  template<typename Self>
  auto& front(this Self& self) noexcept {
    return self._items.front();
  }

  void Insert(size_t at, TermClause clause) {
    clause.term = containers::CopyString(get_allocator(), clause.term.AsView());
    Place(at, clause);
  }

  void Insert(size_t at, TermClause clause, containers::OwnedString term) {
    SDB_ASSERT(term.get_allocator() == get_allocator());
    clause.term = std::move(term).Release();
    Place(at, clause);
  }

  containers::OwnedString Take(size_t i) noexcept {
    return containers::OwnedString::Adopt(
      get_allocator(),
      std::exchange(_items[i].term, duckdb::string_t{uint32_t{0}}));
  }

  template<typename Erase>
  size_t EraseIf(Erase&& erase) {
    size_t kept = 0;
    for (auto& clause : _items) {
      if (erase(clause)) {
        containers::FreeString(get_allocator(), clause.term);
      } else {
        _items[kept++] = clause;
      }
    }
    const auto dropped = _items.size() - kept;
    _items.resize(kept);
    return dropped;
  }

  size_t Dedup(ScoreMergeType merge, bool scored) noexcept {
    if (_items.size() < 2) {
      return 0;
    }
    size_t kept = 0;
    for (size_t i = 1; i != _items.size(); ++i) {
      const bool same = scored ? !TermClauseLess{}(_items[kept], _items[i])
                               : !TermPostingLess{}(_items[kept], _items[i]);
      if (same) {
        if (scored) {
          MergeBoost(_items[kept].boost, _items[i].boost, merge);
        }
        containers::FreeString(get_allocator(), _items[i].term);
        continue;
      }
      _items[++kept] = _items[i];
    }
    const auto dropped = _items.size() - (kept + 1);
    _items.resize(kept + 1);
    return dropped;
  }

  void clear() noexcept {
    for (const auto& clause : _items) {
      containers::FreeString(get_allocator(), clause.term);
    }
    _items.clear();
  }

  friend bool operator==(const TermClauses& lhs,
                         const TermClauses& rhs) noexcept {
    return absl::c_equal(lhs._items, rhs._items);
  }

 private:
  void Place(size_t at, const TermClause& clause) {
    absl::Cleanup free = [&] noexcept {
      containers::FreeString(get_allocator(), clause.term);
    };
    _items.insert(_items.begin() + static_cast<ptrdiff_t>(at), clause);
    std::move(free).Cancel();
  }

  TrackedVector<TermClause> _items;
};

struct FilterClause {
  Filter::ptr filter;
  Occur occur = Occur::Must;
};

struct Clauses {
  explicit Clauses(TrackedAllocator<> alloc)
    : terms{alloc}, filters{TrackedAllocator<Filter::ptr>{alloc}} {}

  TermClauses terms;
  TrackedVector<Filter::ptr> filters;

  size_t size() const noexcept { return terms.size() + filters.size(); }
  bool empty() const noexcept { return terms.empty() && filters.empty(); }
};

class BooleanFilter final : public FilterWithType<BooleanFilter> {
 public:
  explicit BooleanFilter(TrackedAllocator<> alloc)
    : FilterWithType{alloc}, _must{alloc}, _should{alloc}, _must_not{alloc} {}

  auto& Bucket(this auto& self, Occur occur) noexcept {
    switch (occur) {
      case Occur::Must:
        return self._must;
      case Occur::Should:
        return self._should;
      case Occur::MustNot:
        return self._must_not;
    }
    SDB_UNREACHABLE();
  }

  std::span<const TermClause> Terms(Occur occur) const noexcept {
    const auto& terms = Bucket(occur).terms;
    return {terms.data(), terms.size()};
  }

  std::span<const Filter::ptr> Filters(Occur occur) const noexcept {
    return Bucket(occur).filters;
  }

  size_t Size(Occur occur) const noexcept { return Bucket(occur).size(); }

  bool Empty() const noexcept {
    return _must.empty() && _should.empty() && _must_not.empty();
  }

  uint32_t MinShouldMatch() const noexcept { return _min_should_match; }

  ScoreMergeType MergeType() const noexcept { return _merge_type; }

  void Add(TermClause clause, Occur occur);

  void Add(TermClause clause, containers::OwnedString term, Occur occur);

  void Add(Filter::ptr filter, Occur occur);

  void Add(FilterClause clause) { Add(std::move(clause.filter), clause.occur); }

  void MoveTerms(TermClauses& from, Occur occur);

  bool Transparent() const noexcept {
    return Size(Occur::Should) == 0 && GetScorer() == nullptr &&
           GetBoost() == kNoBoost;
  }

  void SpliceInto(BooleanFilter& to) {
    SDB_ASSERT(Transparent());
    for (const auto occur : kAllOccur) {
      auto& bucket = Bucket(occur);
      to.MoveTerms(bucket.terms, occur);
      for (auto& child : bucket.filters) {
        to.Add(std::move(child), occur);
      }
      bucket.filters.clear();
    }
  }

  void SetMinShouldMatch(uint32_t value) noexcept;

  void SetMergeType(ScoreMergeType value) noexcept { _merge_type = value; }

  bool Valid() const noexcept;

  void VisitChildren(ChildVisitor visit) final {
    for (const auto occur : kAllOccur) {
      const bool negated = occur == Occur::MustNot;
      for (auto& child : Bucket(occur).filters) {
        visit(child, negated);
      }
    }
  }

  TermPredicate::ptr CompileTermPredicate() const final;

  TermIterator::ptr CompileTermIterator(const TermReader& reader,
                                        ArenaAllocator& arena) const final;

  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  void ExplainStats(const PrepareCollector* collector,
                    explain::StatsIndex& out) const final;

  void ExplainTerms(const SegmentView& segment,
                    explain::TermNames& out) const final;

  bool Prefetch(const SegmentView& segment) const final;

 protected:
  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t threads) const final;

  bool equals(const Filter& rhs) const noexcept final;

 private:
  Clauses _must;
  Clauses _should;
  Clauses _must_not;
  uint32_t _min_should_match = 0;
  ScoreMergeType _merge_type = ScoreMergeType::Sum;
};

bool ContainsNegation(Filter& filter);

void PreparePositiveLeaves(const Filter& filter, const SegmentView& segment,
                           const PrepareContext& ctx,
                           absl::FunctionRef<void(QueryBuilder::ptr)> sink);

}  // namespace irs
