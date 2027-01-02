////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>

#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/search/ann/root.hpp"
#include "iresearch/search/count/root.hpp"
#include "iresearch/search/docs/root.hpp"
#include "iresearch/search/explain/names.hpp"
#include "iresearch/search/explain/stats.hpp"
#include "iresearch/search/fill/node.hpp"
#include "iresearch/search/hits/root.hpp"
#include "iresearch/search/lead/node.hpp"
#include "iresearch/search/plan/scored_context.hpp"
#include "iresearch/search/probe/node.hpp"
#include "iresearch/search/scorers/collectors.hpp"
#include "iresearch/search/scorers/column_collector.hpp"
#include "iresearch/search/scorers/constant_score.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/search/scorers/unscored.hpp"
#include "iresearch/search/terms/iterator.hpp"
#include "iresearch/search/terms/predicate.hpp"
#include "iresearch/search/top/root.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/string.hpp"

namespace duckdb {

class ClientContext;

}  // namespace duckdb
namespace irs {

struct PreparedStateVisitor;
class QueryProfile;

struct DoubtfulDocs;

struct PrepareContext {
  PrepareCollector* collector = nullptr;
  const AttributeProvider* ctx = nullptr;
  score_t boost = kNoBoost;
  uint32_t thread = 0;
  uint32_t workers = 1;
  uint32_t most_docs = std::numeric_limits<uint32_t>::max();
  double passing_share = 1.0;
  bool needs_terms = false;
  bool counts_only = false;
  bool roughly = false;
  QueryProfile* profile = nullptr;
  duckdb::ClientContext* client = nullptr;
  std::vector<DoubtfulDocs>* doubtful = nullptr;

  void Boost(score_t b) noexcept { boost *= b; }

  bool KeepsTerms() const noexcept { return collector || needs_terms; }

  detail::StatsRecord Record() const noexcept {
    return collector ? collector->Record() : detail::StatsRecord{};
  }
};

enum class QueryKind : uint32_t {
  Other,
  Empty,
  All,
  Term,
  Terms,
  Boolean,
  Phrase,
  NGram,
  DocsMask,
  Ann,
};

class QueryBuilder {
 public:
  // TODO(codeworse) Allocate queries, the empty one included, in the arena of
  // the query: then no pointer refers to a shared object, and this goes away.
  struct Deleter {
    Deleter() = default;
    template<typename T>
    explicit(false) Deleter(std::default_delete<T>) noexcept {}

    void operator()(const QueryBuilder* query) const noexcept {
      if (query->Kind() != QueryKind::Empty) {
        delete query;
      }
    }
  };

  using ptr = std::unique_ptr<const QueryBuilder, Deleter>;

  virtual ~QueryBuilder() = default;

  QueryBuilder(const SegmentView& segment) noexcept
    : _segment{segment},
      _estimate_max{static_cast<uint32_t>(segment.Docs())},
      _estimate_matches{_estimate_max},
      _postings{_estimate_max} {}

  QueryBuilder(const SegmentView& segment, uint32_t estimate,
               QueryKind kind) noexcept
    : _segment{segment},
      _estimate_max{estimate},
      _estimate_matches{estimate},
      _postings{estimate},
      _kind{kind} {
    SDB_ASSERT(estimate <= segment.Docs());
  }

  const SegmentView& Segment() const noexcept { return _segment; }
  QueryKind Kind() const noexcept { return _kind; }
  uint32_t EstimateMin() const noexcept { return _estimate_min; }
  uint32_t EstimateMax() const noexcept { return _estimate_max; }
  uint32_t EstimateMatches() const noexcept { return _estimate_matches; }
  uint64_t Postings() const noexcept { return _postings; }
  uint32_t Leaves() const noexcept { return _leaves; }

  void SetStats(detail::StatsRecord stats) noexcept { _stats = stats; }

  detail::StatsRecord Stats() const noexcept { return _stats; }

  detail::StatsRecord Stats(const detail::ScoredCtx& ctx) const noexcept {
    return {
      _stats.stats,
      _stats.scorer ? _stats.scorer : ctx.scorer,
    };
  }

  bool Scores() const noexcept {
    return _stats.scorer && !IsUnscored(*_stats.scorer);
  }

  void SetProfile(QueryProfile& profile, uint32_t node) const noexcept {
    _profile = &profile;
    _profile_node = node;
  }

  QueryProfile* Profile() const noexcept { return _profile; }

  uint32_t ProfileNode() const noexcept { return _profile_node; }

  static QueryBuilder::ptr Empty();

  static bool IsEmpty(const QueryBuilder& query) noexcept {
    return query.Kind() == QueryKind::Empty;
  }

  virtual void Visit(PreparedStateVisitor&, score_t boost) const = 0;

  virtual score_t Boost() const noexcept = 0;

  virtual count::Root::ptr PlanCount(const count::Context& ctx) const = 0;

  virtual docs::Root::ptr PlanDocs(const docs::Context& ctx) const = 0;

  virtual hits::Root::ptr PlanScored(const hits::Context& ctx) const = 0;

  virtual top::Root::ptr PlanTop(const top::Context& ctx) const = 0;

  virtual ann::Root::ptr PlanAnn(const ann::Context& /*ctx*/) const {
    return {};
  }

  virtual lead::Node::ptr PlanLead(const detail::ScoredCtx& ctx) const = 0;

  virtual probe::Node::ptr PlanProbe(const detail::ScoredCtx& ctx,
                                     uint64_t interrogations) const = 0;

  virtual fill::Node::ptr PlanFill(const detail::ScoredCtx& ctx,
                                   ScoreMergeType merge) const = 0;

 protected:
  const SegmentView& _segment;
  uint32_t _estimate_min = 0;
  uint32_t _estimate_max = 0;
  uint32_t _estimate_matches = 0;
  uint32_t _leaves = 1;
  uint64_t _postings = 0;
  QueryKind _kind = QueryKind::Other;

 private:
  mutable uint32_t _profile_node = 0;
  detail::StatsRecord _stats;
  mutable QueryProfile* _profile = nullptr;
};

class Filter;

struct DoubtfulDocs {
  const Filter* filter;
  const QueryBuilder* found;
  QueryBuilder::ptr docs;
  std::optional<uint64_t> certain;
  const QueryBuilder* marked_in;
  double cost_to_open;
  double cost_of_fetch;
  double cost_of_check;
};

class Filter {
 public:
  using ptr = std::unique_ptr<Filter>;

  virtual ~Filter() = default;

  bool operator==(const Filter& rhs) const noexcept {
    return _boost == rhs._boost && _scorer == rhs._scorer && equals(rhs);
  }

  bool SameClause(const Filter& rhs) const noexcept { return equals(rhs); }

  virtual QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                           const PrepareContext& ctx) const = 0;

  virtual bool Prefetch(const SegmentView& segment) const { return false; }

  const Scorer* GetScorer() const noexcept { return _scorer; }

  void SetScorer(const Scorer* scorer) noexcept { _scorer = scorer; }

  score_t GetBoost() const noexcept { return _boost; }

  void SetBoost(score_t boost) noexcept { _boost = boost; }

  PrepareCollector::ptr MakeCollector(const Scorer& scorer, StatsArena& stats,
                                      uint32_t threads) const {
    SDB_ASSERT(!IsUnscored(scorer));
    const auto* const own = ResolveScorer(_scorer, &scorer);
    if (IsUnscored(*own)) {
      return nullptr;
    }
    return MakeCollectorImpl(own, stats, threads);
  }

  virtual void ExplainStats(const PrepareCollector*,
                            explain::StatsIndex&) const {}

  virtual void ExplainTerms(const SegmentView&, explain::TermNames&) const {}

  virtual TypeInfo::type_id type() const noexcept = 0;

  using ChildVisitor = absl::FunctionRef<void(Filter::ptr&, bool negated)>;

  virtual void VisitChildren(ChildVisitor) {}

  virtual TermPredicate::ptr CompileTermPredicate() const { return nullptr; }

  virtual TermPredicate::ptr CompileTermPredicateOver(const TermReader&) const {
    return CompileTermPredicate();
  }

  virtual TermIterator::ptr CompileTermIterator(const TermReader& reader) const;

  static Filter::ptr empty();

 protected:
  virtual PrepareCollector::ptr MakeCollectorImpl(const Scorer*, StatsArena&,
                                                  uint32_t) const {
    return nullptr;
  }

  virtual bool equals(const Filter& rhs) const noexcept {
    return type() == rhs.type();
  }

 private:
  const Scorer* _scorer = nullptr;
  score_t _boost = kNoBoost;
};

class PreparedCollector {
 public:
  PreparedCollector(const Filter& filter, const Scorer& scorer,
                    StatsArena& stats, uint32_t threads)
    : _stats{stats}, _root{filter.MakeCollector(scorer, stats, threads)} {}

  PrepareCollector* Get() const noexcept { return _root.get(); }

  const Scorer* GetScorer() const noexcept {
    return _root ? _root->GetScorer() : nullptr;
  }

  void Finish() {
    if (_root) {
      _root->Finish(_stats);
    }
  }

 private:
  StatsArena& _stats;
  PrepareCollector::ptr _root;
};

template<typename Type>
class FilterWithType : public Filter {
 public:
  using FilterType = Type;

  TypeInfo::type_id type() const noexcept final {
    return irs::Type<Type>::id();
  }
};

template<typename Options>
class FilterWithOptions : public FilterWithType<typename Options::FilterType> {
 public:
  using options_type = Options;
  using FilterType = options_type::FilterType;

  const options_type& options() const noexcept { return _options; }
  options_type* mutable_options() noexcept { return &_options; }

 protected:
  bool equals(const Filter& rhs) const noexcept override {
    return Filter::equals(rhs) &&
           _options == irs::utils::downCast<FilterType>(rhs)._options;
  }

 private:
  [[no_unique_address]] options_type _options;
};

template<typename Options>
class FilterWithField : public FilterWithOptions<Options> {
 public:
  using options_type = FilterWithOptions<Options>::options_type;
  using FilterType = options_type::FilterType;

  irs::field_id field_id() const noexcept { return _field_id; }
  irs::field_id* mutable_field_id() noexcept { return &_field_id; }
  DictRef dict() const noexcept { return _dict; }
  DictRef* mutable_dict() noexcept { return &_dict; }

  void ExplainStats(const PrepareCollector* collector,
                    explain::StatsIndex& out) const override {
    if (collector) {
      collector->Describe(_field_id, [](size_t) { return bytes_view{}; }, out);
    }
  }

  void ExplainTerms(const SegmentView& segment,
                    explain::TermNames& out) const override {
    const auto* reader = segment.Field(_field_id, _dict);
    if (!reader) {
      return;
    }
    if (auto terms = this->CompileTermIterator(*reader)) {
      out.AddAll(*reader, *terms);
    }
  }

 protected:
  bool equals(const Filter& rhs) const noexcept final {
    if (!FilterWithOptions<options_type>::equals(rhs)) {
      return false;
    }
    const auto& r = irs::utils::downCast<FilterType>(rhs);
    return _field_id == r._field_id && _dict == r._dict;
  }

 private:
  irs::field_id _field_id{irs::field_limits::invalid()};
  DictRef _dict;
};

class Empty final : public FilterWithType<Empty> {
 public:
  TermPredicate::ptr CompileTermPredicate() const final {
    return MakeTermPredicate(AcceptNoTerms{});
  }

 public:
  QueryBuilder::ptr PrepareSegment(const SegmentView&,
                                   const PrepareContext&) const final {
    return QueryBuilder::Empty();
  }
};

struct FilterVisitor;
using field_visitor = absl::AnyInvocable<void(
  const SegmentView&, const TermReader&, FilterVisitor&)>;

}  // namespace irs
