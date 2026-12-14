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

#include "iresearch/search/explain/plan.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/any_invocable.h>
#include <absl/functional/function_ref.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <iresearch/common/types/string_type.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/detail/column_collector.hpp"
#include "iresearch/search/detail/plan.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/explain/names.hpp"
#include "iresearch/search/probe/family.hpp"
#include "iresearch/search/queries/boolean_query.hpp"
#include "iresearch/search/queries/multiterm_query.hpp"
#include "iresearch/search/queries/ngram_similarity_query.hpp"
#include "iresearch/search/queries/phrase_query.hpp"
#include "iresearch/search/queries/phrase_state.hpp"
#include "iresearch/search/queries/term_query.hpp"
#include "iresearch/search/scorers/all_docs_score.hpp"
#include "iresearch/search/scorers/score_provider.hpp"
#include "iresearch/utils/containers/fixed.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/query_memory.hpp"
#include "iresearch/utils/tracked.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs::explain {
namespace {

enum class Outcome : uint8_t {
  None,
  Matched,
  Scored,
};

SubjectView SubjectOf(ArenaAllocator& arena, const SlotStats* stats,
                      const TermReader* field) {
  const auto dict = field ? field->meta().dict : DictRef{};
  SubjectView subject{
    .field = field ? field->meta().id : field_limits::invalid(),
    .dict = dict,
  };
  if (stats) {
    subject.field = stats->field;
    ArenaAppender<duckdb::string_t> terms{arena};
    for (const auto& term : stats->terms) {
      if (!term.term.Empty()) {
        terms.push_back(term.term);
      }
    }
    subject.terms = terms.Finish();
  }
  return subject;
}

std::span<const PhrasePosition> WordsOf(ArenaAllocator& arena,
                                        const PhraseQuery& query,
                                        const TermNames& names) {
  const auto& state = query.state;
  SDB_ASSERT(state.reader);
  const std::span<PhrasePosition> words =
    arena.Span<PhrasePosition>(state.Slots());
  for (size_t i = 0; i != words.size(); ++i) {
    const auto first = state.offsets[i];
    const size_t count = state.offsets[i + 1] - first;
    const std::span<duckdb::string_t> terms =
      arena.Span<duckdb::string_t>(count);
    for (size_t j = 0; j != count; ++j) {
      const auto* name = names.Find(*state.reader, state.metas[first + j]);
      if (!name) {
        return {};
      }
      std::construct_at(&terms[j], *name);
    }
    auto& position = *std::construct_at(&words[i], PhrasePosition{
                                                     .terms = terms,
                                                   });
    if (i != 0) {
      const auto& gap = query.positions[i];
      position.gap_min = int64_t{gap.offs_min} - 1;
      position.gap_max = int64_t{gap.offs_max} - 1;
      if (pos_limits::IsOpenGap(gap.offs_max)) {
        position.gap_max.reset();
      }
    }
  }
  return words;
}

struct Constant {
  const TermReader* field = nullptr;
  uint32_t freq = 0;
  score_t scale = 1;
  std::optional<score_t> score;
};

uint32_t ConstantFreq(const SegmentView& segment, const TermReader& field,
                      const detail::ScoreArgs& args) {
  if (args.scorer->Constant({
        .memory = *args.memory,
        .segment = segment,
        .field = field.meta(),
        .doc_attrs = detail::NoAttributes(),
        .fetcher = *args.fetcher,
        .stats = args.stats,
        .boost = args.boost,
      })) {
    return 0;
  }
  return 1;
}

Constant ConstantOf(const detail::PostingClause& clause,
                    const SegmentView& segment, const detail::ScoreArgs& args) {
  const auto& meta = clause.state.cookie;
  const auto& field = *clause.state.reader;
  if (meta.docs_count == 1) {
    return {.field = &field, .freq = detail::FreqOf(field) ? meta.freq : 1};
  }
  return {.field = &field, .freq = ConstantFreq(segment, field, args)};
}

using Planner = absl::AnyInvocable<probe::Node::ptr()>;

template<typename Fn>
Planner PlannerOn(ArenaAllocator& arena, Fn fn) {
  static_assert(std::is_trivially_destructible_v<Fn>);
  auto* plan = std::construct_at(arena.Allocate<Fn>(1), std::move(fn));
  return [plan] { return (*plan)(); };
}

struct Cursor {
  bool EnsurePlanned() {
    if (node) {
      return false;
    }
    node = plan();
    SDB_ASSERT(node);
    return true;
  }

  bool Matches(doc_id_t doc) { return node->Probe(doc) == doc; }

  Planner plan;
  probe::Node::ptr node = nullptr;
};

class LeafPart {
 public:
  LeafPart(ArenaAllocator& arena, Planner plan, const SegmentView& segment,
           const detail::ScoreArgs& args, const SlotStats* stats,
           SubjectView subject, Constant constant)
    : _cursor{.plan = std::move(plan)},
      _segment{segment},
      _args{args},
      _stats{stats},
      _subject{subject},
      _constant{constant} {
    if (Scored()) {
      _scorer = ArenaString(arena, _args.scorer->ToString());
    }
  }

  Outcome Explain(doc_id_t doc, Node& out) {
    if (_cursor.EnsurePlanned() && Scored()) {
      _score = _cursor.node->PrepareScore();
    }
    if (!_cursor.Matches(doc)) {
      return Outcome::None;
    }
    out.subject = _subject;
    if (!Scored()) {
      out.role = Role::Match;
      return Outcome::Matched;
    }
    _cursor.node->FetchScoreArgs(0);
    _args.fetcher->Fetch(doc);
    out.role = Role::Weight;
    out.value = _score.Score();
    out.scorer = _scorer.AsView();
    if (const auto* inputs = _cursor.node->Inputs()) {
      const auto& recipe = inputs->recipe;
      SDB_ASSERT(recipe.args.stats == _args.stats);
      Describe(
        {
          .memory = *recipe.args.memory,
          .segment = *recipe.segment,
          .field = recipe.field->meta(),
          .doc_attrs = *inputs,
          .fetcher = *recipe.args.fetcher,
          .stats = recipe.args.stats,
          .boost = recipe.args.boost,
        },
        out);
    } else {
      DescribeConstant(out);
    }
    return Outcome::Scored;
  }

  void Unplan() noexcept { _cursor.node = nullptr; }

 private:
  bool Scored() const noexcept { return _args.stats != nullptr; }

  void Describe(const ScoreContext& ctx, Node& out) const {
    _args.scorer->Explain(ctx, _stats, out);
  }

  void DescribeConstant(Node& out) const {
    uint32_t freq = _constant.freq;
    detail::LeafProvider provider;
    provider.freq.value = &freq;
    const AttributeProvider& attrs =
      freq != 0 ? provider : detail::NoAttributes();
    const ScoreContext ctx{
      .memory = *_args.memory,
      .segment = _segment,
      .field = _constant.field ? _constant.field->meta() : detail::NoField(),
      .doc_attrs = attrs,
      .fetcher = *_args.fetcher,
      .stats = _args.stats,
      .boost = _args.boost,
    };
    if (_constant.scale == 1) {
      Describe(ctx, out);
      return;
    }
    SDB_ASSERT(_constant.field && _constant.score);
    out.expression = "scale * score";
    AddDetail(out, "scale", _constant.scale);
    Describe(ctx, AddDetail(out, "score", *_constant.score));
  }

  Cursor _cursor;
  const SegmentView& _segment;
  detail::ScoreArgs _args;
  const SlotStats* _stats;
  SubjectView _subject;
  Constant _constant;
  duckdb::string_t _scorer{std::string_view{}};
  ScoreFunction _score;
};

class GroupPart;

using Part = std::variant<LeafPart, GroupPart>;

class GroupPart {
 public:
  GroupPart(ArenaAllocator& arena, Planner plan, bool max,
            std::optional<score_t> absorbed, size_t count,
            absl::FunctionRef<Part(size_t)> make);

  Outcome Explain(doc_id_t doc, Node& out);

  void Unplan();

 private:
  Cursor _cursor;
  containers::Fixed<Part> _parts;
  bool _max;
  std::optional<score_t> _absorbed;
};

GroupPart::GroupPart(ArenaAllocator& arena, Planner plan, bool max,
                     std::optional<score_t> absorbed, size_t count,
                     absl::FunctionRef<Part(size_t)> make)
  : _cursor{.plan = std::move(plan)},
    _parts{arena, count, std::piecewise_construct,
           [&](size_t i) { return std::tuple<Part>{make(i)}; }},
    _max{max},
    _absorbed{absorbed} {}

Outcome ExplainPart(Part& part, doc_id_t doc, Node& out) {
  return std::visit(
    [&](auto& alternative) { return alternative.Explain(doc, out); }, part);
}

void UnplanPart(Part& part) {
  std::visit([](auto& alternative) { alternative.Unplan(); }, part);
}

void GroupPart::Unplan() {
  _cursor.node = nullptr;
  for (auto& part : _parts) {
    UnplanPart(part);
  }
}

Outcome GroupPart::Explain(doc_id_t doc, Node& out) {
  if (_cursor.plan) {
    _cursor.EnsurePlanned();
    if (!_cursor.Matches(doc)) {
      return Outcome::None;
    }
  }
  out.role = _max ? Role::Max : Role::Sum;
  out.expression = _max ? "max" : "sum";
  bool scored = false;
  score_t total = 0;
  const auto add = [&](const Node& child, Outcome outcome) {
    if (outcome == Outcome::Scored) {
      const auto value = std::get<score_t>(child.value);
      total = _max ? std::max(total, value) : total + value;
      scored = true;
    }
    AddChild(out, child);
  };
  for (auto& part : _parts) {
    Node child{.arena = out.arena};
    if (const auto outcome = ExplainPart(part, doc, child);
        outcome != Outcome::None) {
      add(child, outcome);
    }
  }
  if (!_cursor.plan && out.details.empty()) {
    return Outcome::None;
  }
  if (_absorbed) {
    add({.key = "constant", .value = *_absorbed}, Outcome::Scored);
  }
  out.value = total;
  return scored ? Outcome::Scored : Outcome::Matched;
}

class Builder {
 public:
  Builder(PlanMemory& memory, PlanMemory& probes, const Scorer& scorer,
          const StatsIndex& stats, const Filter& filter,
          const SegmentView& segment, ColumnArgsFetcher& fetcher) noexcept
    : _memory{memory},
      _probes{probes},
      _scorer{scorer},
      _stats{stats},
      _filter{filter},
      _segment{segment},
      _fetcher{fetcher} {}

  Part Make(const QueryBuilder& query) {
    SDB_ASSERT(!QueryBuilder::IsEmpty(query));
    SDB_ASSERT(&query.Segment() == &_segment);
    switch (query.Kind()) {
      case QueryKind::Boolean:
        return MakeBoolean(utils::downCast<BooleanQuery>(query));
      case QueryKind::Terms:
        return MakeTerms(utils::downCast<MultiTermQuery>(query));
      case QueryKind::Term: {
        const auto& term = utils::downCast<TermQuery>(query);
        return MakeClause({.state = term.State(),
                           .boost = term.Boost(),
                           .stats = term.Stats(Scoring())});
      }
      default:
        return MakeLeaf(query);
    }
  }

 private:
  detail::ScoredCtx Scoring() const noexcept {
    return {.memory = _probes, .scorer = &_scorer, .fetcher = &_fetcher};
  }

  const TermNames& Names() {
    if (!_names) {
      _names.emplace(_memory);
      _filter.ExplainTerms(_segment, *_names);
    }
    return *_names;
  }

  LeafPart MakeClause(const detail::PostingClause& clause) {
    SDB_ASSERT(clause.state.reader);
    const auto& field = *clause.state.reader;
    const auto args = clause.Args(_probes, &_fetcher);
    const bool scored = args.stats != nullptr;
    const auto* stats = _stats.Find(args.stats);
    auto subject = SubjectOf(_memory, stats, &field);
    if (subject.terms.empty()) {
      if (const auto* name = Names().Find(field, clause.state.cookie)) {
        subject.terms = {ArenaNew<duckdb::string_t>(_memory, *name), 1};
      }
    }
    return LeafPart{
      _memory,
      PlannerOn(_memory,
                [clause, segment = &_segment, scoring = Scoring(),
                 scored]() -> probe::Node::ptr {
                  if (scored) {
                    return probe::Family::MakePosting(
                      clause, *segment,
                      probe::Family::ScoredContext{.scored = scoring,
                                                   .interrogations = 1},
                      ScoreMergeType::Noop);
                  }
                  return probe::Family::MakePosting(
                    clause, *segment,
                    probe::Family::DocsContext{.memory = scoring.memory,
                                               .interrogations = 1},
                    ScoreMergeType::Noop);
                }),
      _segment,
      args,
      stats,
      subject,
      scored ? ConstantOf(clause, _segment, args) : Constant{}};
  }

  LeafPart MakeLeaf(const QueryBuilder& query) {
    const auto record = query.Stats(Scoring());
    const detail::ScoreArgs args{
      .memory = &_probes,
      .scorer = record.scorer,
      .stats = record.stats,
      .fetcher = &_fetcher,
      .boost = query.Boost(),
    };
    const auto* stats = _stats.Find(record.stats);
    const bool scored = record.stats != nullptr;
    const TermReader* reader = nullptr;
    score_t scale = 1;
    auto& arena = _memory;
    SubjectView subject;
    switch (query.Kind()) {
      case QueryKind::Phrase: {
        const auto& phrase = utils::downCast<PhraseQuery>(query);
        reader = phrase.state.reader;
        if (const auto words = WordsOf(arena, phrase, Names());
            !words.empty()) {
          subject = {
            .field = reader->meta().id,
            .dict = reader->meta().dict,
            .phrase = words,
            .slop = phrase.slop,
          };
        } else {
          subject = SubjectOf(arena, stats, reader);
        }
      } break;
      case QueryKind::NGram: {
        const auto& ngram = utils::downCast<NGramSimilarityQuery>(query);
        reader = ngram.State().reader;
        subject = SubjectOf(arena, stats, reader);
        if (ngram.Every()) {
          scale = static_cast<score_t>(ngram.Present()) /
                  static_cast<score_t>(ngram.TotalTerms());
        }
      } break;
      default:
        subject = SubjectOf(arena, stats, nullptr);
        break;
    }
    Constant constant;
    if (scored && reader) {
      constant = {.field = reader,
                  .freq = ConstantFreq(_segment, *reader, args),
                  .scale = scale};
      if (scale != 1) {
        constant.score = detail::ConstantOf(_segment, *reader, args);
      }
    }
    return LeafPart{
      _memory,
      PlannerOn(
        _memory,
        [&query, scoring = Scoring(), scored] {
          return query.PlanProbe(
            scored ? scoring : detail::ScoredCtx{.memory = scoring.memory}, 1);
        }),
      _segment,
      args,
      stats,
      subject,
      constant};
  }

  GroupPart MakeTerms(const MultiTermQuery& query) {
    const auto& state = query.State();
    const auto* const scorer = query.Stats(Scoring()).scorer;
    const auto terms = state.Terms();
    return GroupPart{_memory,
                     Planner{},
                     query.MergeType() == ScoreMergeType::Max,
                     std::nullopt,
                     terms.size(),
                     [&](size_t i) -> Part {
                       return MakeClause(detail::ClauseOf(
                         terms[i], state.Reader(), scorer, query.Boost()));
                     }};
  }

  GroupPart MakeBoolean(const BooleanQuery& query) {
    const auto scores_all = [](const BooleanQuery::PreparedBucket& bucket) {
      return absl::c_any_of(bucket.all_docs, [](const auto& clause) {
        return clause.stats.stats != nullptr;
      });
    };
    std::optional<score_t> absorbed;
    if (scores_all(query.Bucket(Occur::Must)) ||
        scores_all(query.Bucket(Occur::Should))) {
      absorbed = query.Absorbed(_probes, _fetcher);
    }
    constexpr std::array kScoredOccurs{Occur::Must, Occur::Should};
    size_t count = 0;
    for (const auto occur : kScoredOccurs) {
      const auto& bucket = query.Bucket(occur);
      count += bucket.postings.size() + bucket.filters.size();
    }
    return GroupPart{_memory,
                     [&query, &memory = _probes] {
                       return query.PlanProbe(
                         detail::ScoredCtx{.memory = memory}, 1);
                     },
                     query.MergeType() == ScoreMergeType::Max,
                     absorbed,
                     count,
                     [&](size_t i) -> Part {
                       for (const auto occur : kScoredOccurs) {
                         const auto& bucket = query.Bucket(occur);
                         if (i < bucket.postings.size()) {
                           return MakeClause(bucket.postings[i]);
                         }
                         i -= bucket.postings.size();
                         if (i < bucket.filters.size()) {
                           return Make(*bucket.filters[i]);
                         }
                         i -= bucket.filters.size();
                       }
                       SDB_UNREACHABLE();
                     }};
  }

  PlanMemory& _memory;
  PlanMemory& _probes;
  const Scorer& _scorer;
  const StatsIndex& _stats;
  const Filter& _filter;
  const SegmentView& _segment;
  ColumnArgsFetcher& _fetcher;
  std::optional<TermNames> _names;
};

class Plan final : public Explainer {
 public:
  explicit Plan(TrackedAllocator<> account, const QueryBuilder& query,
                const Scorer& scorer, const StatsIndex& stats,
                const Filter& filter)
    : _memory{account.Budget()}, _probes{account.Budget()} {
    if (!QueryBuilder::IsEmpty(query)) {
      _root.emplace(Builder{_memory, _probes, scorer, stats, filter,
                            query.Segment(), _fetcher}
                      .Make(query));
    }
  }

  Plan(const Plan&) = delete;
  Plan& operator=(const Plan&) = delete;

  Node Explain(ArenaAllocator& arena, doc_id_t doc,
               std::optional<score_t> executed) final {
    SDB_ASSERT(_root);
    if (doc < _last) {
      UnplanPart(*_root);
      _fetcher.Clear();
      _probes.Rewind();
    }
    _last = doc;
    Node root{.arena = &arena};
    [[maybe_unused]] const auto outcome = ExplainPart(*_root, doc, root);
    SDB_ASSERT(outcome != Outcome::None);
    if (executed) {
      root.value = *executed;
    }
    return root;
  }

 private:
  PlanMemory _memory;
  PlanMemory _probes;
  ColumnArgsFetcher _fetcher{_memory.Account()};
  std::optional<Part> _root;
  doc_id_t _last = doc_limits::invalid();
};

}  // namespace

TrackedUniquePtr<Explainer> MakePlan(TrackedAllocator<> account,
                                     const QueryBuilder& query,
                                     const Scorer& scorer,
                                     const StatsIndex& stats,
                                     const Filter& filter) {
  return MakeTrackedUnique<Plan>(account, account, query, scorer, stats,
                                 filter);
}

}  // namespace irs::explain
