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

#include <iresearch/analysis/token_batch.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/index/path_fields.hpp>
#include <iresearch/index/path_tree.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/search/explain/explanation.hpp>
#include <iresearch/search/explain/plan.hpp>
#include <iresearch/search/explain/stats.hpp>
#include <iresearch/search/filters/automaton_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/field_ref.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/filters/geo_filter.hpp>
#include <iresearch/search/filters/granular_range_filter.hpp>
#include <iresearch/search/filters/levenshtein_filter.hpp>
#include <iresearch/search/filters/ngram_similarity_filter.hpp>
#include <iresearch/search/filters/phrase_filter.hpp>
#include <iresearch/search/filters/prefix_filter.hpp>
#include <iresearch/search/filters/range_filter.hpp>
#include <iresearch/search/filters/regexp_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/filters/vector_exact_filter.hpp>
#include <iresearch/search/filters/vector_radius_filter.hpp>
#include <iresearch/search/filters/vector_similarity_filter.hpp>
#include <iresearch/search/filters/wildcard_filter.hpp>
#include <iresearch/search/filters/wildcard_ngram_filter.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/search/scorers/constant_score.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/levenshtein_default_pdp.hpp>
#include <memory>
#include <optional>
#include <string_view>
#include <type_traits>
#include <vector>

#include "filter_test_case_base.hpp"
#include "index_dir.hpp"
#include "tests_shared.hpp"

namespace {

constexpr irs::field_id kRoot = 7;
constexpr irs::DictRef kStrings = irs::JsonLayout::kStrings;
constexpr irs::DictRef kNumbers{.layout = irs::DictLayout::Json,
                                .member = irs::DictMember::Numbers};
constexpr irs::DictRef kElements{.layout = irs::DictLayout::JsonList,
                                 .member = irs::DictMember::Strings};

using Docs = std::vector<irs::doc_id_t>;

irs::bytes_view Bytes(std::string_view text) noexcept {
  return irs::ViewCast<irs::byte_type>(text);
}

using Keys = std::vector<std::string_view>;

irs::FieldRef Path(const Keys& keys) {
  irs::FieldRef field{.id = kRoot};
  for (const auto key : keys) {
    irs::AppendKeyStep(field.path, key);
  }
  return field;
}

irs::field_id Written(const irs::SegmentWriter::Batch& rows, const Keys& keys) {
  auto& paths = rows.Paths();
  auto node = paths.Root(kRoot);
  for (const auto key : keys) {
    node = paths.Member(node, key);
  }
  return irs::PathFieldOf(node);
}

const Keys kNameKeys{"user", "name"};
const Keys kNickKeys{"user", "nick"};
const irs::FieldRef kName = Path(kNameKeys);
const irs::FieldRef kNick = Path(kNickKeys);

template<typename Filter>
std::unique_ptr<Filter> Over(const irs::FieldRef& field,
                             irs::DictRef dict = kStrings) {
  auto filter = std::make_unique<Filter>();
  *filter->mutable_field() = field;
  *filter->mutable_dict() = dict;
  return filter;
}

irs::Filter::ptr Term(const irs::FieldRef& field, std::string_view term) {
  auto filter = Over<irs::ByTerm>(field);
  filter->mutable_options()->term = Bytes(term);
  return filter;
}

irs::Filter::ptr Prefix(const irs::FieldRef& field, std::string_view term,
                        irs::DictRef dict = kStrings) {
  auto filter = Over<irs::ByPrefix>(field, dict);
  filter->mutable_options()->term = Bytes(term);
  return filter;
}

irs::Filter::ptr AtLeast(const irs::FieldRef& field, std::string_view term,
                         irs::DictRef dict = kStrings) {
  auto filter = Over<irs::ByRange>(field, dict);
  filter->mutable_options()->range.min = Bytes(term);
  filter->mutable_options()->range.min_type = irs::BoundType::Inclusive;
  return filter;
}

irs::Filter::ptr AtMost(const irs::FieldRef& field, std::string_view term,
                        irs::DictRef dict = kStrings) {
  auto filter = Over<irs::ByRange>(field, dict);
  filter->mutable_options()->range.max = Bytes(term);
  filter->mutable_options()->range.max_type = irs::BoundType::Inclusive;
  return filter;
}

irs::Filter::ptr Fuzzy(const irs::FieldRef& field, std::string_view term,
                       irs::DictRef dict = kStrings) {
  auto filter = Over<irs::ByEditDistance>(field, dict);
  filter->mutable_options()->term = Bytes(term);
  filter->mutable_options()->max_distance = 1;
  filter->mutable_options()->provider = irs::DefaultPDP;
  return filter;
}

template<typename... Children>
irs::Filter::ptr All(Children&&... children) {
  auto root = std::make_unique<irs::BooleanFilter>();
  (root->Add(std::forward<Children>(children), irs::Occur::Must), ...);
  return root;
}

template<typename... Children>
irs::Filter::ptr Any(Children&&... children) {
  auto root = std::make_unique<irs::BooleanFilter>();
  (root->Add(std::forward<Children>(children), irs::Occur::Should), ...);
  root->SetMinShouldMatch(1);
  return root;
}

irs::Filter::ptr Optimized(irs::Filter::ptr filter) {
  irs::Optimize(filter, {.scored = false});
  return filter;
}

size_t Clauses(const irs::Filter& filter, irs::Occur occur) {
  if (filter.type() != irs::Type<irs::BooleanFilter>::id()) {
    return 1;
  }
  return irs::utils::downCast<irs::BooleanFilter>(filter).Size(occur);
}

void Keyword(const irs::SegmentWriter::Batch& rows, const Keys& keys,
             std::string_view value, irs::doc_id_t row) {
  ASSERT_TRUE(rows.WithField(Written(rows, keys), kStrings,
                             irs::IndexFeatures::None,
                             [&](irs::FieldInverter& inverter) {
                               return inverter.InvertKeywords([&](auto&& emit) {
                                 emit(duckdb::string_t{value}, row);
                               });
                             }));
}

void Present(const irs::SegmentWriter::Batch& rows, const Keys& keys,
             irs::doc_id_t first, uint32_t count) {
  ASSERT_TRUE(rows.WithMemberDocs(
    Written(rows, keys), irs::DictLayout::Json, [&](irs::MemberDocs& docs) {
      docs.PushAll(irs::DictMember::Present, count, first);
    }));
}

void Number(const irs::SegmentWriter::Batch& rows, const Keys& keys,
            double value, irs::doc_id_t row) {
  ASSERT_TRUE(rows.WithField(Written(rows, keys), kNumbers,
                             irs::IndexFeatures::None,
                             [&](irs::FieldInverter& inverter) {
                               return inverter.InvertNumerics<double>(
                                 [&](auto&& emit) { emit(value, row); });
                             }));
}

class PathFilterTest : public ::testing::Test {
 protected:
  void SetUp() final {
    Commit([](const irs::SegmentWriter::Batch& rows, irs::doc_id_t row) {
      Keyword(rows, kNameKeys, "apple", row);
      Keyword(rows, kNickKeys, "melon", row);
      Keyword(rows, kNameKeys, "apricot", row + 1);
      Keyword(rows, kNickKeys, "apple", row + 2);
      Number(rows, kNameKeys, 7, row + 2);
      Present(rows, kNameKeys, row, 2);
    });
    Commit([](const irs::SegmentWriter::Batch& rows, irs::doc_id_t row) {
      Keyword(rows, kNickKeys, "apple", row);
      Keyword(rows, kNameKeys, "apple", row + 1);
      Number(rows, kNickKeys, 7, row + 1);
      Number(rows, kNameKeys, 8, row + 2);
    });
    Commit([](const irs::SegmentWriter::Batch& rows, irs::doc_id_t row) {
      Keyword(rows, {"user"}, "apple", row);
      Keyword(rows, {"user", "names"}, "apple", row + 1);
    });
    _reader = _dir.Read();
    ASSERT_EQ(3, _reader.size());
    ASSERT_NE(_reader[0].Base().PathField(kRoot, kName.path),
              _reader[1].Base().PathField(kRoot, kName.path));
    ASSERT_EQ(irs::field_limits::invalid(),
              _reader[2].Base().PathField(kRoot, kName.path));
  }

  const tests::Reader& Segments() const noexcept { return _reader; }

  std::vector<Docs> Matches(irs::Filter::ptr filter) const {
    filter = Optimized(std::move(filter));
    const tests::PreparedFilter prepared{*filter, _reader.Segments()};
    std::vector<Docs> found(_reader.size());
    for (size_t i = 0; i != _reader.size(); ++i) {
      const auto docs = prepared.Execute(i);
      while (!irs::doc_limits::eof(docs->Next())) {
        found[i].emplace_back(docs->Value());
      }
    }
    return found;
  }

 private:
  template<typename Fill>
  void Commit(Fill&& fill) {
    auto session = _dir.Session();
    {
      auto rows = session.Insert(3);
      fill(rows, rows.DocId());
    }
    _dir.Commit(session);
  }

  tests::IndexDir _dir{irs::Runtime::Get().Db(), TestEnv::MemoryRoot()};
  tests::Reader _reader;
};

class NamedCollector final : public irs::PrepareCollector {
 public:
  NamedCollector() noexcept : PrepareCollector{&irs::ForceConstScore()} {}

  void Finish(irs::StatsArena&) final {}
};

template<typename Filter>
constexpr bool kNamesNoTerms = !std::is_same_v<Filter, irs::ByTerm> &&
                               !std::is_same_v<Filter, irs::ByPhrase> &&
                               !std::is_same_v<Filter, irs::ByNGramSimilarity>;

class TermsCollector final : public irs::PrepareCollector {
 public:
  TermsCollector() noexcept : PrepareCollector{&irs::ForceConstScore()} {}

  void Finish(irs::StatsArena&) final {}
  void Describe(const irs::FieldRef& field, TermAt term,
                irs::explain::StatsIndex& out) const final {
    EXPECT_EQ(kName, field);
    EXPECT_TRUE(term(0).empty());
    PrepareCollector::Describe(field, term, out);
  }
};

template<typename Filter>
class FieldFilterTest : public PathFilterTest {};

using FieldFilters =
  ::testing::Types<irs::ByTerm, irs::ByPrefix, irs::ByPrefixes, irs::ByRange,
                   irs::ByGranularRange, irs::ByPhrase, irs::ByWildcard,
                   irs::ByWildcardNGram, irs::ByRegexp, irs::ByEditDistance,
                   irs::ByNGramSimilarity, irs::AutomatonFilter,
                   irs::LevenshteinAutomatonFilter, irs::GeoFilter,
                   irs::GeoDistanceFilter, irs::ByVectorSimilarity,
                   irs::ByVectorExact, irs::ByRadius>;
TYPED_TEST_SUITE(FieldFilterTest, FieldFilters);

size_t Excluded(const irs::Filter& filter) {
  return filter.type() == irs::Type<irs::BooleanFilter>::id()
           ? Clauses(filter, irs::Occur::MustNot)
           : 0;
}

}  // namespace

TYPED_TEST(FieldFilterTest, ResolvesAndExplainsItsPath) {
  TypeParam filter;
  *filter.mutable_field() = kName;
  for (const auto& segment : this->Segments()) {
    EXPECT_EQ(segment.Base().PathField(kRoot, kName.path),
              filter.ResolveField(segment));
  }
  const NamedCollector collector;
  irs::explain::StatsIndex stats;
  static_cast<const irs::Filter&>(filter).ExplainStats(&collector, stats);
  ASSERT_EQ(1, stats.size());
  EXPECT_EQ(kName, stats.begin()->second.field);
  if constexpr (kNamesNoTerms<TypeParam>) {
    const TermsCollector terms;
    static_cast<const irs::Filter&>(filter).ExplainStats(&terms, stats);
  }
}

TEST_F(PathFilterTest, AnExplanationWithoutStatisticsNamesThePath) {
  const auto filter = Term(kName, "apple");
  const irs::BM25 scorer;
  const tests::PreparedFilter prepared{
    *filter,
    Segments().Segments(),
    &scorer,
    nullptr,
    tests::PreparedFilter::CollectMode::Single,
    true};
  const auto* query = prepared.Query(0);
  ASSERT_NE(nullptr, query);
  const irs::explain::StatsIndex none;
  const auto plan = irs::explain::MakePlan(*query, scorer, none, *filter);
  const auto node = plan->Explain(0, std::nullopt);
  EXPECT_EQ(kRoot, node.subject.field);
  EXPECT_EQ(irs::bytes_view{kName.path}, node.subject.path);
}

TEST_F(PathFilterTest, PrefetchesNothingOfAnAbsentPath) {
  irs::BooleanFilter filter;
  filter.Add(
    irs::TermClause{
      .field = kName, .dict = kStrings, .term = irs::bstring{Bytes("apple")}},
    irs::Occur::Must);
  EXPECT_FALSE(filter.Prefetch(Segments()[2]));
}

TEST_F(PathFilterTest, ATermIsFoundUnderEachSegmentsPathField) {
  EXPECT_EQ((std::vector<Docs>{{0}, {1}, {}}), Matches(Term(kName, "apple")));
  EXPECT_EQ((std::vector<Docs>{{2}, {0}, {}}), Matches(Term(kNick, "apple")));
  EXPECT_EQ((std::vector<Docs>{{}, {}, {}}), Matches(Term(kName, "melon")));
  EXPECT_EQ((std::vector<Docs>{{}, {}, {}}),
            Matches(Term(Path({"user", "nam"}), "apple")));
}

TEST_F(PathFilterTest, TermClausesOfTwoPathsMeetPerRow) {
  EXPECT_EQ((std::vector<Docs>{{0}, {}, {}}),
            Matches(All(Term(kName, "apple"), Term(kNick, "melon"))));
  EXPECT_EQ((std::vector<Docs>{{0, 2}, {0, 1}, {}}),
            Matches(Any(Term(kName, "apple"), Term(kNick, "apple"))));
}

TEST_F(PathFilterTest, PatternsAndRangesResolveThePath) {
  EXPECT_EQ((std::vector<Docs>{{0, 1}, {1}, {}}), Matches(Prefix(kName, "ap")));
  EXPECT_EQ((std::vector<Docs>{{1}, {}, {}}),
            Matches(AtLeast(kName, "apricot")));
  EXPECT_EQ((std::vector<Docs>{{0}, {}, {}}), Matches(AtLeast(kNick, "b")));
  EXPECT_EQ((std::vector<Docs>{{1}, {}, {}}),
            Matches(irs::CreateByWildcard(kName, kStrings, Bytes("%cot"))));
  EXPECT_EQ((std::vector<Docs>{{0}, {1}, {}}),
            Matches(irs::CreateByRegexp(kName, kStrings, Bytes("ap+le"))));
  EXPECT_EQ((std::vector<Docs>{{0}, {1}, {}}), Matches(Fuzzy(kName, "aple")));
}

TEST_F(PathFilterTest, TheRowsOfAPathMeetItsValues) {
  const auto rows = [&](irs::Occur occur) {
    auto filter = std::make_unique<irs::BooleanFilter>();
    filter->Add(Term(kName, "apple"), occur);
    filter->Add(
      irs::TermClause{.field = kName, .dict = irs::JsonLayout::kPresent},
      occur);
    if (occur == irs::Occur::Should) {
      filter->SetMinShouldMatch(1);
    }
    const tests::PreparedFilter prepared{*filter, Segments().Segments()};
    const auto docs = prepared.Execute(0);
    Docs found;
    while (!irs::doc_limits::eof(docs->Next())) {
      found.emplace_back(docs->Value());
    }
    return found;
  };
  EXPECT_EQ((Docs{0}), rows(irs::Occur::Must));
  EXPECT_EQ((Docs{0, 1}), rows(irs::Occur::Should));
}

TEST_F(PathFilterTest, NumbersOfAPathStayApartFromItsStrings) {
  const auto between = [](const irs::FieldRef& field, double min, double max) {
    auto filter = Over<irs::ByGranularRange>(field, kNumbers);
    auto& range = filter->mutable_options()->range;
    irs::SetGranularNumericTerm(range.min, min);
    irs::SetGranularNumericTerm(range.max, max);
    range.min_type = irs::BoundType::Inclusive;
    range.max_type = irs::BoundType::Inclusive;
    return filter;
  };
  EXPECT_EQ((std::vector<Docs>{{2}, {}, {}}), Matches(between(kName, 6, 7)));
  EXPECT_EQ((std::vector<Docs>{{2}, {2}, {}}), Matches(between(kName, 6, 9)));
  EXPECT_EQ((std::vector<Docs>{{}, {1}, {}}), Matches(between(kNick, 6, 9)));
}

TEST(PathFilterRulesTest, AFieldRefIsItsRootAndPath) {
  EXPECT_EQ(kName, Path({"user", "name"}));
  EXPECT_NE(kName, kNick);
  EXPECT_NE(kName, irs::FieldRef{.id = kRoot});
  auto other_root = kName;
  other_root.id = kRoot + 1;
  EXPECT_NE(kName, other_root);
  const irs::containers::FlatHashSet<irs::FieldRef> fields{
    kName, kNick, Path({"user", "name"}), other_root};
  EXPECT_EQ(3, fields.size());
}

TEST(PathFilterRulesTest, FiltersDifferByPathAndDictionary) {
  EXPECT_TRUE(*Prefix(kName, "a") == *Prefix(kName, "a"));
  EXPECT_FALSE(*Prefix(kName, "a") == *Prefix(kNick, "a"));
  EXPECT_FALSE(*Prefix(kName, "a") == *Prefix(kName, "a", kElements));
}

TEST(PathFilterRulesTest, ARequiredPathDropsTheExclusionOfNullsAboveIt) {
  const auto excluding_nulls_of = [](const irs::FieldRef& field) {
    auto root = std::make_unique<irs::BooleanFilter>();
    root->Add(Prefix(kName, "a"), irs::Occur::Must);
    root->Add(irs::TermClause{.field = field, .dict = irs::JsonLayout::kNulls},
              irs::Occur::MustNot);
    return Optimized(std::move(root));
  };
  EXPECT_EQ(0, Excluded(*excluding_nulls_of(kName)));
  EXPECT_EQ(0, Excluded(*excluding_nulls_of({.id = kRoot})));
  EXPECT_EQ(1, Excluded(*excluding_nulls_of(kNick)));
  EXPECT_EQ(1, Excluded(*excluding_nulls_of({.id = kRoot + 1})));
  EXPECT_EQ(1, Excluded(*excluding_nulls_of({})));
}

TEST(PathFilterRulesTest, ARequiredPathDropsThePresenceOfThePathsAboveIt) {
  const auto required_with = [](irs::Filter::ptr value,
                                const irs::FieldRef& field) {
    auto root = std::make_unique<irs::BooleanFilter>();
    root->Add(std::move(value), irs::Occur::Must);
    root->Add(Term(kNick, "x"), irs::Occur::MustNot);
    root->Add(
      irs::TermClause{.field = field, .dict = irs::JsonLayout::kPresent},
      irs::Occur::Must);
    const auto filter = Optimized(std::move(root));
    return Clauses(*filter, irs::Occur::Must);
  };
  EXPECT_EQ(1, required_with(Term(kName, "a"), kName));
  EXPECT_EQ(1, required_with(Term(kName, "a"), Path({"user"})));
  EXPECT_EQ(1, required_with(Prefix(kName, "a"), Path({"user"})));
  auto phrase = Over<irs::ByPhrase>(kName);
  phrase->mutable_options()->push_back<irs::ByTermOptions>().term = Bytes("a");
  phrase->mutable_options()->push_back<irs::ByTermOptions>().term = Bytes("b");
  EXPECT_EQ(1, required_with(std::move(phrase), Path({"user"})));
  auto prefixes = Over<irs::ByPrefixes>(kName);
  prefixes->mutable_options()->SetPrefixes(
    {irs::bstring{Bytes("a")}, irs::bstring{Bytes("b")}});
  EXPECT_EQ(1, required_with(std::move(prefixes), Path({"user"})));
  EXPECT_EQ(1, required_with(Any(Term(kName, "a"), Term(kName, "b")), kName));
  EXPECT_EQ(2, required_with(Term(kName, "a"), kNick));
  EXPECT_EQ(2, required_with(Term(kName, "a"), Path({"use"})));
  EXPECT_EQ(2, required_with(Term(Path({"user"}), "a"), kName));
  EXPECT_EQ(2, required_with(Any(Term(kName, "a"), Term(kNick, "b")), kName));
  auto other_root = kName;
  other_root.id = kRoot + 1;
  EXPECT_EQ(2, required_with(Term(kName, "a"), other_root));

  auto two = std::make_unique<irs::BooleanFilter>();
  for (const auto& field : {kName, Path({"user"})}) {
    two->Add(irs::TermClause{.field = field, .dict = irs::JsonLayout::kPresent},
             irs::Occur::Must);
  }
  EXPECT_EQ(2, Clauses(*Optimized(std::move(two)), irs::Occur::Must));
}

TEST(PathFilterRulesTest, PatternsJoinOnOnePathOnly) {
  const auto joined = [](irs::Filter::ptr first, irs::Filter::ptr second) {
    auto filter = All(std::move(first), std::move(second));
    irs::Optimize(filter,
                  {.scored = false, .fuse_acceptor_intersections = true});
    return Clauses(*filter, irs::Occur::Must);
  };
  const auto pattern = [](const irs::FieldRef& field) {
    return irs::CreateByWildcard(field, kStrings, Bytes("a%e"));
  };
  EXPECT_EQ(1, joined(Prefix(kName, "ap"), pattern(kName)));
  EXPECT_EQ(2, joined(Prefix(kNick, "ap"), pattern(kName)));
  EXPECT_EQ(1, joined(Term(kName, "apple"), pattern(kName)));
  EXPECT_EQ(2, joined(Term(kNick, "apple"), pattern(kName)));
}

TEST(PathFilterRulesTest, AnEmptyPhraseCollectsNothing) {
  irs::ByPhrase phrase;
  *phrase.mutable_field() = kName;
  const irs::BM25 scorer;
  irs::StatsArena stats{duckdb::Allocator::DefaultAllocator()};
  EXPECT_EQ(nullptr, phrase.MakeCollector(scorer, stats, 1));
  phrase.mutable_options()->push_back<irs::ByTermOptions>().term = Bytes("a");
  EXPECT_NE(nullptr, phrase.MakeCollector(scorer, stats, 1));
}

TEST(PathFilterRulesTest, EqualTermsMergeOnOnePathOnly) {
  EXPECT_EQ(1, Clauses(*Optimized(Any(Term(kName, "a"), Term(kName, "a"))),
                       irs::Occur::Should));
  EXPECT_EQ(2, Clauses(*Optimized(Any(Term(kName, "a"), Term(kNick, "a"))),
                       irs::Occur::Should));
}

TEST(PathFilterRulesTest, APrefixCoversItsOwnPathOnly) {
  const auto same = Optimized(Any(Prefix(kName, "ap"), Prefix(kName, "app")));
  ASSERT_EQ(irs::Type<irs::ByPrefix>::id(), same->type());
  EXPECT_EQ(kName, irs::utils::downCast<irs::ByPrefix>(*same).field());
  EXPECT_EQ(2,
            Clauses(*Optimized(Any(Prefix(kName, "ap"), Prefix(kNick, "app"))),
                    irs::Occur::Should));

  EXPECT_EQ(irs::Type<irs::ByPrefix>::id(),
            Optimized(Any(Prefix(kName, "ap"), Term(kName, "apple")))->type());
  EXPECT_EQ(2,
            Clauses(*Optimized(Any(Prefix(kName, "ap"), Term(kNick, "apple"))),
                    irs::Occur::Should));
}

TEST(PathFilterRulesTest, TwoBoundsMakeOneRangeOnOnePathOnly) {
  const auto same = Optimized(All(AtLeast(kName, "b"), AtMost(kName, "m")));
  ASSERT_EQ(irs::Type<irs::ByRange>::id(), same->type());
  EXPECT_EQ(kName, irs::utils::downCast<irs::ByRange>(*same).field());
  EXPECT_EQ(2, Clauses(*Optimized(All(AtLeast(kName, "b"), AtMost(kNick, "m"))),
                       irs::Occur::Must));
  EXPECT_EQ(
    2,
    Clauses(*Optimized(All(AtLeast(kName, "b"), AtMost(kName, "m", kElements))),
            irs::Occur::Must));
}

TEST(PathFilterRulesTest, TwoBoundsStayApartOverSeveralValues) {
  const auto kept = Optimized(
    All(AtLeast(kName, "m", kElements), AtMost(kName, "b", kElements)));
  EXPECT_EQ(irs::Type<irs::BooleanFilter>::id(), kept->type());
  EXPECT_EQ(2, Clauses(*kept, irs::Occur::Must));
}

TEST(PathFilterRulesTest, AFuzzyTermTakesAPrefixOfItsOwnSingleValue) {
  EXPECT_EQ(
    1, Clauses(*Optimized(All(Prefix(kName, "app"), Fuzzy(kName, "apple"))),
               irs::Occur::Must));
  EXPECT_EQ(
    2, Clauses(*Optimized(All(Prefix(kNick, "app"), Fuzzy(kName, "apple"))),
               irs::Occur::Must));
  EXPECT_EQ(2, Clauses(*Optimized(All(Prefix(kName, "app", kElements),
                                      Fuzzy(kName, "apple", kElements))),
                       irs::Occur::Must));
}

TEST(PathFilterRulesTest, AlternativesFuseOnOnePathOnly) {
  const auto pattern = [](const irs::FieldRef& field, std::string_view like) {
    return irs::CreateByWildcard(field, kStrings, Bytes(like));
  };
  const auto same =
    Optimized(Any(pattern(kName, "a%e"), pattern(kName, "b%c")));
  ASSERT_EQ(irs::Type<irs::AutomatonFilter>::id(), same->type());
  EXPECT_EQ(kName, irs::utils::downCast<irs::AutomatonFilter>(*same).field());
  EXPECT_EQ(
    2, Clauses(*Optimized(Any(pattern(kName, "a%e"), pattern(kNick, "b%c"))),
               irs::Occur::Should));
}
