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

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <iresearch/analysis/delimited_tokenizer.hpp>
#include <iresearch/analysis/token_batch.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/index/path_fields.hpp>
#include <iresearch/index/path_tree.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/search/detail/term_budget.hpp>
#include <iresearch/search/detail/term_predicate.hpp>
#include <iresearch/search/explain/explanation.hpp>
#include <iresearch/search/explain/plan.hpp>
#include <iresearch/search/explain/stats.hpp>
#include <iresearch/search/filters/automaton_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/candidates_filter.hpp>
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
#include <iresearch/search/filters/resolve_field.hpp>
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
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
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
const Keys kCodeKeys{"code"};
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

irs::FieldRef EveryPathBelow(const Keys& keys) {
  auto field = Path(keys);
  irs::AppendDescendantStep(field.path);
  return field;
}

const irs::FieldRef kEveryPath = EveryPathBelow({});

irs::Filter::ptr Term(const irs::FieldRef& field, std::string_view term,
                      irs::DictRef dict = kStrings) {
  auto filter = Over<irs::ByTerm>(field, dict);
  filter->mutable_options()->term = Bytes(term);
  return filter;
}

irs::Filter::ptr Equals(const irs::FieldRef& field, double value) {
  auto filter = Over<irs::ByTerm>(field, kNumbers);
  irs::SetGranularNumericTerm(filter->mutable_options()->term, value);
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

irs::Filter::ptr Candidates(std::vector<irs::DictMember> kinds,
                            irs::Filter::ptr condition) {
  auto filter = std::make_unique<irs::Candidates>();
  *filter->mutable_field() = kName;
  filter->mutable_options()->kinds = std::move(kinds);
  filter->mutable_options()->condition = std::move(condition);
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

class PathRowsTest : public ::testing::Test {
 protected:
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

  template<typename Fill>
  void Commit(irs::doc_id_t count, Fill&& fill) {
    auto session = _dir.Session();
    {
      auto rows = session.Insert(count);
      fill(rows, rows.DocId());
    }
    _dir.Commit(session);
  }

  void Open() { _reader = _dir.Read(); }

 private:
  tests::IndexDir _dir{TestEnv::MemoryRoot()};
  tests::Reader _reader;
};

class PathFilterTest : public PathRowsTest {
 protected:
  void SetUp() final {
    Commit(3, [](const irs::SegmentWriter::Batch& rows, irs::doc_id_t row) {
      Keyword(rows, kNameKeys, "apple", row);
      Keyword(rows, kNickKeys, "melon", row);
      Keyword(rows, kNameKeys, "apricot", row + 1);
      Keyword(rows, kNickKeys, "apple", row + 2);
      Number(rows, kNameKeys, 7, row + 2);
      Present(rows, kNameKeys, row, 2);
    });
    Commit(3, [](const irs::SegmentWriter::Batch& rows, irs::doc_id_t row) {
      Keyword(rows, kNickKeys, "apple", row);
      Keyword(rows, kNameKeys, "apple", row + 1);
      Number(rows, kNickKeys, 7, row + 1);
      Number(rows, kNameKeys, 8, row + 2);
    });
    Commit(3, [](const irs::SegmentWriter::Batch& rows, irs::doc_id_t row) {
      Keyword(rows, {"user"}, "apple", row);
      Keyword(rows, {"user", "names"}, "apple", row + 1);
    });
    Open();
    ASSERT_EQ(3, Segments().size());
    ASSERT_NE(Segments()[0].Base().PathField(kRoot, kName.path),
              Segments()[1].Base().PathField(kRoot, kName.path));
    ASSERT_EQ(irs::field_limits::invalid(),
              Segments()[2].Base().PathField(kRoot, kName.path));
  }
};

struct Text {
  Keys keys;
  std::string_view value;
  bool element = false;
};
using Document = std::vector<Text>;

std::vector<std::string_view> WordsOf(const Text& text) {
  return absl::StrSplit(text.value, ' ');
}

bool Holds(const Document& document, std::string_view word) {
  return absl::c_any_of(document, [&](const Text& text) {
    return absl::c_linear_search(WordsOf(text), word);
  });
}

class EveryPathTest : public PathRowsTest {
 protected:
  static const std::vector<std::vector<Document>>& Documents() {
    static const std::vector<std::vector<Document>> kDocuments{
      {
        {{.keys = {}, .value = "apple"}},
        {{.keys = {"user", "name"}, .value = "apple"},
         {.keys = {"user", "nick"}, .value = "melon"}},
        {{.keys = {"tags"}, .value = "melon", .element = true},
         {.keys = {"tags"}, .value = "apricot", .element = true}},
        {},
      },
      {
        {{.keys = {"title"}, .value = "quick brown fox"}},
        {{.keys = {"title"}, .value = "quick"},
         {.keys = {"body"}, .value = "brown fox"}},
        {{.keys = {"user", "name"}, .value = "aple"},
         {.keys = {"tags"}, .value = "plum", .element = true}},
        {{.keys = {"title"}, .value = "apple"},
         {.keys = {"user", "name"}, .value = "apple"},
         {.keys = {"user", "nick"}, .value = "apple"}},
        {{.keys = {"title"}, .value = "apple"}},
      },
      {
        {{.keys = {"user"}, .value = "melon"},
         {.keys = {"username"}, .value = "plum"}},
        {},
      },
    };
    return kDocuments;
  }

  void SetUp() final {
    for (const auto& documents : Documents()) {
      Commit(static_cast<irs::doc_id_t>(documents.size()),
             [&](const irs::SegmentWriter::Batch& rows, irs::doc_id_t first) {
               Write(rows, documents, first);
             });
    }
    Open();
    ASSERT_EQ(Documents().size(), Segments().size());
  }

  template<typename Accepts>
  static std::vector<Docs> Where(Accepts&& accepts) {
    std::vector<Docs> found;
    for (const auto& documents : Documents()) {
      auto& rows = found.emplace_back();
      irs::doc_id_t row = 0;
      for (const auto& document : documents) {
        if (accepts(document)) {
          rows.emplace_back(row);
        }
        ++row;
      }
    }
    return found;
  }

  template<typename Accepts>
  static std::vector<Docs> WhereAnyText(Accepts&& accepts) {
    return Where([&](const Document& document) {
      return absl::c_any_of(document, accepts);
    });
  }

  template<typename Accepts>
  static std::vector<Docs> WhereAnyWord(Accepts&& accepts) {
    return WhereAnyText(
      [&](const Text& text) { return absl::c_any_of(WordsOf(text), accepts); });
  }

  std::vector<std::map<irs::doc_id_t, irs::score_t>> Scores(
    irs::Filter::ptr filter, const irs::Scorer& scorer) const {
    irs::Optimize(filter, {.scored = true});
    const tests::PreparedFilter prepared{*filter, Segments().Segments(),
                                         &scorer};
    std::vector<std::map<irs::doc_id_t, irs::score_t>> scores(
      Segments().size());
    for (size_t i = 0; i != scores.size(); ++i) {
      irs::ColumnArgsFetcher fetcher;
      const auto docs = prepared.ExecuteScored(i, fetcher);
      auto score = docs->PrepareScore();
      while (!irs::doc_limits::eof(docs->Next())) {
        fetcher.Fetch(docs->Value());
        docs->FetchScoreArgs(0);
        score.Score(&scores[i][docs->Value()], 1);
      }
    }
    return scores;
  }

 private:
  static void Write(const irs::SegmentWriter::Batch& rows,
                    const std::vector<Document>& documents,
                    irs::doc_id_t first) {
    std::map<std::pair<Keys, bool>,
             std::vector<std::pair<std::string_view, irs::doc_id_t>>>
      fields;
    for (size_t i = 0; i != documents.size(); ++i) {
      for (const auto& text : documents[i]) {
        fields[{text.keys, text.element}].emplace_back(text.value, first + i);
      }
    }
    for (const auto& [place, values] : fields) {
      const auto& [keys, element] = place;
      irs::field_id field = kRoot;
      if (!keys.empty()) {
        auto& paths = rows.Paths();
        auto node = paths.Root(kRoot);
        for (const auto key : keys) {
          node = paths.Member(node, key);
        }
        field = irs::PathFieldOf(element ? paths.Elements(node) : node);
      }
      irs::analysis::DelimitedTokenizer words{" "};
      ASSERT_TRUE(rows.WithTokens(
        field, element ? kElements : kStrings,
        irs::IndexFeatures::Freq | irs::IndexFeatures::Pos, nullptr,
        [&](irs::FieldInverter& inverter, irs::TokenSink& sink) {
          inverter.Configure(words.Traits());
          for (const auto& [value, row] : values) {
            words.Fill(duckdb::string_t{value}, row, sink, {inverter.Layout()});
          }
        }));
    }
  }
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
                   irs::ByVectorExact, irs::ByRadius, irs::Candidates>;
TYPED_TEST_SUITE(FieldFilterTest, FieldFilters);

class CandidatesLimitTest : public ::testing::Test {
 protected:
  static constexpr irs::doc_id_t kRows = 4000;
  static constexpr irs::doc_id_t kValues = 2000;

  static std::string NameOf(irs::doc_id_t row) {
    const auto value = row % kValues;
    return absl::StrCat(value % 10 == 0 ? "u" : "v",
                        absl::Dec(value, absl::kZeroPad4));
  }

  static std::string NickOf(irs::doc_id_t row) {
    return 5 <= row && row <= 7 ? "few" : "many";
  }

  static std::string CodeOf(irs::doc_id_t row) {
    auto code = NameOf(row);
    std::mt19937 rng{static_cast<uint32_t>(row % kValues)};
    for (size_t i = 0; i != 200; ++i) {
      code.push_back(static_cast<char>('a' + rng() % 26));
    }
    return code;
  }

  void SetUp() final {
    auto session = _dir.Session();
    constexpr irs::doc_id_t kBatch = 1000;
    for (irs::doc_id_t first = 0; first != kRows; first += kBatch) {
      auto rows = session.Insert(kBatch);
      ASSERT_EQ(first, rows.DocId());
      const auto write = [&](const Keys& keys, auto&& value_of) {
        std::vector<std::string> values;
        values.reserve(kBatch);
        for (auto row = first; row != first + kBatch; ++row) {
          values.push_back(value_of(row));
        }
        ASSERT_TRUE(rows.WithField(
          Written(rows, keys), kStrings, irs::IndexFeatures::None,
          [&](irs::FieldInverter& inverter) {
            return inverter.InvertKeywords([&](auto&& emit) {
              for (auto row = first; row != first + kBatch; ++row) {
                emit(duckdb::string_t{values[row - first]}, row);
              }
            });
          }));
        Present(rows, keys, first, kBatch);
      };
      write(kNameKeys, NameOf);
      write(kNickKeys, NickOf);
      write(kCodeKeys, CodeOf);
    }
    _dir.Commit(session);
    _reader = _dir.Read();
    ASSERT_EQ(1, _reader.size());
  }

  static irs::Filter::ptr Like(std::string_view pattern,
                               const irs::FieldRef& field = kName) {
    return irs::CreateByWildcard(field, kStrings, Bytes(pattern));
  }

  static irs::Filter::ptr Between(std::string_view min, std::string_view max) {
    auto filter = AtLeast(kName, min);
    auto& range =
      irs::utils::downCast<irs::ByRange>(*filter).mutable_options()->range;
    range.max = Bytes(max);
    range.max_type = irs::BoundType::Inclusive;
    return filter;
  }

  static Docs Holding(std::string_view part, const Keys& keys = kNameKeys) {
    Docs rows;
    for (irs::doc_id_t row = 0; row != kRows; ++row) {
      if (absl::StrContains(keys == kNameKeys ? NameOf(row) : NickOf(row),
                            part)) {
        rows.emplace_back(row);
      }
    }
    return rows;
  }

  Docs Prepared(const irs::Filter& filter,
                const irs::PrepareContext& ctx) const {
    const auto query = irs::PrepareFilter(filter, _reader[0], ctx);
    Docs found;
    if (irs::QueryBuilder::IsEmpty(*query)) {
      return found;
    }
    const auto node = query->PlanLead({});
    for (auto doc = node->Next(); !irs::doc_limits::eof(doc);
         doc = node->Next()) {
      found.emplace_back(doc);
    }
    return found;
  }

  Docs Found(irs::Filter::ptr condition, const irs::PrepareContext& ctx) const {
    const auto filter =
      Optimized(Candidates({irs::DictMember::Strings}, std::move(condition)));
    return Prepared(*filter, ctx);
  }

  struct Sampled {
    uint64_t values = 0;
    bool exceeded = false;
  };

  Sampled Sample(const irs::PrepareContext& ctx, uint64_t match) const {
    const auto& segment = _reader[0];
    const auto* reader =
      segment.Field(irs::ResolveField(segment, Path(kCodeKeys)), kStrings);
    EXPECT_NE(nullptr, reader);
    EXPECT_EQ(kValues, reader->size());
    irs::TermBudget budget{ctx, kRows};
    Sampled sampled;
    const auto accepts = irs::MakeTermPredicate(
      [&](irs::bytes_view) { return ++sampled.values == match; });
    budget.Read(*reader, {}, {}, accepts.get());
    sampled.exceeded = budget.Exceeded();
    return sampled;
  }

 private:
  tests::IndexDir _dir{TestEnv::MemoryRoot()};
  tests::Reader _reader;
};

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
    EXPECT_EQ(
      segment.Field(segment.Base().PathField(kRoot, kName.path), filter.dict()),
      filter.Reader(segment));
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
  EXPECT_FALSE(filter.Prefetch(Segments()[2], false));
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

TEST_F(PathFilterTest, TermClausesOfTwoDictionariesOfTwoPathsMeetPerRow) {
  EXPECT_EQ((std::vector<Docs>{{0, 2}, {0, 1}, {}}),
            Matches(Any(Term(kName, "apple"), Equals(kName, 7),
                        Term(kNick, "apple"), Equals(kNick, 7))));
  EXPECT_EQ((std::vector<Docs>{{}, {1}, {}}),
            Matches(All(Term(kName, "apple"), Equals(kNick, 7))));
  EXPECT_EQ((std::vector<Docs>{{2}, {}, {}}),
            Matches(All(Equals(kName, 7), Term(kNick, "apple"))));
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

TEST_F(PathFilterTest, CandidatesMatchTheConditionWhereEveryValueIsOfTheKinds) {
  using enum irs::DictMember;
  EXPECT_EQ((std::vector<Docs>{{0}, {}, {}}),
            Matches(Candidates({Strings}, Term(kName, "apple"))));
  EXPECT_EQ((std::vector<Docs>{{0}, {}, {}}),
            Matches(Candidates({Strings, JsonNulls}, Term(kName, "apple"))));
  EXPECT_EQ((std::vector<Docs>{{0, 1}, {}, {}}),
            Matches(Candidates({JsonNulls}, Term(kName, "apple"))));
  EXPECT_EQ((std::vector<Docs>{{0, 1}, {}, {}}),
            Matches(Candidates({Numbers}, Term(kName, "apple"))));
}

TEST_F(PathFilterTest, CandidatesWithoutKindsTakeTheConditionAnywhere) {
  EXPECT_EQ((std::vector<Docs>{{0}, {}, {}}),
            Matches(Candidates({}, Term(kName, "apple"))));
}

TEST_F(PathRowsTest, CandidatesOfAPathWithoutStringsMatchNothing) {
  Commit(2, [](const irs::SegmentWriter::Batch& rows, irs::doc_id_t row) {
    Keyword(rows, kNameKeys, "apple", row);
    Keyword(rows, kNameKeys, "melon", row + 1);
    Present(rows, kNameKeys, row, 2);
  });
  Commit(2, [](const irs::SegmentWriter::Batch& rows, irs::doc_id_t row) {
    Number(rows, kNameKeys, 7, row);
    Number(rows, kNameKeys, 8, row + 1);
    Present(rows, kNameKeys, row, 2);
  });
  Open();
  using enum irs::DictMember;
  const std::vector<Docs> rows_with_strings{{0, 1}, {}};
  EXPECT_EQ(rows_with_strings,
            Matches(Candidates({Strings, Numbers}, Prefix(kName, "ap"))));
  EXPECT_EQ(rows_with_strings,
            Matches(Candidates({Strings, Numbers}, AtMost(kName, "b"))));
  EXPECT_EQ(
    rows_with_strings,
    Matches(Candidates({Strings, Numbers},
                       irs::CreateByWildcard(kName, kStrings, Bytes("%pl%")))));
}

TEST_F(PathFilterTest, TheConditionOfCandidatesIsOptimizedAndPrefetched) {
  auto apricot = Over<irs::ByWildcard>(kName, kStrings);
  apricot->mutable_options()->term = Bytes("apricot");
  EXPECT_EQ(
    (std::vector<Docs>{{1}, {}, {}}),
    Matches(Candidates({irs::DictMember::Strings}, std::move(apricot))));
  const auto filter =
    Candidates({irs::DictMember::Strings}, Term(kName, "apple"));
  for (const auto& segment : Segments()) {
    EXPECT_EQ(Term(kName, "apple")->Prefetch(segment, false),
              filter->Prefetch(segment, false));
  }
}

TEST_F(CandidatesLimitTest, ACheapConditionFindsItsRows) {
  EXPECT_EQ(Holding("0077"), Found(Like("%0077%"), {}));
  EXPECT_EQ(Holding("v001"), Found(Prefix(kName, "v001"), {}));
  EXPECT_EQ(Holding("v001"), Found(Between("v001", "v0019"), {.workers = 8}));
  EXPECT_EQ(Holding("v001"),
            Found(Prefix(kName, "v001"), {.rows_to_check = kValues / 2}));
}

TEST_F(CandidatesLimitTest, AConditionOfMostRowsIsCheckedOnThem) {
  EXPECT_LT(Holding("v").size(), kRows);
  EXPECT_EQ(kRows, Found(Like("%v%"), {}).size());
  EXPECT_EQ(kRows, Found(Prefix(kName, "v"), {}).size());
  EXPECT_EQ(kRows, Found(AtLeast(kName, "v"), {}).size());
}

TEST_F(CandidatesLimitTest, FewRowsToCheckLeaveADictionaryUnread) {
  EXPECT_EQ(kRows, Found(Like("%0077%"), {.rows_to_check = 100}).size());
  EXPECT_EQ(kRows, Found(Like("%0077%"), {.rows_to_check = 0}).size());
}

TEST_F(CandidatesLimitTest, ARareConditionFindsEvenTheFewRowsWanted) {
  for (const uint64_t wanted : {1, 3, 100}) {
    SCOPED_TRACE(testing::Message("rows wanted ") << wanted);
    const irs::PrepareContext ctx{.rows_wanted = wanted};
    EXPECT_EQ(Holding("v001"), Found(Prefix(kName, "v001"), ctx));
    EXPECT_EQ(Holding("0077"), Found(Like("%0077%"), ctx));
  }
}

TEST_F(CandidatesLimitTest, FewWantedRowsOfACommonConditionAreFoundByChecking) {
  EXPECT_EQ(Holding("7"), Found(Like("%7%"), {}));
  EXPECT_EQ(Holding("7"), Found(Like("%7%"), {.rows_wanted = kRows}));
  EXPECT_EQ(kRows, Found(Like("%7%"), {.rows_wanted = 10}).size());
}

TEST_F(CandidatesLimitTest, AllRowsWantedTakeOneSmallSample) {
  constexpr uint64_t kFirst = kValues / 16;
  for (const uint64_t wanted : {uint64_t{10}, uint64_t{kRows}}) {
    SCOPED_TRACE(testing::Message("rows wanted ") << wanted);
    const auto sample = Sample({.rows_wanted = wanted}, kValues);
    EXPECT_LE(kFirst - 16, sample.values);
    EXPECT_GT(2 * kFirst, sample.values);
    EXPECT_FALSE(sample.exceeded);
  }
}

TEST_F(CandidatesLimitTest, ValuesAreSampledUntilOneMatches) {
  constexpr uint64_t kEnough = kValues / 8;
  const irs::PrepareContext one{.rows_wanted = 1};
  const auto none = Sample(one, kValues);
  EXPECT_LE(kEnough, none.values);
  EXPECT_GT(kEnough + 64, none.values);
  EXPECT_FALSE(none.exceeded);

  constexpr uint64_t kMatch = 200;
  const auto found = Sample(one, kMatch);
  EXPECT_LE(kMatch, found.values);
  EXPECT_GT(kMatch + 16, found.values);
  EXPECT_TRUE(found.exceeded);
}

TEST_F(CandidatesLimitTest, ASampleIsTakenOnlyWhereItPaysOff) {
  EXPECT_NE(0, Sample({.workers = 14}, kValues).values);
  const auto limited = Sample({.workers = 14, .rows_wanted = 1}, kValues);
  EXPECT_EQ(0, limited.values);
  EXPECT_TRUE(limited.exceeded);
  const auto slower = Sample({.workers = 17}, kValues);
  EXPECT_EQ(0, slower.values);
  EXPECT_TRUE(slower.exceeded);
}

TEST_F(CandidatesLimitTest, WorkersThatCheckRowsReadOnUntilEachFindsOne) {
  Docs holding;
  for (irs::doc_id_t row = 77; row < kRows; row += 100) {
    if (row % kValues < 1000) {
      holding.emplace_back(row);
    }
  }
  for (const uint32_t workers : {1, 4}) {
    SCOPED_TRACE(testing::Message("workers ") << workers);
    EXPECT_EQ(holding,
              Found(Like("v0%77"), {.workers = workers, .rows_wanted = 1}));
  }
}

TEST_F(CandidatesLimitTest, APatternOfAFewTextsOnlyLooksThemUp) {
  const auto regexp = [](std::string_view pattern) {
    return irs::CreateByRegexp(kName, kStrings, Bytes(pattern));
  };
  const irs::PrepareContext ctx{.rows_to_check = 100};
  EXPECT_EQ((Docs{77, 101, 102, 2077, 2101, 2102}),
            Found(regexp("v0(077|101|102)"), ctx));
  EXPECT_EQ(kRows, Found(regexp(".*0(077|101|102)"), ctx).size());
}

TEST_F(CandidatesLimitTest, APatternThatNeverMatchesFindsNothing) {
  EXPECT_EQ(Docs{}, Found(irs::CreateByRegexp(kName, kStrings,
                                              Bytes("[^\\x00-\\x{10FFFF}]v*")),
                          {}));
}

TEST_F(CandidatesLimitTest, PatternsOfOneFieldWalkItsDictionaryOnce) {
  const irs::PrepareContext ctx{.rows_to_check = 400};
  EXPECT_EQ((Docs{77, 78, 2077, 2078}),
            Found(Any(Like("%0077%"), Like("%0078%")), ctx));
  EXPECT_EQ(
    kRows,
    Found(All(Like("%0077%"), Like("%77%", Path(kCodeKeys))), ctx).size());
}

TEST_F(CandidatesLimitTest, PatternsThatAllHaveToMatchAreOneCondition) {
  auto filter =
    Candidates({irs::DictMember::Strings}, All(Like("%007%"), Like("%77")));
  irs::Optimize(filter, {.scored = false, .fuse_acceptor_intersections = true});
  const auto& condition =
    irs::utils::downCast<irs::Candidates>(*filter).options().condition;
  EXPECT_EQ(irs::Type<irs::AutomatonFilter>::id(), condition->type());
  EXPECT_EQ((Docs{77, 2077}), Prepared(*filter, {}));
  EXPECT_EQ(kRows, Prepared(*filter, {.rows_to_check = 100}).size());
}

TEST_F(CandidatesLimitTest, WorkersThatCheckRowsWaitForOneReader) {
  EXPECT_EQ(Holding("77"), Found(Like("%77%"), {.workers = 1}));
  EXPECT_EQ(kRows, Found(Like("%77%"), {.workers = 64}).size());
}

TEST_F(CandidatesLimitTest, TheConditionsOfABooleanAddUp) {
  const auto pattern = [] { return Like("%0077%"); };
  const auto range = [] { return Between("v0200", "v0419"); };
  EXPECT_EQ(398, Found(Any(pattern(), range()), {}).size());
  const irs::PrepareContext ctx{.workers = 10};
  EXPECT_EQ(Holding("0077"), Found(pattern(), ctx));
  EXPECT_EQ(396, Found(range(), ctx).size());
  EXPECT_EQ(kRows, Found(Any(pattern(), range()), ctx).size());
}

TEST_F(CandidatesLimitTest, RequiredClausesLeaveFewerRowsToCheck) {
  const auto rows = [&](irs::Filter::ptr filter) {
    return Prepared(*Optimized(std::move(filter)), {});
  };
  const auto pattern = [&] {
    return Candidates({irs::DictMember::Strings}, Like("%0077%"));
  };
  const auto both = [](const Docs& lhs, const Docs& rhs) {
    Docs found;
    absl::c_set_intersection(lhs, rhs, std::back_inserter(found));
    return found;
  };
  const Docs few{5, 6, 7};
  EXPECT_EQ(few, rows(All(Term(kNick, "few"), pattern())));
  EXPECT_EQ(few, rows(All(Prefix(kNick, "fe"), pattern())));
  const auto many = Holding("many", kNickKeys);
  EXPECT_EQ(both(many, Holding("0077")),
            rows(All(Term(kNick, "many"), pattern())));
  EXPECT_EQ(Docs{}, rows(All(Term(kNick, "none"), pattern())));
  auto any = Holding("0077");
  any.insert(any.begin(), few.begin(), few.end());
  EXPECT_EQ(any, rows(Any(Term(kNick, "few"), pattern())));
}

TEST_F(EveryPathTest, AWordIsFoundInAnyStringOfTheDocument) {
  for (const auto* word :
       {"apple", "melon", "apricot", "quick", "fox", "plum", "none"}) {
    SCOPED_TRACE(word);
    EXPECT_EQ(Where([&](const Document& row) { return Holds(row, word); }),
              Matches(Term(kEveryPath, word, kElements)));
  }
}

TEST_F(EveryPathTest, OnlyThePathsBelowAreSearched) {
  const auto below_user = [](const Text& text) {
    return !text.keys.empty() && text.keys.front() == "user";
  };
  for (const auto* word : {"apple", "melon", "plum"}) {
    SCOPED_TRACE(word);
    EXPECT_EQ(WhereAnyText([&](const Text& text) {
                return below_user(text) &&
                       absl::c_linear_search(WordsOf(text), word);
              }),
              Matches(Term(EveryPathBelow({"user"}), word, kElements)));
  }
  EXPECT_EQ((std::vector<Docs>{{}, {}, {}}),
            Matches(Term(EveryPathBelow({"use"}), "melon", kElements)));
}

TEST_F(EveryPathTest, PatternsRangesAndFuzzyWordsLookIntoEveryString) {
  EXPECT_EQ(
    WhereAnyWord([](std::string_view word) { return word.starts_with("ap"); }),
    Matches(Prefix(kEveryPath, "ap", kElements)));
  auto prefixes = Over<irs::ByPrefixes>(kEveryPath, kElements);
  prefixes->mutable_options()->SetPrefixes(
    {irs::bstring{Bytes("ap")}, irs::bstring{Bytes("pl")}});
  EXPECT_EQ(WhereAnyWord([](std::string_view word) {
              return word.starts_with("ap") || word.starts_with("pl");
            }),
            Matches(std::move(prefixes)));
  EXPECT_EQ(WhereAnyWord([](std::string_view word) { return word >= "m"; }),
            Matches(AtLeast(kEveryPath, "m", kElements)));
  EXPECT_EQ(WhereAnyWord([](std::string_view word) { return word <= "apple"; }),
            Matches(AtMost(kEveryPath, "apple", kElements)));
  EXPECT_EQ(
    WhereAnyWord(
      [](std::string_view word) { return absl::StrContains(word, "pl"); }),
    Matches(irs::CreateByWildcard(kEveryPath, kElements, Bytes("%pl%"))));
  EXPECT_EQ(
    WhereAnyWord(
      [](std::string_view word) { return word == "apple" || word == "aple"; }),
    Matches(irs::CreateByRegexp(kEveryPath, kElements, Bytes("ap+le"))));
  EXPECT_EQ(WhereAnyWord([](std::string_view word) {
              return word == "apple" || word == "aple";
            }),
            Matches(Fuzzy(kEveryPath, "aple", kElements)));
}

TEST_F(EveryPathTest, WordsMeetAcrossStringsAndAPhraseStaysInOne) {
  EXPECT_EQ(Where([](const Document& row) {
              return Holds(row, "quick") && Holds(row, "brown");
            }),
            Matches(All(Term(kEveryPath, "quick", kElements),
                        Term(kEveryPath, "brown", kElements))));
  const auto in_one_string = WhereAnyText([](const Text& text) {
    return absl::StrContains(text.value, "quick brown");
  });
  EXPECT_EQ((std::vector<Docs>{{}, {0}, {}}), in_one_string);
  auto phrase = Over<irs::ByPhrase>(kEveryPath, kElements);
  phrase->mutable_options()->push_back<irs::ByTermOptions>().term =
    Bytes("quick");
  phrase->mutable_options()->push_back<irs::ByTermOptions>().term =
    Bytes("brown");
  for (const auto& segment : Segments()) {
    EXPECT_EQ(Term(kName, "quick")->Prefetch(segment, false),
              phrase->Prefetch(segment, false));
  }
  EXPECT_EQ(in_one_string, Matches(std::move(phrase)));
  auto ngrams = Over<irs::ByNGramSimilarity>(kEveryPath, kElements);
  ngrams->mutable_options()->ngrams = {irs::bstring{Bytes("quick")},
                                       irs::bstring{Bytes("brown")}};
  EXPECT_EQ(in_one_string, Matches(std::move(ngrams)));
}

TEST_F(EveryPathTest, ClausesOfABooleanCombineWholeRows) {
  using enum irs::Occur;
  const std::vector<std::string_view> words{"apple", "melon", "quick", "fox"};
  for (size_t min_match = 1; min_match <= 3; ++min_match) {
    SCOPED_TRACE(min_match);
    auto filter = std::make_unique<irs::BooleanFilter>();
    for (const auto word : words) {
      filter->Add(Term(kEveryPath, word, kElements), Should);
    }
    filter->SetMinShouldMatch(min_match);
    EXPECT_EQ(Where([&](const Document& row) {
                return min_match <=
                       static_cast<size_t>(absl::c_count_if(
                         words, [&](auto word) { return Holds(row, word); }));
              }),
              Matches(std::move(filter)));
  }
  const auto without = [](std::string_view required,
                          irs::Filter::ptr excluded) {
    auto filter = std::make_unique<irs::BooleanFilter>();
    filter->Add(Term(kEveryPath, required, kElements), Must);
    filter->Add(std::move(excluded), MustNot);
    return filter;
  };
  EXPECT_EQ(Where([](const Document& row) {
              return Holds(row, "apple") && !Holds(row, "melon");
            }),
            Matches(without("apple", Term(kEveryPath, "melon", kElements))));
  EXPECT_EQ(Where([](const Document& row) {
              return Holds(row, "melon") && !Holds(row, "apple") &&
                     !Holds(row, "apricot");
            }),
            Matches(without("melon", Prefix(kEveryPath, "ap", kElements))));
  EXPECT_EQ(
    Where([](const Document& row) {
      return Holds(row, "apple") && absl::c_any_of(row, [](const Text& text) {
               return text.keys == kNickKeys;
             });
    }),
    Matches(All(Term(kEveryPath, "apple", kElements), AtLeast(kNick, "a"))));
}

TEST_F(EveryPathTest, EachPathAddsItsScore) {
  const irs::BM25 frequency{irs::BM25::K(), 0};
  const auto scores = Scores(Term(kEveryPath, "apple", kElements), frequency);
  const auto one = scores[1].at(4);
  EXPECT_LT(0, one);
  EXPECT_EQ((std::map<irs::doc_id_t, irs::score_t>{{0, one}, {1, one}}),
            scores[0]);
  ASSERT_EQ(2, scores[1].size());
  EXPECT_FLOAT_EQ(3 * one, scores[1].at(3));
  EXPECT_TRUE(scores[2].empty());
  const auto both = Scores(Any(Term(kEveryPath, "apple", kElements),
                               Term(kEveryPath, "melon", kElements)),
                           frequency);
  EXPECT_FLOAT_EQ(one, both[0].at(0));
  EXPECT_FLOAT_EQ(one + both[0].at(2), both[0].at(1));
  EXPECT_FLOAT_EQ(3 * one, both[1].at(3));
}

TEST_F(EveryPathTest, AConstantScoreCountsOnce) {
  const auto& constant = irs::ForceConstScore();
  for (auto* make : {+[] { return Term(kEveryPath, "apple", kElements); },
                     +[] { return Prefix(kEveryPath, "appl", kElements); }}) {
    const auto scores = Scores(make(), constant);
    EXPECT_EQ((std::map<irs::doc_id_t, irs::score_t>{{0, 1}, {1, 1}}),
              scores[0]);
    EXPECT_EQ((std::map<irs::doc_id_t, irs::score_t>{{3, 1}, {4, 1}}),
              scores[1]);
  }
}

TEST_F(EveryPathTest, TheStatisticsOfAWordCoverEveryPath) {
  const irs::BM25 frequency{irs::BM25::K(), 0};
  const auto filter = Term(kEveryPath, "apple", kElements);
  const tests::PreparedFilter prepared{*filter, Segments().Segments(),
                                       &frequency};
  irs::explain::StatsIndex stats;
  filter->ExplainStats(prepared.Collector(), stats);
  ASSERT_EQ(1, stats.size());
  const auto& slot = stats.begin()->second;
  EXPECT_EQ(kEveryPath, slot.field);
  uint64_t strings = 0;
  uint64_t apples = 0;
  for (const auto& documents : Documents()) {
    for (const auto& document : documents) {
      std::set<std::pair<Keys, bool>> places;
      for (const auto& text : document) {
        places.emplace(text.keys, text.element);
        apples += text.value == "apple";
      }
      strings += places.size();
    }
  }
  EXPECT_EQ(strings, slot.docs_with_field);
  ASSERT_EQ(1, slot.terms.size());
  EXPECT_EQ(apples, slot.terms.front().docs_with_term);
  EXPECT_EQ(apples, slot.terms.front().total_term_freq);
}

TEST_F(EveryPathTest, EveryPathNamesItsWords) {
  const auto word = Term(kEveryPath, "apple", kElements);
  const auto words = All(Term(kEveryPath, "apple", kElements),
                         Term(kEveryPath, "melon", kElements));
  for (const auto& segment : Segments()) {
    irs::explain::TermNames names;
    word->ExplainTerms(segment, names);
    irs::explain::TermNames both;
    words->ExplainTerms(segment, both);
    irs::VisitReaders(
      segment, kEveryPath, kElements, [&](const irs::TermReader& reader) {
        const auto terms = reader.iterator();
        for (const auto* term : {"apple", "melon"}) {
          if (!terms->seek(Bytes(term))) {
            continue;
          }
          const auto* named =
            both.Find(reader, terms->cookie(), terms->positions());
          ASSERT_NE(nullptr, named);
          EXPECT_EQ(Bytes(term), *named);
          EXPECT_EQ(
            term == std::string_view{"apple"},
            nullptr != names.Find(reader, terms->cookie(), terms->positions()));
        }
      });
  }
}

TEST(PathFilterRulesTest, CandidatesDifferByKindsAndCondition) {
  using enum irs::DictMember;
  const auto filter = Candidates({Strings}, Term(kName, "a"));
  EXPECT_TRUE(*filter == *Candidates({Strings}, Term(kName, "a")));
  EXPECT_FALSE(*filter == *Candidates({Numbers}, Term(kName, "a")));
  EXPECT_FALSE(*filter == *Candidates({Strings}, Term(kName, "b")));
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
  EXPECT_EQ(1, required_with(Any(Term(kName, "a"), Equals(kName, 7)), kName));
  EXPECT_EQ(
    2, required_with(Any(Term(kName, "a"), Term(kName, "b"), Term(kNick, "c")),
                     kName));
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

TEST(PathFilterRulesTest, AConditionOnTheValuesOfAPathImpliesThePathsAboveIt) {
  const auto conditions = [] {
    std::vector<irs::Filter::ptr> filters;
    filters.emplace_back(AtLeast(kName, "a"));
    auto numbers = Over<irs::ByGranularRange>(kName, kNumbers);
    irs::SetGranularNumericTerm(numbers->mutable_options()->range.min, 7.);
    numbers->mutable_options()->range.min_type = irs::BoundType::Inclusive;
    filters.emplace_back(std::move(numbers));
    filters.emplace_back(irs::CreateByWildcard(kName, kStrings, Bytes("%a%")));
    filters.emplace_back(irs::CreateByRegexp(kName, kStrings, Bytes("a|b")));
    filters.emplace_back(Fuzzy(kName, "apple"));
    auto ngrams = Over<irs::ByNGramSimilarity>(kName);
    ngrams->mutable_options()->ngrams = {irs::bstring{Bytes("ap")},
                                         irs::bstring{Bytes("pp")}};
    filters.emplace_back(std::move(ngrams));
    filters.emplace_back(
      Candidates({irs::DictMember::Strings}, Term(kNick, "a")));
    return filters;
  };
  const auto check = [&](irs::Occur occur, irs::DictRef rows) {
    const auto keeps = [&](irs::Filter::ptr condition,
                           const irs::FieldRef& field) {
      auto root = std::make_unique<irs::BooleanFilter>();
      root->Add(std::move(condition), irs::Occur::Must);
      root->Add(Term(kNick, "x"), irs::Occur::MustNot);
      root->Add(irs::TermClause{.field = field, .dict = rows}, occur);
      return Clauses(*Optimized(std::move(root)), occur) == 2;
    };
    for (size_t i = 0; i != conditions().size(); ++i) {
      SCOPED_TRACE(i);
      EXPECT_FALSE(keeps(std::move(conditions()[i]), kName));
      EXPECT_FALSE(keeps(std::move(conditions()[i]), Path({"user"})));
      EXPECT_TRUE(keeps(std::move(conditions()[i]), kNick));
    }
  };
  check(irs::Occur::Must, irs::JsonLayout::kPresent);
  check(irs::Occur::MustNot, irs::JsonLayout::kNulls);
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

TEST(PathFilterRulesTest, AConditionOnOneValueBecomesItsTerm) {
  const irs::BM25 scorer;
  const auto check = [&](auto filter) {
    filter->SetBoost(2.F);
    filter->SetScorer(&scorer);
    const auto dict = filter->dict();
    const auto optimized = Optimized(std::move(filter));
    ASSERT_EQ(irs::Type<irs::ByTerm>::id(), optimized->type());
    const auto& term = irs::utils::downCast<irs::ByTerm>(*optimized);
    EXPECT_EQ(kName, term.field());
    EXPECT_EQ(dict, term.dict());
    EXPECT_EQ(irs::bstring{Bytes("a")}, term.options().term);
    EXPECT_EQ(2.F, term.GetBoost());
    EXPECT_EQ(&scorer, term.GetScorer());
  };
  const auto both_bounds = [](auto filter) {
    auto& range = filter->mutable_options()->range;
    range.min = Bytes("a");
    range.min_type = irs::BoundType::Inclusive;
    range.max = Bytes("a");
    range.max_type = irs::BoundType::Inclusive;
    return filter;
  };
  check(both_bounds(Over<irs::ByRange>(kName)));
  check(both_bounds(Over<irs::ByGranularRange>(kName, kNumbers)));
  auto ngrams = Over<irs::ByNGramSimilarity>(kName, kElements);
  ngrams->mutable_options()->ngrams = {irs::bstring{Bytes("a")}};
  check(std::move(ngrams));

  const auto met = Optimized(All(AtLeast(kName, "a"), AtMost(kName, "a")));
  ASSERT_EQ(irs::Type<irs::ByTerm>::id(), met->type());
  const auto& term = irs::utils::downCast<irs::ByTerm>(*met);
  EXPECT_EQ(kName, term.field());
  EXPECT_EQ(kStrings, term.dict());
  EXPECT_EQ(irs::bstring{Bytes("a")}, term.options().term);
}

TEST(PathFilterRulesTest, APatternKeepsItsFieldAndScore) {
  const irs::BM25 scorer;
  const auto check = [&](auto filter, irs::PatternKind kind) {
    filter->mutable_options()->merge = irs::ScoreMergeType::Sum;
    filter->SetBoost(2.F);
    filter->SetScorer(&scorer);
    const auto optimized = Optimized(std::move(filter));
    ASSERT_EQ(irs::Type<irs::AutomatonFilter>::id(), optimized->type());
    const auto& pattern =
      irs::utils::downCast<irs::AutomatonFilter>(*optimized);
    EXPECT_EQ(kName, pattern.field());
    EXPECT_EQ(kElements, pattern.dict());
    EXPECT_EQ(kind, pattern.options().kind);
    EXPECT_EQ(irs::ScoreMergeType::Sum, pattern.options().merge);
    EXPECT_EQ(2.F, pattern.GetBoost());
    EXPECT_EQ(&scorer, pattern.GetScorer());
  };
  auto like = Over<irs::ByWildcard>(kName, kElements);
  like->mutable_options()->term = Bytes("%a%");
  check(std::move(like), irs::PatternKind::Wildcard);
  auto regexp = Over<irs::ByRegexp>(kName, kElements);
  regexp->mutable_options()->pattern = Bytes("a.*b");
  regexp->mutable_options()->bytes = true;
  check(std::move(regexp), irs::PatternKind::RegexpPerlBytes);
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
