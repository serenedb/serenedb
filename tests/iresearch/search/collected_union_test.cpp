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

#include <algorithm>
#include <atomic>
#include <bit>
#include <iresearch/index/doc_removal.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/index/iterators.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/search/count/make.hpp>
#include <iresearch/search/detail/column_collector.hpp>
#include <iresearch/search/docs/make.hpp>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/filters/prefix_filter.hpp>
#include <iresearch/search/filters/range_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/filters/wildcard_filter.hpp>
#include <iresearch/search/hits/make.hpp>
#include <iresearch/search/queries/boolean_query.hpp>
#include <iresearch/search/queries/docs_mask_query.hpp>
#include <iresearch/search/queries/multiterm_query.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/search/top/make.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/string.hpp>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "filter_test_case_base.hpp"
#include "index_dir.hpp"
#include "tests_shared.hpp"

namespace {

using irs::doc_id_t;
using Docs = std::vector<doc_id_t>;

constexpr irs::field_id kField = 3;
constexpr irs::field_id kOther = 4;
constexpr irs::DictRef kStrings = irs::StringLayout::kStrings;
constexpr doc_id_t kRows = 20000;
constexpr doc_id_t kWindow = irs::detail::kWindowDocs;
constexpr doc_id_t kSpans[]{0, kWindow, 2 * kWindow};
const irs::PrepareContext kShared{.workers = 8};

std::string Padded(std::string_view head, doc_id_t value) {
  return absl::StrCat(head, absl::Dec(value, absl::kZeroPad4));
}

std::vector<std::string> WordsOf(doc_id_t row) {
  std::vector<std::string> words{Padded("w", row * 7919 % 5000)};
  if (row % 3 == 0) {
    words.emplace_back(Padded("x", row % 4000));
  }
  if (row % 2 == 0) {
    words.emplace_back(Padded("y", row / 2 % 80));
  }
  return words;
}

std::vector<std::string> OtherWordsOf(doc_id_t row) {
  if (row % 5 != 0) {
    return {};
  }
  return {Padded("z", row / 5 % 3000)};
}

irs::bytes_view Bytes(std::string_view text) noexcept {
  return irs::ViewCast<irs::byte_type>(text);
}

irs::Filter::ptr Prefix(std::string_view prefix, irs::field_id field = kField) {
  auto filter = std::make_unique<irs::ByPrefix>();
  *filter->mutable_field_id() = field;
  filter->mutable_options()->term = Bytes(prefix);
  return filter;
}

irs::Filter::ptr Term(std::string_view term, irs::field_id field = kField) {
  auto filter = std::make_unique<irs::ByTerm>();
  *filter->mutable_field_id() = field;
  filter->mutable_options()->term = Bytes(term);
  return filter;
}

irs::Filter::ptr Between(std::string_view min, std::string_view max) {
  auto filter = std::make_unique<irs::ByRange>();
  *filter->mutable_field_id() = kField;
  auto& range = filter->mutable_options()->range;
  range.min = Bytes(min);
  range.max = Bytes(max);
  range.min_type = irs::BoundType::Inclusive;
  range.max_type = irs::BoundType::Exclusive;
  return filter;
}

irs::Filter::ptr Like(std::string_view pattern) {
  irs::Filter::ptr filter =
    irs::CreateByWildcard({.id = kField}, kStrings, Bytes(pattern));
  irs::Optimize(filter, {.scored = false});
  return filter;
}

template<typename Accept>
Docs RowsWith(Accept&& accepts) {
  Docs rows;
  for (doc_id_t row = 0; row != kRows; ++row) {
    if (absl::c_any_of(WordsOf(row), accepts)) {
      rows.emplace_back(row);
    }
  }
  return rows;
}

Docs RowsStarting(std::string_view prefix) {
  return RowsWith(
    [&](std::string_view word) { return absl::StartsWith(word, prefix); });
}

const irs::detail::BitsetStorage* Collected(const irs::QueryBuilder& query) {
  const auto* const terms = dynamic_cast<const irs::MultiTermQuery*>(&query);
  return terms ? terms->Docs() : nullptr;
}

Docs Unit(const irs::QueryBuilder& query, doc_id_t span, doc_id_t begin,
          doc_id_t end) {
  constexpr doc_id_t kCapacity = 2048;
  const auto root = irs::docs::MakeRoot(query, {.span = span});
  Docs out(kCapacity + irs::doc_limits::kDocsSlack);
  Docs found;
  for (auto min = begin; min < end; min += kCapacity) {
    const auto max = std::min(min + kCapacity, end);
    const auto n = root->Run(min, max, out.data());
    found.insert(found.end(), out.begin(), out.begin() + n);
  }
  return found;
}

void ExpectRows(const irs::QueryBuilder& query, const Docs& expected) {
  {
    const auto node = query.PlanLead({});
    ASSERT_NE(nullptr, node);
    Docs found;
    for (auto doc = node->Next(); !irs::doc_limits::eof(doc);
         doc = node->Next()) {
      found.emplace_back(doc);
    }
    EXPECT_EQ(expected, found);
  }
  {
    const auto node = query.PlanLead({});
    for (doc_id_t target = 0; target < kRows; target += 37) {
      const auto at = absl::c_lower_bound(expected, target);
      ASSERT_EQ(at == expected.end() ? irs::doc_limits::kEOF : *at,
                node->Seek(target));
    }
  }
  if (const auto node = query.PlanProbe({}, kRows)) {
    for (doc_id_t doc = 0; doc != kRows; ++doc) {
      ASSERT_EQ(absl::c_binary_search(expected, doc), node->Probe(doc) == doc)
        << doc;
    }
  }
  if (const auto node = query.PlanFill({}, irs::ScoreMergeType::Noop)) {
    Docs found;
    for (doc_id_t min = 0; min < kRows; min += kWindow) {
      uint64_t mask[kWindow / 64]{};
      node->FillOr(min, std::min(min + kWindow, kRows), mask);
      for (doc_id_t i = 0; i != kWindow; ++i) {
        if (irs::CheckBit(mask[i / 64], i % 64)) {
          found.emplace_back(min + i);
        }
      }
    }
    EXPECT_EQ(expected, found);
  }
  for (const auto span : kSpans) {
    SCOPED_TRACE(absl::StrCat("span ", span));
    const auto step = span == 0 ? kRows : span;
    Docs found;
    uint64_t count = 0;
    for (doc_id_t begin = 0; begin < kRows; begin += step) {
      const auto end = std::min(begin + step, kRows);
      const auto rows = Unit(query, span, begin, end);
      found.insert(found.end(), rows.begin(), rows.end());
      const auto root =
        irs::count::MakeRoot(query, {.span = span, .partial = span != 0});
      count += root->Run(begin, end);
      count += root->Finish();
    }
    EXPECT_EQ(expected, found);
    EXPECT_EQ(expected.size(), count);
  }
}

void ExpectNoScores(const irs::QueryBuilder& query, const Docs& expected) {
  const irs::BM25 scorer;
  irs::ColumnArgsFetcher fetcher;
  for (const auto span : kSpans) {
    SCOPED_TRACE(absl::StrCat("span ", span));
    constexpr doc_id_t kCapacity = 2048;
    const auto step = span == 0 ? kRows : span;
    Docs docs(kCapacity + irs::doc_limits::kDocsSlack);
    std::vector<irs::score_t> scores(docs.size());
    Docs found;
    for (doc_id_t begin = 0; begin < kRows; begin += step) {
      const auto end = std::min(begin + step, kRows);
      const auto root = irs::hits::MakeRoot(
        query, {.scorer = scorer, .fetcher = fetcher, .span = span});
      ASSERT_NE(nullptr, root);
      for (auto min = begin; min < end; min += kCapacity) {
        absl::c_fill(scores, 1);
        const auto n = root->Run(min, std::min(min + kCapacity, end),
                                 docs.data(), scores.data());
        found.insert(found.end(), docs.begin(), docs.begin() + n);
        EXPECT_EQ(n, absl::c_count(std::span{scores}.first(n), 0));
      }
    }
    EXPECT_EQ(expected, found);
  }
  for (const bool prune : {false, true}) {
    SCOPED_TRACE(absl::StrCat("prune ", prune));
    constexpr uint32_t kTop = 10;
    std::vector<irs::ScoreDoc> hits(kTop);
    std::atomic<irs::score_t> threshold{
      std::numeric_limits<irs::score_t>::lowest()};
    irs::LoserScoreCollector collector{threshold, hits};
    collector.SetSegment(0);
    const auto root = irs::top::MakeRoot(query, {.scorer = scorer,
                                                 .fetcher = fetcher,
                                                 .prune = prune,
                                                 .bounds = prune,
                                                 .k = kTop});
    ASSERT_NE(nullptr, root);
    root->Run(irs::doc_limits::kMin, irs::doc_limits::kEOF, collector);
    ASSERT_EQ(kTop, collector.AcceptedCount());
    Docs found;
    for (const auto& hit : hits) {
      EXPECT_EQ(0, hit.score);
      EXPECT_TRUE(absl::c_binary_search(expected, hit.doc));
      found.emplace_back(hit.doc);
    }
    absl::c_sort(found);
    EXPECT_EQ(found.end(), absl::c_adjacent_find(found));
    if (!prune) {
      EXPECT_EQ(expected.size(), collector.TotalMatches());
    }
  }
}

class CollectedUnionTest : public ::testing::Test {
 protected:
  void SetUp() final {
    auto session = _dir.Session();
    constexpr doc_id_t kBatch = 1000;
    for (doc_id_t first = 0; first != kRows; first += kBatch) {
      auto rows = session.Insert(kBatch);
      ASSERT_EQ(first, rows.DocId());
      const auto insert = [&](irs::field_id field, auto&& words_of) {
        return rows.WithField(
          field, kStrings, irs::IndexFeatures::None,
          [&](irs::FieldInverter& inverter) {
            return inverter.InvertKeywords([&](auto&& emit) {
              for (auto row = first; row != first + kBatch; ++row) {
                for (const auto& word : words_of(row)) {
                  emit(duckdb::string_t{word}, row);
                }
              }
            });
          });
      };
      ASSERT_TRUE(insert(kField, WordsOf));
      ASSERT_TRUE(insert(kOther, OtherWordsOf));
    }
    _dir.Commit(session);
    _reader = _dir.Read();
    ASSERT_EQ(1, _reader.size());
  }

  const irs::SegmentView& Segment() const noexcept { return _reader[0]; }

  irs::QueryBuilder::ptr Prepare(const irs::Filter& filter,
                                 const irs::PrepareContext& ctx) const {
    return irs::PrepareMasked(filter, Segment(), ctx);
  }

  void Check(const irs::Filter& filter, const Docs& expected) const {
    for (const auto& ctx : {irs::PrepareContext{}, kShared}) {
      SCOPED_TRACE(absl::StrCat("workers ", ctx.workers));
      const auto query = Prepare(filter, ctx);
      if (irs::QueryBuilder::IsEmpty(*query)) {
        EXPECT_TRUE(expected.empty());
        continue;
      }
      ExpectRows(*query, expected);
    }
  }

  void RemoveRows(const Docs& rows) {
    irs::DocRemovalBuilder builder;
    for (const auto row : rows) {
      builder.Add(0, row);
    }
    _dir.Remove(*std::move(builder).Finish(_reader));
    _reader = _dir.Read();
    ASSERT_EQ(1, _reader.size());
    ASSERT_EQ(kRows - rows.size(), _reader.LiveDocs());
  }

 private:
  tests::IndexDir _dir{TestEnv::MemoryRoot()};
  tests::Reader _reader;
};

struct Clause {
  irs::Filter::ptr filter;
  irs::Occur occur;
};

irs::Filter::ptr Boolean(std::vector<Clause> clauses, size_t min_match = 0) {
  auto root = std::make_unique<irs::BooleanFilter>();
  for (auto& [filter, occur] : clauses) {
    root->Add(std::move(filter), occur);
  }
  root->SetMinShouldMatch(min_match);
  return root;
}

template<typename... Clauses>
irs::Filter::ptr BooleanOf(size_t min_match, Clauses&&... clauses) {
  std::vector<Clause> all;
  (all.push_back(std::forward<Clauses>(clauses)), ...);
  return Boolean(std::move(all), min_match);
}

}  // namespace

TEST(CollectedUnionSizeTest, AFewRowsOfALargeSegmentAreReadFromTheirTerms) {
  constexpr doc_id_t kStep = 100000;
  constexpr doc_id_t kTerms = 64;
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  std::vector<std::string> words;
  Docs expected;
  for (doc_id_t i = 0; i != kTerms; ++i) {
    words.emplace_back(Padded("w", i));
    expected.emplace_back(i * kStep);
  }
  auto session = dir.Session();
  {
    auto rows = session.Insert(kTerms * kStep);
    ASSERT_TRUE(
      rows.WithField(kField, kStrings, irs::IndexFeatures::None,
                     [&](irs::FieldInverter& inverter) {
                       return inverter.InvertKeywords([&](auto&& emit) {
                         for (doc_id_t i = 0; i != kTerms; ++i) {
                           emit(duckdb::string_t{words[i]}, expected[i]);
                         }
                       });
                     }));
  }
  dir.Commit(session);
  const auto reader = dir.Read();
  ASSERT_EQ(1, reader.size());
  const auto query = irs::PrepareMasked(*Prefix("w"), reader[0], kShared);
  EXPECT_EQ(nullptr, Collected(*query));
  const auto node = query->PlanLead({});
  Docs found;
  for (auto doc = node->Next(); !irs::doc_limits::eof(doc);
       doc = node->Next()) {
    found.emplace_back(doc);
  }
  EXPECT_EQ(expected, found);
}

TEST_F(CollectedUnionTest, WorkersShareTheRowsOfAUnionOfRareTerms) {
  const struct {
    std::string_view name;
    irs::Filter::ptr filter;
    Docs rows;
  } unions[]{
    {"every w", Prefix("w"), RowsStarting("w")},
    {"every x", Prefix("x"), RowsStarting("x")},
    {"a hundred terms", Prefix("w00"), RowsStarting("w00")},
    {"every term", Prefix(""), RowsStarting("")},
    {"a pattern", Like("%77%"), RowsWith([](std::string_view word) {
       return absl::StrContains(word, "77");
     })},
    {"a range", Between("w1", "w3"), RowsWith([](std::string_view word) {
       return "w1" <= word && word < "w3";
     })},
  };
  for (const auto& [name, filter, rows] : unions) {
    SCOPED_TRACE(name);
    const auto shared = Prepare(*filter, kShared);
    const auto* const docs = Collected(*shared);
    ASSERT_NE(nullptr, docs);
    EXPECT_TRUE(docs->Owned());
    EXPECT_EQ(irs::QueryKind::CollectedTerms, shared->Kind());
    EXPECT_EQ(rows.size(), shared->EstimateMin());
    EXPECT_EQ(rows.size(), shared->EstimateMax());
    EXPECT_EQ(rows.size(), shared->EstimateMatches());
    const auto own = Prepare(*filter, {});
    EXPECT_EQ(nullptr, Collected(*own));
    EXPECT_EQ(own->Postings(), shared->Postings());
    EXPECT_EQ(own->Leaves(), shared->Leaves());
    Check(*filter, rows);
  }
}

TEST_F(CollectedUnionTest, WorkersShareTheRowsOfAListOfTerms) {
  constexpr doc_id_t kListed = 60;
  const auto listed = [](std::string_view word, std::string_view head) {
    return Padded(head, 0) <= word && word < Padded(head, kListed);
  };
  const auto list = [&](auto&&... terms) {
    std::vector<Clause> clauses;
    for (doc_id_t value = 0; value != kListed; ++value) {
      (clauses.push_back(
         {Term(Padded(terms.first, value), terms.second), irs::Occur::Should}),
       ...);
    }
    return clauses;
  };
  const auto rows_with = [&](auto&& accepts) {
    Docs rows;
    for (doc_id_t row = 0; row != kRows; ++row) {
      if (accepts(row)) {
        rows.emplace_back(row);
      }
    }
    return rows;
  };
  const auto one_field = rows_with([&](doc_id_t row) {
    return absl::c_any_of(WordsOf(row), [&](std::string_view word) {
      return listed(word, "w") || listed(word, "x");
    });
  });
  const auto two_fields = rows_with([&](doc_id_t row) {
    return absl::c_any_of(
             WordsOf(row),
             [&](std::string_view word) { return listed(word, "w"); }) ||
           absl::c_any_of(OtherWordsOf(row), [&](std::string_view word) {
             return listed(word, "z");
           });
  });
  Docs removed;
  const auto check = [&] {
    const auto left = [&](Docs rows) {
      std::erase_if(rows, [&](doc_id_t row) {
        return absl::c_binary_search(removed, row);
      });
      return rows;
    };
    const struct {
      std::string_view name;
      irs::Filter::ptr filter;
      Docs rows;
    } lists[]{
      {"one field",
       Boolean(list(std::pair{"w", kField}, std::pair{"x", kField}), 1),
       left(one_field)},
      {"two fields",
       Boolean(list(std::pair{"w", kField}, std::pair{"z", kOther}), 1),
       left(two_fields)},
    };
    for (const auto& [name, filter, rows] : lists) {
      SCOPED_TRACE(name);
      if (removed.empty()) {
        const auto shared = Prepare(*filter, kShared);
        ASSERT_NE(nullptr, Collected(*shared));
        EXPECT_EQ(rows.size(), shared->EstimateMatches());
        const auto own = Prepare(*filter, {});
        EXPECT_EQ(nullptr, Collected(*own));
        EXPECT_EQ(own->Postings(), shared->Postings());
        EXPECT_EQ(own->Leaves(), shared->Leaves());
        EXPECT_EQ(nullptr, Collected(*Prepare(
                             *filter, {.workers = 8, .needs_terms = true})));
      }
      Check(*filter, rows);
    }
  };
  check();
  for (doc_id_t row = 0; row < kRows; row += 3) {
    removed.emplace_back(row);
  }
  RemoveRows(removed);
  check();

  auto twice = list(std::pair{"w", kField}, std::pair{"z", kOther});
  EXPECT_EQ(nullptr,
            Collected(*Prepare(*Boolean(std::move(twice), 2), kShared)));
}

TEST_F(CollectedUnionTest, PartsOfAUnionShareOneSetOfRows) {
  using enum irs::Occur;
  constexpr doc_id_t kFew = 30;
  constexpr doc_id_t kListed = 70;
  const auto union_of = [](doc_id_t listed, auto&&... clauses) {
    std::vector<Clause> all;
    (all.push_back(std::forward<decltype(clauses)>(clauses)), ...);
    for (doc_id_t value = 0; value != listed; ++value) {
      all.push_back({Term(Padded("z", value), kOther), Should});
    }
    return Boolean(std::move(all), 1);
  };
  const auto rows_with = [](auto&& accepts) {
    Docs rows;
    for (doc_id_t row = 0; row != kRows; ++row) {
      if (accepts(row)) {
        rows.emplace_back(row);
      }
    }
    return rows;
  };
  const auto has = [](doc_id_t row, std::string_view prefix) {
    return absl::c_any_of(WordsOf(row), [&](std::string_view word) {
      return absl::StartsWith(word, prefix);
    });
  };
  const auto other_between = [](doc_id_t row, doc_id_t min, doc_id_t max) {
    return absl::c_any_of(OtherWordsOf(row), [&](std::string_view word) {
      return Padded("z", min) <= word && word < Padded("z", max);
    });
  };

  const struct {
    std::string_view name;
    irs::Filter::ptr filter;
    Docs rows;
  } joined[]{
    {"a set and a list of terms",
     union_of(kListed, Clause{Prefix("w1"), Should}),
     rows_with([&](doc_id_t row) {
       return has(row, "w1") || other_between(row, 0, kListed);
     })},
    {"two sets",
     union_of(0, Clause{Prefix("w1"), Should},
              Clause{Prefix("z1", kOther), Should}),
     rows_with([&](doc_id_t row) {
       return has(row, "w1") || other_between(row, 1000, 2000);
     })},
  };
  for (const auto& [name, filter, rows] : joined) {
    SCOPED_TRACE(name);
    const auto shared = Prepare(*filter, kShared);
    ASSERT_NE(nullptr, Collected(*shared));
    EXPECT_EQ(rows.size(), shared->EstimateMin());
    EXPECT_EQ(rows.size(), shared->EstimateMax());
    const auto own = Prepare(*filter, {});
    EXPECT_EQ(nullptr, Collected(*own));
    EXPECT_EQ(own->Postings(), shared->Postings());
    EXPECT_EQ(own->Leaves(), shared->Leaves());
    Check(*filter, rows);
  }

  const struct {
    std::string_view name;
    irs::Filter::ptr filter;
    irs::Occur occur;
    size_t terms;
    size_t parts;
    Docs rows;
  } mixed[]{
    {"a set and a few terms", union_of(kFew, Clause{Prefix("w1"), Should}),
     Should, kFew, 1, rows_with([&](doc_id_t row) {
       return has(row, "w1") || other_between(row, 0, kFew);
     })},
    {"a set, a list of terms and two words of a row",
     union_of(kListed, Clause{Prefix("w1"), Should},
              Clause{BooleanOf(0, Clause{Prefix("x"), Must},
                               Clause{Term("y0007"), Must}),
                     Should}),
     Should, 0, 2, rows_with([&](doc_id_t row) {
       return has(row, "w1") || other_between(row, 0, kListed) ||
              (has(row, "x") && has(row, "y0007"));
     })},
    {"rows outside of two sets",
     BooleanOf(0, Clause{std::make_unique<irs::All>(), Must},
               Clause{Prefix("w1"), MustNot},
               Clause{Prefix("z1", kOther), MustNot}),
     MustNot, 0, 1, rows_with([&](doc_id_t row) {
       return !has(row, "w1") && !other_between(row, 1000, 2000);
     })},
  };
  for (const auto& [name, filter, occur, terms, parts, rows] : mixed) {
    SCOPED_TRACE(name);
    const auto shared = Prepare(*filter, kShared);
    ASSERT_EQ(irs::QueryKind::Boolean, shared->Kind());
    const auto& boolean = irs::utils::downCast<irs::BooleanQuery>(*shared);
    EXPECT_EQ(terms, boolean.Terms(occur).size());
    EXPECT_EQ(parts, boolean.Queries(occur).size());
    Check(*filter, rows);
  }

  Docs removed;
  for (doc_id_t row = 0; row < kRows; row += 7) {
    removed.emplace_back(row);
  }
  RemoveRows(removed);
  const auto check_left = [&](std::string_view name, const irs::Filter& filter,
                              Docs rows) {
    SCOPED_TRACE(absl::StrCat(name, " without the removed rows"));
    std::erase_if(rows, [](doc_id_t row) { return row % 7 == 0; });
    Check(filter, rows);
  };
  for (const auto& [name, filter, rows] : joined) {
    check_left(name, *filter, rows);
  }
  for (const auto& part : mixed) {
    check_left(part.name, *part.filter, part.rows);
  }
}

TEST_F(CollectedUnionTest, ScoredRootsGiveAnUnscoredUnionNoScore) {
  using enum irs::Occur;
  std::vector<Clause> terms;
  for (doc_id_t value = 1000; value != 1200; ++value) {
    terms.push_back({Term(Padded("w", value)), Should});
  }
  const struct {
    std::string_view name;
    irs::Filter::ptr filter;
    Docs rows;
  } roots[]{
    {"a union", Prefix("w1"), RowsStarting("w1")},
    {"the one clause with terms",
     BooleanOf(1, Clause{Term("absent"), Should}, Clause{Prefix("w1"), Should}),
     RowsStarting("w1")},
    {"a list of terms", Boolean(std::move(terms), 1),
     RowsWith([](std::string_view word) {
       return "w1000" <= word && word < "w1200";
     })},
  };
  for (const auto& [name, filter, rows] : roots) {
    SCOPED_TRACE(name);
    for (const auto& ctx : {irs::PrepareContext{}, kShared}) {
      SCOPED_TRACE(absl::StrCat("workers ", ctx.workers));
      const auto query = Prepare(*filter, ctx);
      EXPECT_EQ(ctx.workers > 1, Collected(*query) != nullptr);
      ExpectNoScores(*query, rows);
    }
  }

  Docs removed;
  for (doc_id_t row = 0; row < kRows; row += 3) {
    removed.emplace_back(row);
  }
  RemoveRows(removed);
  for (const auto& [name, filter, rows] : roots) {
    SCOPED_TRACE(absl::StrCat(name, " without the removed rows"));
    auto left = rows;
    std::erase_if(left, [](doc_id_t row) { return row % 3 == 0; });
    ExpectNoScores(*Prepare(*filter, kShared), left);
  }
}

TEST_F(CollectedUnionTest, OtherUnionsKeepTheirTerms) {
  const auto kept = [&](const irs::Filter& filter,
                        const irs::PrepareContext& ctx) {
    const auto query = Prepare(filter, ctx);
    return Collected(*query) == nullptr &&
           query->Kind() == irs::QueryKind::Terms;
  };
  EXPECT_TRUE(kept(*Prefix("w000"), kShared));
  EXPECT_TRUE(kept(*Prefix("y"), kShared));
  EXPECT_TRUE(kept(*Prefix("w"), {}));
  EXPECT_TRUE(kept(*Prefix("w"), {.workers = 8, .needs_terms = true}));
  Check(*Prefix("w000"), RowsStarting("w000"));
  Check(*Prefix("y"), RowsStarting("y"));

  const irs::BM25 scorer;
  irs::StatsArena stats{duckdb::Allocator::DefaultAllocator()};
  const auto filter = Prefix("w");
  const auto collector = filter->MakeCollector(scorer, stats, 1);
  const auto scored =
    Prepare(*filter, {.collector = collector.get(), .workers = 8});
  EXPECT_EQ(nullptr, Collected(*scored));
}

TEST_F(CollectedUnionTest, ClausesMeetAUnionsRows) {
  using enum irs::Occur;
  const auto has = [](doc_id_t row, std::string_view prefix) {
    return absl::c_any_of(WordsOf(row), [&](std::string_view word) {
      return absl::StartsWith(word, prefix);
    });
  };
  const auto rows = [&](auto&& matches) {
    Docs found;
    for (doc_id_t row = 0; row != kRows; ++row) {
      if (matches(row)) {
        found.emplace_back(row);
      }
    }
    return found;
  };
  {
    SCOPED_TRACE("two unions");
    Check(*BooleanOf(0, Clause{Prefix("w1"), Must}, Clause{Prefix("x"), Must}),
          rows([&](doc_id_t row) { return has(row, "w1") && has(row, "x"); }));
  }
  {
    SCOPED_TRACE("a union and a term");
    Check(
      *BooleanOf(0, Clause{Prefix("w1"), Must}, Clause{Term("y0007"), Must}),
      rows([&](doc_id_t row) { return has(row, "w1") && has(row, "y0007"); }));
  }
  {
    SCOPED_TRACE("a union or a term");
    Check(
      *BooleanOf(1, Clause{Prefix("x1"), Should},
                 Clause{Term("y0007"), Should}),
      rows([&](doc_id_t row) { return has(row, "x1") || has(row, "y0007"); }));
  }
  {
    SCOPED_TRACE("two of three");
    Check(
      *BooleanOf(2, Clause{Prefix("w1"), Should}, Clause{Prefix("x"), Should},
                 Clause{Term("y0007"), Should}),
      rows([&](doc_id_t row) {
        return has(row, "w1") + has(row, "x") + has(row, "y0007") >= 2;
      }));
  }
  {
    SCOPED_TRACE("rows without a union");
    Check(*BooleanOf(0, Clause{std::make_unique<irs::All>(), Must},
                     Clause{Prefix("w1"), MustNot}),
          rows([&](doc_id_t row) { return !has(row, "w1"); }));
  }
  {
    SCOPED_TRACE("a term without a union");
    Check(
      *BooleanOf(0, Clause{Term("y0007"), Must}, Clause{Prefix("w1"), MustNot}),
      rows([&](doc_id_t row) { return has(row, "y0007") && !has(row, "w1"); }));
  }
  {
    SCOPED_TRACE("a union without a union");
    Check(
      *BooleanOf(0, Clause{Prefix("w"), Must}, Clause{Prefix("x"), MustNot}),
      rows([&](doc_id_t row) { return !has(row, "x"); }));
  }
}

TEST_F(CollectedUnionTest, RemovedRowsStayOutOfAUnion) {
  Docs removed;
  for (doc_id_t row = 100; row < kRows; row += row % 1000 < 500 ? 1 : 77) {
    removed.emplace_back(row);
  }
  RemoveRows(removed);
  for (const std::string_view prefix : {"w", "x", "w1"}) {
    SCOPED_TRACE(prefix);
    auto rows = RowsStarting(prefix);
    std::erase_if(
      rows, [&](doc_id_t row) { return absl::c_binary_search(removed, row); });
    Check(*Prefix(prefix), rows);
  }
}

TEST_F(CollectedUnionTest, UnitsReadOneUnionAtTheSameTime) {
  const auto filter = BooleanOf(0, Clause{Prefix("w1"), irs::Occur::Must},
                                Clause{Prefix("x"), irs::Occur::MustNot});
  const auto query = Prepare(*filter, kShared);
  constexpr doc_id_t kUnits = kRows / kWindow + 1;
  std::vector<Docs> found(kUnits);
  {
    std::vector<std::jthread> readers;
    for (doc_id_t unit = 0; unit != kUnits; ++unit) {
      readers.emplace_back([&, unit] {
        for (size_t round = 0; round != 4; ++round) {
          found[unit] = Unit(*query, kWindow, unit * kWindow,
                             std::min((unit + 1) * kWindow, kRows));
        }
      });
    }
  }
  Docs all;
  for (const auto& rows : found) {
    all.insert(all.end(), rows.begin(), rows.end());
  }
  auto expected = RowsStarting("w1");
  std::erase_if(expected, [](doc_id_t row) { return row % 3 == 0; });
  EXPECT_EQ(expected, all);
}
