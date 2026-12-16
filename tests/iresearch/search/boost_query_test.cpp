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

#include <gtest/gtest.h>

#include <algorithm>
#include <iresearch/analysis/delimited_tokenizer.hpp>
#include <iresearch/parser/query_parser.hpp>
#include <iresearch/search/detail/column_collector.hpp>
#include <iresearch/search/detail/doc_collector.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/scorers/tfidf.hpp>
#include <iresearch/types.hpp>
#include <tuple>

#include "formats/column/test_cs_helpers.hpp"
#include "index/index_tests.hpp"
#include "insert_field.hpp"
#include "tests_shared.hpp"

namespace {

constexpr irs::field_id kContentFieldId = 1;

// A field that tokenises its value by spaces (for multi-term documents).
class SpaceField : public tests::FieldBase {
 public:
  explicit SpaceField(irs::field_id field_id)
    : _tokenizer{irs::MakeTrackedObject<irs::analysis::DelimitedTokenizer>(
        TestAccount(), " ")} {
    id = field_id;
    index_features = irs::IndexFeatures::Freq | irs::IndexFeatures::Norm;
  }

  void value(std::string_view v) { _value = v; }

  irs::analysis::Tokenizer& GetTokens() const final { return *_tokenizer; }

  std::string_view Value() const final { return _value; }

  bool Write(duckdb::WriteStream& o) const final {
    o.Write<irs::byte_type>(1);
    return true;
  }

 private:
  mutable irs::TrackedUniquePtr<irs::analysis::DelimitedTokenizer> _tokenizer;
  std::string _value;
};

class BoostQueryTestCase : public tests::IndexTestBase {
 protected:
  // Collect all (score, doc_id) results sorted by score descending.
  std::vector<irs::ScoreDoc> CollectAll(const tests::Reader& reader,
                                        const irs::Filter& filter) {
    constexpr size_t kK = 1024;
    irs::TFIDF scorer{/*normalize=*/false};
    std::vector<irs::ScoreDoc> hits(kK);
    size_t count =
      irs::ExecuteTopK(reader, filter, scorer, kK, false, std::span{hits});
    hits.resize(std::min(count, kK));
    return hits;
  }

  // Parse a Lucene query string into a BooleanFilter.
  static irs::Filter::ptr ParseQuery(std::string_view query) {
    irs::analysis::DelimitedTokenizer tokenizer(TestAccount(), " ");
    auto root = irs::MakeTrackedObject<irs::BooleanFilter>(TestAccount());
    irs::ParserContext ctx{*root, kContentFieldId, irs::StringLayout::kStrings,
                           tokenizer};
    EXPECT_TRUE(irs::ParseQuery(ctx, query)) << ctx.error_message;
    irs::Filter::ptr f = std::move(root);
    irs::Optimize(f, {.scored = true});
    return f;
  }

  static irs::Filter::ptr Term(std::string_view value) {
    auto f = irs::MakeTrackedObject<irs::ByTerm>(TestAccount());
    *f->mutable_field_id() = kContentFieldId;
    f->mutable_options()->term = irs::ViewCast<irs::byte_type>(value);
    return f;
  }

  static void SortByScore(std::vector<irs::ScoreDoc>& hits) {
    std::sort(hits.begin(), hits.end(),
              [](const irs::ScoreDoc& a, const irs::ScoreDoc& b) {
                return std::tie(b.score, a.doc) < std::tie(a.score, b.doc);
              });
  }

  template<typename Build>
  void ExpectOptimizerPreservesResults(std::string_view label, Build build) {
    auto reader = CreateIndex();
    irs::Filter::ptr raw = build();
    irs::Filter::ptr opt = build();
    ASSERT_NE(nullptr, raw);
    ASSERT_NE(nullptr, opt);

    irs::TFIDF scorer{/*normalize=*/false};
    irs::Optimize(opt, {.scored = true});

    auto raw_hits = CollectAll(reader, *raw);
    auto opt_hits = CollectAll(reader, *opt);
    SortByScore(raw_hits);
    SortByScore(opt_hits);

    ASSERT_EQ(raw_hits.size(), opt_hits.size())
      << "result count differs for " << label;
    for (size_t i = 0; i < raw_hits.size(); ++i) {
      EXPECT_EQ(raw_hits[i].doc, opt_hits[i].doc)
        << "doc order differs at rank " << i << " for " << label
        << " (raw score=" << raw_hits[i].score
        << " opt score=" << opt_hits[i].score << ")";
      EXPECT_FLOAT_EQ(raw_hits[i].score, opt_hits[i].score)
        << "score differs at rank " << i << " for " << label;
    }
  }

  // Create a single-segment index with 4 documents:
  //   doc A - "open"                  (required only)
  //   doc B - "open source"           (required + 1 optional)
  //   doc C - "open source software"  (required + 2 optionals)
  //   doc D - "source software"       (no required term -> must be excluded)
  tests::Reader CreateIndex() {
    auto writer = open_writer(tests::kOmCreate);

    auto insert = [&](std::string_view content) {
      SpaceField f{kContentFieldId};
      f.value(content);
      auto& batch = writer;
      {
        auto d = batch.Insert();
        EXPECT_TRUE(tests::InsertField(d, f));
      }
    };

    insert("open");
    insert("open source");
    insert("open source software");
    insert("source software");

    dir().Commit(writer);

    auto reader = dir().Read();
    EXPECT_EQ(1, reader.size());
    return reader;
  }
};

// "+open source software" - only docs with "open" must be returned.
// Doc D ("source software") does NOT contain "open" and must be excluded.
TEST_P(BoostQueryTestCase, RequiredExcludesNonMatchingDocs) {
  auto reader = CreateIndex();
  auto filter = ParseQuery("+open source software");
  ASSERT_NE(nullptr, filter);

  auto hits = CollectAll(reader, *filter);
  ASSERT_EQ(3u, hits.size())
    << "Expected exactly 3 docs matching required 'open'";

  for (auto& [score, doc, _] : hits) {
    EXPECT_FALSE(irs::doc_limits::eof(doc));
    EXPECT_NE(irs::doc_limits::invalid(), doc);
    EXPECT_GT(score, 0.f);
  }
}

// Documents that match more optional terms must score higher.
// Score ordering (descending): doc C > doc B > doc A.
TEST_P(BoostQueryTestCase, MoreOptionalMatchesYieldHigherScore) {
  auto reader = CreateIndex();
  auto filter = ParseQuery("+open source software");
  ASSERT_NE(nullptr, filter);

  auto hits = CollectAll(reader, *filter);
  ASSERT_EQ(3u, hits.size());

  // hits[0] = doc C (2 optionals),
  // hits[1] = doc B (1 optional),
  // hits[2] = doc A (0)
  EXPECT_GT(hits[0].score, hits[1].score)
    << "doc with 2 optional matches should outscore doc with 1";
  EXPECT_GT(hits[1].score, hits[2].score)
    << "doc with 1 optional match should outscore doc with 0";
}

// "+open" with no optional terms: behaves like a simple term query.
TEST_P(BoostQueryTestCase, RequiredOnlyReturnsAllMatchingDocs) {
  auto reader = CreateIndex();
  auto filter = ParseQuery("+open");
  ASSERT_NE(nullptr, filter);

  auto hits = CollectAll(reader, *filter);
  ASSERT_EQ(3u, hits.size());
}

// "source software" with no required term: behaves like a plain OR disjunction.
TEST_P(BoostQueryTestCase, OptionalOnlyActsAsDisjunction) {
  auto reader = CreateIndex();
  auto filter = ParseQuery("source software");
  ASSERT_NE(nullptr, filter);

  auto hits = CollectAll(reader, *filter);
  // Docs B, C, D all contain at least one of "source" / "software"
  ASSERT_EQ(3u, hits.size());
}

// Programmatic construction of required/optional: verify same behavior as
// the parser path.
TEST_P(BoostQueryTestCase, ManualRequiredOptionalConstruction) {
  auto reader = CreateIndex();
  auto root = irs::MakeTrackedObject<irs::BooleanFilter>(TestAccount());

  auto make_term = [](std::string_view value) {
    auto f = irs::MakeTrackedObject<irs::ByTerm>(TestAccount());
    *f->mutable_field_id() = kContentFieldId;
    f->mutable_options()->term = irs::ViewCast<irs::byte_type>(value);
    return f;
  };

  root->Add(make_term("open"), irs::Occur::Must);
  root->Add(make_term("source"), irs::Occur::Should);
  root->Add(make_term("software"), irs::Occur::Should);

  irs::Filter::ptr filter = std::move(root);
  irs::Optimize(filter, {.scored = true});

  auto hits = CollectAll(reader, *filter);
  ASSERT_EQ(3u, hits.size());

  // Score ordering must be: C > B > A
  EXPECT_GT(hits[0].score, hits[1].score);
  EXPECT_GT(hits[1].score, hits[2].score);
}

TEST_P(BoostQueryTestCase, OptimizerPreservesDuplicateDisjunction) {
  ExpectOptimizerPreservesResults("OR(open, open, source)", [] {
    auto o = irs::MakeTrackedObject<irs::BooleanFilter>(TestAccount());
    o->Add(Term("open"), irs::Occur::Should);
    o->Add(Term("open"), irs::Occur::Should);
    o->Add(Term("source"), irs::Occur::Should);
    o->SetMinShouldMatch(1);
    return irs::Filter::ptr{std::move(o)};
  });
}

TEST_P(BoostQueryTestCase, OptimizerPreservesDuplicateConjunction) {
  ExpectOptimizerPreservesResults("AND(open, source, open)", [] {
    auto a = irs::MakeTrackedObject<irs::BooleanFilter>(TestAccount());
    a->Add(Term("open"), irs::Occur::Must);
    a->Add(Term("source"), irs::Occur::Must);
    a->Add(Term("open"), irs::Occur::Must);
    return irs::Filter::ptr{std::move(a)};
  });
}

TEST_P(BoostQueryTestCase, OptimizerPreservesDistinctDisjunction) {
  ExpectOptimizerPreservesResults("OR(open, source, software)", [] {
    auto o = irs::MakeTrackedObject<irs::BooleanFilter>(TestAccount());
    o->Add(Term("open"), irs::Occur::Should);
    o->Add(Term("source"), irs::Occur::Should);
    o->Add(Term("software"), irs::Occur::Should);
    o->SetMinShouldMatch(1);
    return irs::Filter::ptr{std::move(o)};
  });
}

TEST_P(BoostQueryTestCase, OptimizerPreservesMixedDistinct) {
  auto writer = open_writer(tests::kOmCreate);
  auto insert = [&](std::string_view content) {
    SpaceField f{kContentFieldId};
    f.value(content);
    auto& batch = writer;
    {
      auto d = batch.Insert();
      EXPECT_TRUE(tests::InsertField(d, f));
    }
  };
  insert("alpha gamma");
  insert("alpha beta gamma delta");
  insert("beta delta");
  insert("alpha beta");
  insert("gamma delta epsilon");
  dir().Commit(writer);
  auto reader = dir().Read();

  auto build = [] {
    auto root = irs::MakeTrackedObject<irs::BooleanFilter>(TestAccount());
    root->Add(Term("alpha"), irs::Occur::Must);
    root->Add(Term("beta"), irs::Occur::Must);
    root->Add(Term("gamma"), irs::Occur::Should);
    root->Add(Term("delta"), irs::Occur::Should);
    return irs::Filter::ptr{std::move(root)};
  };
  irs::Filter::ptr raw = build();
  irs::Filter::ptr opt = build();
  irs::TFIDF scorer{/*normalize=*/false};
  irs::Optimize(opt, {.scored = true});

  auto raw_hits = CollectAll(reader, *raw);
  auto opt_hits = CollectAll(reader, *opt);
  SortByScore(raw_hits);
  SortByScore(opt_hits);
  ASSERT_EQ(raw_hits.size(), opt_hits.size());
  for (size_t i = 0; i < raw_hits.size(); ++i) {
    EXPECT_EQ(raw_hits[i].doc, opt_hits[i].doc)
      << "doc order differs at rank " << i
      << " (raw score=" << raw_hits[i].score
      << " opt score=" << opt_hits[i].score << ")";
    EXPECT_FLOAT_EQ(raw_hits[i].score, opt_hits[i].score)
      << "score differs at rank " << i;
  }
}

static constexpr auto kTestDirs = tests::kDirParams;

INSTANTIATE_TEST_SUITE_P(boost_query_test, BoostQueryTestCase,
                         ::testing::Combine(::testing::ValuesIn(kTestDirs)),
                         BoostQueryTestCase::to_string);

}  // namespace
