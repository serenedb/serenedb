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

#include <algorithm>
#include <cstddef>
#include <iostream>
#include "iresearch/analysis/delimited_tokenizer.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/index/features.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/search/top/doc_collector.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/optimizer.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/basic_types.hpp"
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/index/index_test.hpp"
#include "tests/iresearch/typed_terms.hpp"
#include "tests/iresearch/utils/write_helpers.hpp"

namespace tests::score_prune {

inline constexpr irs::field_id kContentId = 1;

inline constexpr irs::field_id kTopicId = 2;

inline constexpr irs::field_id kCategoryId = 3;

inline constexpr irs::field_id kTagsId = 4;

inline constexpr irs::field_id kSeqId = 5;

inline irs::field_id ColumnIdFor(std::string_view name) {
  if (name == "topic") {
    return kTopicId;
  }
  if (name == "category") {
    return kCategoryId;
  }
  if (name == "tags") {
    return kTagsId;
  }
  if (name == "content") {
    return kContentId;
  }
  if (name == "seq") {
    return kSeqId;
  }
  return irs::field_limits::invalid();
}

inline std::vector<irs::QueryBuilder::ptr> PrepareScored(
  const tests::Reader& reader, const irs::Filter& filter,
  const irs::Scorer& scorer, irs::StatsArena& stats) {
  irs::PreparedCollector collector{filter, scorer, stats, 1};
  std::vector<irs::QueryBuilder::ptr> queries;
  for (const auto& segment : reader) {
    queries.emplace_back(
      filter.PrepareSegment(segment, {.collector = collector.Get()}));
  }
  collector.Finish();
  return queries;
}

// Space-tokenized text field with Freq | Norm, so a term's bm25 score varies
// with document length (unlike a single-term StringField, which scores every
// match identically). Used for `content` to give the filter tests real score
// spread.
class TokenizedField final : public tests::Ifield {
 public:
  TokenizedField(irs::field_id id, std::string_view value)
    : _id{id},
      _value{value},
      _tokenizer{std::make_unique<irs::analysis::DelimitedTokenizer>(" ")} {}

  irs::field_id Id() const final { return _id; }
  std::string_view Name() const final { return {}; }
  irs::analysis::Tokenizer& GetTokens() const final { return *_tokenizer; }
  std::string_view Value() const final { return _value; }
  irs::IndexFeatures GetIndexFeatures() const noexcept final {
    return irs::IndexFeatures::Freq | irs::IndexFeatures::Norm;
  }
  bool Write(duckdb::WriteStream& out) const final {
    tests::WriteStr(out, _value);
    return true;
  }

 private:
  irs::field_id _id;
  std::string _value;
  mutable std::unique_ptr<irs::analysis::DelimitedTokenizer> _tokenizer;
};

inline void ScorePruneFieldFactory(
  tests::Document& doc, const std::string& name,
  const tests::JsonDocGenerator::JsonValue& data) {
  if (JsonDocGenerator::ValueType::STRING == data.vt) {
    if (name == "content") {
      doc.insert(std::make_shared<TokenizedField>(ColumnIdFor(name), data.str));
    } else {
      auto field = std::make_shared<tests::StringField>(
        name, data.str, irs::IndexFeatures::Norm);
      field->id = ColumnIdFor(name);
      doc.insert(std::move(field));
    }
  } else if (JsonDocGenerator::ValueType::NIL == data.vt) {
    doc.insert(std::make_shared<BinaryField>());
    auto& field = (doc.indexed.end() - 1).as<BinaryField>();
    field.Name(name);
    field.id = ColumnIdFor(name);
    field.value(irs::ViewCast<irs::byte_type>(tests::kNullTerm));
  } else if (JsonDocGenerator::ValueType::BOOL == data.vt && data.b) {
    doc.insert(std::make_shared<BinaryField>());
    auto& field = (doc.indexed.end() - 1).as<BinaryField>();
    field.Name(name);
    field.id = ColumnIdFor(name);
    field.value(irs::ViewCast<irs::byte_type>(tests::kTrueTerm));
  } else if (JsonDocGenerator::ValueType::BOOL == data.vt && !data.b) {
    doc.insert(std::make_shared<BinaryField>());
    auto& field = (doc.indexed.end() - 1).as<BinaryField>();
    field.Name(name);
    field.id = ColumnIdFor(name);
    field.value(irs::ViewCast<irs::byte_type>(tests::kTrueTerm));
  } else if (data.is_number()) {
    doc.insert(std::make_shared<DoubleField>());
    auto& field = (doc.indexed.end() - 1).as<DoubleField>();
    field.Name(name);
    field.id = ColumnIdFor(name);
    field.value(data.as_number<double>());
  }
}

class ScorePruneScoringTestCase : public IndexTestBase {
 protected:
  void WriteSegment(irs::SegmentSession& writer, auto& gens) {
    auto& index = const_cast<tests::index_t&>(this->index());
    for (auto& gen : gens) {
      index.emplace_back();
      write_segment(writer, index.back(), gen);
    }
    dir().Commit(writer);
  }

  // Single segment with multiplier * 420 docs.
  tests::Reader CreateLargeIndex(const irs::Scorer& scorer,
                                 size_t multiplier = 1) {
    tests::IndexOptions opts;
    opts.scorer = &scorer;
    auto writer = open_writer(tests::kOmCreate, std::move(opts));

    std::vector<tests::JsonDocGenerator> gens;
    for (size_t i = 0; i < multiplier; ++i) {
      gens.emplace_back(resource("block_scoring_segment1.json"),
                        &ScorePruneFieldFactory);
      gens.emplace_back(resource("block_scoring_segment2.json"),
                        &ScorePruneFieldFactory);
      gens.emplace_back(resource("block_scoring_segment3.json"),
                        &ScorePruneFieldFactory);
    }

    WriteSegment(writer, gens);

    return dir().Read();
  }

  // 3 segments, each with multiplier * 140 docs.
  tests::Reader CreateMultiSegmentIndex(const irs::Scorer& scorer,
                                        size_t multiplier = 1) {
    tests::IndexOptions opts;
    opts.scorer = &scorer;
    auto writer = open_writer(tests::kOmCreate, std::move(opts));
    auto& index_ref = const_cast<tests::index_t&>(index());

    const std::string files[] = {
      "block_scoring_segment1.json",
      "block_scoring_segment2.json",
      "block_scoring_segment3.json",
    };

    for (const auto& file : files) {
      for (size_t i = 0; i < multiplier; ++i) {
        tests::JsonDocGenerator gen(resource(file), &ScorePruneFieldFactory);
        index_ref.emplace_back();
        write_segment(writer, index_ref.back(), gen);
      }
      dir().Commit(writer);
    }

    return dir().Read();
  }

  // Minimal whitespace-delimited query parser.
  //
  // Each whitespace-separated token may carry an optional `+` (required) or
  // `-` (negated) modifier, followed by an optional `<field>:` prefix that
  // names the target column, then the term value. Unlike `irs::ParseQuery`,
  // the `<field>:` prefix is honored -- we resolve it to a `field_id` via
  // `ColumnIdFor`. The grammar parser ignores the prefix and always pins
  // queries to the default field, which is unsuitable for these tests.
  irs::Filter::ptr ParseQuery(std::string_view query,
                              std::string_view default_field = "content") {
    auto root = std::make_unique<irs::BooleanFilter>();
    const irs::field_id default_field_id = ColumnIdFor(default_field);

    size_t pos = 0;
    while (pos < query.size()) {
      while (pos < query.size() && query[pos] == ' ') {
        ++pos;
      }
      if (pos >= query.size()) {
        break;
      }
      const size_t start = pos;
      while (pos < query.size() && query[pos] != ' ') {
        ++pos;
      }
      std::string_view token = query.substr(start, pos - start);

      bool required = false;
      bool negated = false;
      if (!token.empty() && token.front() == '+') {
        required = true;
        token.remove_prefix(1);
      } else if (!token.empty() && token.front() == '-') {
        negated = true;
        token.remove_prefix(1);
      }

      irs::field_id field_id = default_field_id;
      std::string_view term = token;
      const auto colon = token.find(':');
      if (colon != std::string_view::npos) {
        field_id = ColumnIdFor(token.substr(0, colon));
        term = token.substr(colon + 1);
      }

      const auto occur = required  ? irs::Occur::Must
                         : negated ? irs::Occur::MustNot
                                   : irs::Occur::Should;
      root->Add(
        irs::TermClause{
          .field = field_id,
          .term = irs::bstring{irs::ViewCast<irs::byte_type>(term)},
        },
        occur);
    }
    if (root->Size(irs::Occur::Must) == 0 &&
        root->Size(irs::Occur::Should) != 0) {
      root->SetMinShouldMatch(1);
    }

    irs::Filter::ptr f = std::move(root);
    irs::Optimize(f);
    return f;
  }

  // Compare pruned vs unpruned results for a single-term query.
  // The pruned top-K must match the unpruned top-K.
  void ComparePrunedVsBaseline(const tests::Reader& reader,
                               const irs::Filter& filter,
                               const irs::Scorer& scorer, size_t k) {
    std::vector<irs::ScoreDoc> baseline_hits(k);
    std::vector<irs::ScoreDoc> pruned_hits(k);

    size_t baseline_count = irs::ExecuteTopK(reader, filter, scorer, k, false,
                                             std::span{baseline_hits});
    size_t pruned_count =
      irs::ExecuteTopK(reader, filter, scorer, k, true, std::span{pruned_hits});

    auto baseline_k = std::min(baseline_count, k);
    auto pruned_k = std::min(pruned_count, k);

    std::cout << "baseline=" << baseline_count << " pruned=" << pruned_count
              << " k=" << k << std::endl;

    // Pruning must return the same number of top-K results
    ASSERT_EQ(baseline_k, pruned_k)
      << "pruned top-K size differs from baseline";

    // Pruning may process fewer total docs (block skipping)
    EXPECT_LE(pruned_count, baseline_count)
      << "pruned count should not exceed baseline count";

    // Compare actual top-K docs and scores
    for (size_t i = 0; i < baseline_k; ++i) {
      EXPECT_EQ(baseline_hits[i].doc, pruned_hits[i].doc)
        << "Doc ID mismatch at position " << i;
      EXPECT_FLOAT_EQ(baseline_hits[i].score, pruned_hits[i].score)
        << "Score mismatch at position " << i;
    }
  }

  void VerifyScoresAndDocs(auto docs, size_t result_count) {
    for (size_t i = 0; i < result_count; ++i) {
      EXPECT_GT(docs[i].score, 0)
        << "Score at position " << i << " should be positive";
      if (i > 0) {
        EXPECT_GE(docs[i - 1].score, docs[i].score)
          << "Scores should be in descending order at position " << i;
      }
      ASSERT_TRUE(irs::doc_limits::valid(docs[i].doc) &&
                  !irs::doc_limits::eof(docs[i].doc))
        << "Doc ID at position " << i << " should be valid, got "
        << docs[i].doc;
    }
  }
};

}  // namespace tests::score_prune
