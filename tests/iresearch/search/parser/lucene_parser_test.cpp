////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <iterator>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "iresearch/analysis/tokenizers/solr_synonyms.hpp"
#include "iresearch/analysis/tokenizers/text.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/levenshtein.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/search/filters/range.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/filters/wildcard.hpp"
#include "iresearch/search/parser/query_parser.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/string.hpp"
#include "tests/iresearch/test_resources.hpp"

namespace {

constexpr irs::field_id kFieldId = 1;

const irs::BooleanFilter& AsBoolean(const irs::Filter& f) {
  return irs::utils::downCast<irs::BooleanFilter>(f);
}

const irs::Clauses& SubOptional(const irs::Filter& f) {
  return AsBoolean(f).Bucket(irs::Occur::Should);
}

const irs::Clauses& SubRequired(const irs::Filter& f) {
  return AsBoolean(f).Bucket(irs::Occur::Must);
}

const irs::Clauses& SubExcluded(const irs::Filter& f) {
  return AsBoolean(f).Bucket(irs::Occur::MustNot);
}

void AssertTerm(const irs::TermClause& clause, irs::field_id field,
                std::string_view value, float boost = 0.0f) {
  EXPECT_EQ(field, clause.field);
  EXPECT_EQ(value, irs::ViewCast<char>(irs::bytes_view{clause.term}));
  if (boost > 0.0f) {
    EXPECT_FLOAT_EQ(boost, clause.boost);
  }
}

void AssertPhrase(const irs::Filter& f, irs::field_id field, float boost = 0.0f,
                  irs::PosAttr::value_t slop = 0) {
  const auto& phrase = irs::utils::downCast<irs::ByPhrase>(f);
  EXPECT_EQ(field, phrase.field_id());
  if (boost > 0.0f) {
    EXPECT_FLOAT_EQ(boost, phrase.GetBoost());
  }
  EXPECT_EQ(slop, phrase.options().slop());
}

void AssertPrefix(const irs::Filter& f, irs::field_id field,
                  std::string_view value, float boost = 0.0f) {
  const auto& prefix = irs::utils::downCast<irs::ByPrefix>(f);
  EXPECT_EQ(field, prefix.field_id());
  EXPECT_EQ(value, irs::ViewCast<char>(irs::bytes_view{prefix.options().term}));
  if (boost > 0.0f) {
    EXPECT_FLOAT_EQ(boost, prefix.GetBoost());
  }
}

void AssertWildcard(const irs::Filter& f, irs::field_id field,
                    std::string_view value, float boost = 0.0f) {
  const auto& wc = irs::utils::downCast<irs::ByWildcard>(f);
  EXPECT_EQ(field, wc.field_id());
  EXPECT_EQ(value, irs::ViewCast<char>(irs::bytes_view{wc.options().term}));
  if (boost > 0.0f) {
    EXPECT_FLOAT_EQ(boost, wc.GetBoost());
  }
}

void AssertFuzzy(const irs::Filter& f, irs::field_id field,
                 std::string_view value, int distance, float boost = 0.0f) {
  const auto& fuzzy = irs::utils::downCast<irs::ByEditDistance>(f);
  EXPECT_EQ(field, fuzzy.field_id());
  EXPECT_EQ(value, irs::ViewCast<char>(irs::bytes_view{fuzzy.options().term}));
  EXPECT_EQ(distance, fuzzy.options().max_distance);
  EXPECT_EQ(50, fuzzy.options().max_terms);
  if (boost > 0.0f) {
    EXPECT_FLOAT_EQ(boost, fuzzy.GetBoost());
  }
}

void AssertFuzzyPrefix(const irs::Filter& f, irs::field_id field,
                       std::string_view value, int distance,
                       float boost = 0.0f) {
  AssertFuzzy(f, field, value, distance, boost);
  const auto& fuzzy = irs::utils::downCast<irs::ByEditDistance>(f);
  EXPECT_TRUE(fuzzy.options().starts_with);
  EXPECT_TRUE(fuzzy.options().with_transpositions);
}

void AssertRange(const irs::Filter& f, irs::field_id field,
                 std::string_view min, irs::BoundType min_type,
                 std::string_view max, irs::BoundType max_type,
                 float boost = 0.0f) {
  const auto& range = irs::utils::downCast<irs::ByRange>(f);
  EXPECT_EQ(field, range.field_id());
  EXPECT_EQ(min_type, range.options().range.min_type);
  if (min_type != irs::BoundType::Unbounded) {
    EXPECT_EQ(min,
              irs::ViewCast<char>(irs::bytes_view{range.options().range.min}));
  }
  EXPECT_EQ(max_type, range.options().range.max_type);
  if (max_type != irs::BoundType::Unbounded) {
    EXPECT_EQ(max,
              irs::ViewCast<char>(irs::bytes_view{range.options().range.max}));
  }
  if (boost > 0.0f) {
    EXPECT_FLOAT_EQ(boost, range.GetBoost());
  }
}

class AnyField final : public irs::ParserContext::FieldProvider {
 public:
  explicit AnyField(irs::analysis::Tokenizer& tokenizer)
    : _tokenizer{&tokenizer} {}

  bool Resolve(std::string_view, irs::ParserContext::Field& out) const final {
    out = {.id = kFieldId, .tokenizer = _tokenizer};
    return true;
  }

 private:
  irs::analysis::Tokenizer* _tokenizer;
};

class LuceneParserTest : public ::testing::Test {
 protected:
  irs::BooleanFilter root;
  irs::analysis::Tokenizer::ptr tokenizer{irs::analysis::TextTokenizer::Make(
    irs::analysis::TextTokenizer::Options{}, tests::MakeCtx())};
  AnyField any_field{*tokenizer};

  irs::ParserContext ctx{root, kFieldId, irs::StringLayout::kStrings,
                         *tokenizer};

  LuceneParserTest() { ctx.fields = &any_field; }

  const irs::Clauses& Optional() const {
    return root.Bucket(irs::Occur::Should);
  }
  const irs::Clauses& Required() const { return root.Bucket(irs::Occur::Must); }
  const irs::Clauses& Excluded() const {
    return root.Bucket(irs::Occur::MustNot);
  }
};

TEST_F(LuceneParserTest, SimpleTerm) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello");
}

TEST_F(LuceneParserTest, SimplePhrase) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"hello world\""));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPhrase(*Optional().filters[0], kFieldId);
}

TEST_F(LuceneParserTest, PrefixQuery) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hel*"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPrefix(*Optional().filters[0], kFieldId, "hel");
}

TEST_F(LuceneParserTest, WildcardQuery) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "h*llo"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "h%llo");
}

TEST_F(LuceneParserTest, ColumnOperand_AllowsBareTerm) {
  ctx.fields = nullptr;
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello");
}

TEST_F(LuceneParserTest, ColumnOperand_AllowsPhrase) {
  ctx.fields = nullptr;
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"hello world\""));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPhrase(*Optional().filters[0], kFieldId);
}

TEST_F(LuceneParserTest, ColumnOperand_AllowsBoolean) {
  ctx.fields = nullptr;
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello AND world"));
}

TEST_F(LuceneParserTest, ColumnOperand_RejectsPrefixNamingItsOwnField) {
  ctx.fields = nullptr;
  ASSERT_FALSE(irs::ParseQuery(ctx, "content:hello"));
  ASSERT_NE(ctx.error_message.find("field prefixes need a whole-index operand"),
            std::string::npos)
    << "got: " << ctx.error_message;
}

TEST_F(LuceneParserTest,
       ColumnOperand_RejectsPrefixNamingItsOwnFieldInBoolean) {
  ctx.fields = nullptr;
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello AND content:world"));
  ASSERT_NE(ctx.error_message.find("field prefixes"), std::string::npos)
    << "got: " << ctx.error_message;
}

TEST_F(LuceneParserTest, ColumnOperand_RejectsDifferentFieldPrefix) {
  ctx.fields = nullptr;
  ASSERT_FALSE(irs::ParseQuery(ctx, "title:hello"));
  ASSERT_NE(ctx.error_message.find("field prefixes need a whole-index operand"),
            std::string::npos)
    << "got: " << ctx.error_message;
  // Failed parse leaves no clauses on the root.
  ASSERT_EQ(0, Optional().size());
  ASSERT_EQ(0, Required().size());
  ASSERT_EQ(0, Excluded().size());
}

TEST_F(LuceneParserTest, ColumnOperand_RejectsDifferentFieldInBoolean) {
  ctx.fields = nullptr;
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello AND title:world"));
  ASSERT_NE(ctx.error_message.find("field prefixes"), std::string::npos)
    << "got: " << ctx.error_message;
}

TEST_F(LuceneParserTest, ColumnOperand_RejectsDifferentFieldInGroup) {
  ctx.fields = nullptr;
  ASSERT_FALSE(irs::ParseQuery(ctx, "(foo OR title:bar)"));
  ASSERT_NE(ctx.error_message.find("field prefixes"), std::string::npos)
    << "got: " << ctx.error_message;
}

TEST_F(LuceneParserTest, NoDefaultField_AllowsScopedTerms) {
  ctx.default_field_id = irs::field_limits::invalid();
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:foo OR body:(bar baz)"));
}

class NamedFields final : public irs::ParserContext::FieldProvider {
 public:
  static constexpr irs::field_id kTitle = 101;
  static constexpr irs::field_id kBody = 102;

  explicit NamedFields(irs::analysis::Tokenizer& tokenizer)
    : _tokenizer{&tokenizer} {}

  bool Resolve(std::string_view name,
               irs::ParserContext::Field& out) const final {
    if (name != "title" && name != "body") {
      return false;
    }
    out = {.id = name == "title" ? kTitle : kBody, .tokenizer = _tokenizer};
    return true;
  }

 private:
  irs::analysis::Tokenizer* _tokenizer;
};

irs::field_id FieldOf(const irs::Clauses& clauses, std::string_view term) {
  const auto it = absl::c_find_if(clauses.terms, [&](const auto& clause) {
    return irs::ViewCast<char>(irs::bytes_view{clause.term}) == term;
  });
  return it == clauses.terms.end() ? irs::field_limits::invalid() : it->field;
}

TEST_F(LuceneParserTest, NestedFieldRestoresTheGroupField) {
  NamedFields named{*tokenizer};
  ctx.fields = &named;
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:(foo body:bar baz)"));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& group = SubOptional(*Optional().filters[0]);
  EXPECT_EQ(NamedFields::kTitle, FieldOf(group, "foo"));
  EXPECT_EQ(NamedFields::kBody, FieldOf(group, "bar"));
  EXPECT_EQ(NamedFields::kTitle, FieldOf(group, "baz"));
}

TEST_F(LuceneParserTest, FieldDoesNotLeakOutOfItsGroup) {
  NamedFields named{*tokenizer};
  ctx.fields = &named;
  ASSERT_TRUE(irs::ParseQuery(ctx, "(a body:b) c"));
  EXPECT_EQ(kFieldId, FieldOf(Optional(), "c"));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& group = SubOptional(*Optional().filters[0]);
  EXPECT_EQ(kFieldId, FieldOf(group, "a"));
  EXPECT_EQ(NamedFields::kBody, FieldOf(group, "b"));
}

TEST_F(LuceneParserTest, GroupFieldSurvivesAnInnerGroup) {
  NamedFields named{*tokenizer};
  ctx.fields = &named;
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:(a (b body:c) d) e"));
  EXPECT_EQ(kFieldId, FieldOf(Optional(), "e"));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& outer = SubOptional(*Optional().filters[0]);
  EXPECT_EQ(NamedFields::kTitle, FieldOf(outer, "a"));
  EXPECT_EQ(NamedFields::kTitle, FieldOf(outer, "d"));
  ASSERT_EQ(1, outer.filters.size());
  const auto& inner = SubOptional(*outer.filters[0]);
  EXPECT_EQ(NamedFields::kTitle, FieldOf(inner, "b"));
  EXPECT_EQ(NamedFields::kBody, FieldOf(inner, "c"));
}

TEST_F(LuceneParserTest, NoDefaultField_RejectsBareTerm) {
  ctx.default_field_id = irs::field_limits::invalid();
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "foo"));
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "title:foo OR bar"));
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "title:(foo) \"bar baz\""));
}

TEST_F(LuceneParserTest, BoostedTerm) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello^2"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello", 2.0f);
}

TEST_F(LuceneParserTest, BoostedTermFloat) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello^1.5"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello", 1.5f);
}

TEST_F(LuceneParserTest, FuzzyTerm) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello~"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "hello", 2);
}

TEST_F(LuceneParserTest, SloppyPhraseBareTilde) {
  // `"..."~` without a number keeps the exact phrase (slop 0).
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"hello world\"~"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPhrase(*Optional().filters[0], kFieldId);
}

TEST_F(LuceneParserTest, FuzzyTermWithDistance) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello~1"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "hello", 1);
}

TEST_F(LuceneParserTest, FuzzyTermLimitFromContext) {
  ctx.fuzzy_max_terms = 7;
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello~1"));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& fuzzy =
    irs::utils::downCast<irs::ByEditDistance>(*Optional().filters[0]);
  EXPECT_EQ(7, fuzzy.options().max_terms);
}

TEST_F(LuceneParserTest, FuzzyTermMatchesWholeTerms) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello~1"));
  ASSERT_EQ(1, Optional().filters.size());
  EXPECT_FALSE(irs::utils::downCast<irs::ByEditDistance>(*Optional().filters[0])
                 .options()
                 .starts_with);
}

TEST_F(LuceneParserTest, BoostThenFuzzyTerm) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello^2~1"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "hello", 1, 2.0f);
  EXPECT_FALSE(irs::utils::downCast<irs::ByEditDistance>(*Optional().filters[0])
                 .options()
                 .starts_with);
}

TEST_F(LuceneParserTest, FuzzyPrefix) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hel*~1"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzyPrefix(*Optional().filters[0], kFieldId, "hel", 1);
}

TEST_F(LuceneParserTest, FuzzyPrefixBareTilde) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hel*~"));
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzyPrefix(*Optional().filters[0], kFieldId, "hel", 2);
}

TEST_F(LuceneParserTest, FuzzyPrefixSimilarity) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hell*~0.5"));
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzyPrefix(*Optional().filters[0], kFieldId, "hell", 2);
}

TEST_F(LuceneParserTest, FuzzyPrefixThenBoost) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hel*~1^2"));
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzyPrefix(*Optional().filters[0], kFieldId, "hel", 1, 2.0f);
}

TEST_F(LuceneParserTest, BoostThenFuzzyPrefix) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hel*^2~1"));
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzyPrefix(*Optional().filters[0], kFieldId, "hel", 1, 2.0f);
}

TEST_F(LuceneParserTest, FuzzyPrefixInPhrase) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"hello wor*~1\""));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(2, phrase.options().size());
  const auto* part = std::get_if<irs::ByEditDistanceOptions>(
    &std::next(phrase.options().begin())->part);
  ASSERT_NE(nullptr, part);
  EXPECT_EQ("wor", irs::ViewCast<char>(irs::bytes_view{part->term}));
  EXPECT_EQ(1, part->max_distance);
  EXPECT_TRUE(part->starts_with);
}

TEST_F(LuceneParserTest, FuzzyPrefixInFnPhrase) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:phrase(hel*~1 world)"));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(2, phrase.options().size());
  const auto* part =
    std::get_if<irs::ByEditDistanceOptions>(&phrase.options().begin()->part);
  ASSERT_NE(nullptr, part);
  EXPECT_EQ("hel", irs::ViewCast<char>(irs::bytes_view{part->term}));
  EXPECT_EQ(1, part->max_distance);
  EXPECT_TRUE(part->starts_with);
}

TEST_F(LuceneParserTest, FuzzyPrefixInPhraseBareTilde) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"hello wor*~\""));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  const auto* part = std::get_if<irs::ByEditDistanceOptions>(
    &std::next(phrase.options().begin())->part);
  ASSERT_NE(nullptr, part);
  EXPECT_EQ(2, part->max_distance);
  EXPECT_TRUE(part->starts_with);
}

TEST_F(LuceneParserTest, FuzzyInPhraseReadsDistanceAsTerm) {
  struct Case {
    std::string_view query;
    std::string_view term;
    uint8_t distance;
    bool starts_with;
  };
  constexpr Case kCases[]{
    {"\"hello wor*~4\"", "wor", 2, true},
    {"\"hello wor*~3\"", "wor", 2, true},
    {"\"hello wor*~0.5\"", "wor", 1, true},
    {"\"hello worl~4\"", "worl", 2, false},
    {"\"hello world~0.5\"", "world", 2, false},
    {"\"hello worl~256\"", "worl", 2, false},
    {"\"hello worl~0\"", "worl", 0, false},
  };
  for (const auto& [query, term, distance, starts_with] : kCases) {
    SCOPED_TRACE(query);
    irs::BooleanFilter parsed;
    irs::ParserContext parser{parsed, kFieldId, irs::StringLayout::kStrings,
                              *tokenizer};
    ASSERT_TRUE(irs::ParseQuery(parser, query));
    const auto& filters = parsed.Bucket(irs::Occur::Should).filters;
    ASSERT_EQ(1, filters.size());
    const auto& phrase = irs::utils::downCast<irs::ByPhrase>(*filters[0]);
    ASSERT_EQ(2, phrase.options().size());
    const auto* part = std::get_if<irs::ByEditDistanceOptions>(
      &std::next(phrase.options().begin())->part);
    ASSERT_NE(nullptr, part);
    EXPECT_EQ(term, irs::ViewCast<char>(irs::bytes_view{part->term}));
    EXPECT_EQ(distance, part->max_distance);
    EXPECT_EQ(starts_with, part->starts_with);
  }
}

TEST_F(LuceneParserTest, RangeInclusive) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "[alpha TO omega]"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "alpha",
              irs::BoundType::Inclusive, "omega", irs::BoundType::Inclusive);
}

TEST_F(LuceneParserTest, RangeExclusive) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "{alpha TO omega}"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "alpha",
              irs::BoundType::Exclusive, "omega", irs::BoundType::Exclusive);
}

TEST_F(LuceneParserTest, RangeUnbounded) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "[* TO omega]"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "", irs::BoundType::Unbounded,
              "omega", irs::BoundType::Inclusive);
}

TEST_F(LuceneParserTest, ImplicitOr) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello world"));
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(2, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello");
  AssertTerm(Optional().terms[1], kFieldId, "world");
}

TEST_F(LuceneParserTest, ExplicitOr) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello OR world"));
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(2, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello");
  AssertTerm(Optional().terms[1], kFieldId, "world");
}

TEST_F(LuceneParserTest, AndOperator) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello AND world"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Excluded().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "hello");
  AssertTerm(Required().terms[1], kFieldId, "world");
}

TEST_F(LuceneParserTest, ChainedAndOperator) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND b AND c"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Excluded().empty());
  ASSERT_EQ(3, Required().size());
  ASSERT_EQ(3, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "b");
  AssertTerm(Required().terms[2], kFieldId, "c");
}

TEST_F(LuceneParserTest, MixedPlusMinusOperators) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "+foo -bar +foobar -foobaz"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "foo");
  AssertTerm(Required().terms[1], kFieldId, "foobar");

  ASSERT_EQ(2, Excluded().size());
  ASSERT_EQ(2, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "bar");
  AssertTerm(Excluded().terms[1], kFieldId, "foobaz");
}

TEST_F(LuceneParserTest, MixedPlusMinusWithImplicitOr) {
  // +foo bar -baz +foobar foobaz
  // + terms go to Required, plain terms go to Optional
  ASSERT_TRUE(irs::ParseQuery(ctx, "+foo bar -baz +foobar foobaz"));
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(2, Optional().size());

  // Required: [foo, foobar]

  ASSERT_EQ(2, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "foo");
  AssertTerm(Required().terms[1], kFieldId, "foobar");

  // Excluded: [baz]

  ASSERT_EQ(1, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "baz");

  // Optional: [bar, foobaz]

  ASSERT_EQ(2, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "bar");
  AssertTerm(Optional().terms[1], kFieldId, "foobaz");
}

TEST_F(LuceneParserTest, DeepNestedGroups) {
  // (a AND (b OR (c AND d)))
  // AND promotes a and the subgroup to Required within the outer group
  ASSERT_TRUE(irs::ParseQuery(ctx, "(a AND (b OR (c AND d)))"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& outer = *Optional().filters[0];
  ASSERT_TRUE(SubOptional(outer).empty());
  ASSERT_EQ(2, SubRequired(outer).size());

  ASSERT_EQ(1, SubRequired(outer).terms.size());
  AssertTerm(SubRequired(outer).terms[0], kFieldId, "a");

  // The other required clause is the group (b OR (c AND d))
  ASSERT_EQ(1, SubRequired(outer).filters.size());
  const auto& middle = *SubRequired(outer).filters[0];

  // Inside: b, and (c AND d) group
  ASSERT_EQ(2, SubOptional(middle).size());

  ASSERT_EQ(1, SubOptional(middle).terms.size());
  AssertTerm(SubOptional(middle).terms[0], kFieldId, "b");

  ASSERT_EQ(1, SubOptional(middle).filters.size());
  const auto& inner = *SubOptional(middle).filters[0];
  // c AND d promotes both to Required within the inner group
  ASSERT_TRUE(SubOptional(inner).empty());
  ASSERT_EQ(2, SubRequired(inner).size());
  ASSERT_EQ(2, SubRequired(inner).terms.size());
  AssertTerm(SubRequired(inner).terms[0], kFieldId, "c");
  AssertTerm(SubRequired(inner).terms[1], kFieldId, "d");
}

TEST_F(LuceneParserTest, GroupsWithAndOr) {
  // (a b) AND (c d) - AND promotes both groups to Required
  ASSERT_TRUE(irs::ParseQuery(ctx, "(a b) AND (c d)"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().filters.size());

  const auto& group1 = *Required().filters[0];
  ASSERT_EQ(2, SubOptional(group1).size());
  ASSERT_EQ(2, SubOptional(group1).terms.size());
  AssertTerm(SubOptional(group1).terms[0], kFieldId, "a");
  AssertTerm(SubOptional(group1).terms[1], kFieldId, "b");

  const auto& group2 = *Required().filters[1];
  ASSERT_EQ(2, SubOptional(group2).size());
  ASSERT_EQ(2, SubOptional(group2).terms.size());
  AssertTerm(SubOptional(group2).terms[0], kFieldId, "c");
  AssertTerm(SubOptional(group2).terms[1], kFieldId, "d");
}

TEST_F(LuceneParserTest, PlusMinusWithGroups) {
  // +(foo bar) -baz - required group, excluded term
  ASSERT_TRUE(irs::ParseQuery(ctx, "+(foo bar) -baz"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().filters.size());

  // Required: group (foo bar)
  const auto& group = *Required().filters[0];
  ASSERT_EQ(2, SubOptional(group).size());
  ASSERT_EQ(2, SubOptional(group).terms.size());
  AssertTerm(SubOptional(group).terms[0], kFieldId, "bar");
  AssertTerm(SubOptional(group).terms[1], kFieldId, "foo");

  // Excluded: baz
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "baz");
}

TEST_F(LuceneParserTest, ComplexMixedQuery) {
  // (a OR b) AND +(c d) -e
  // AND promotes (a OR b) to Required; +(c d) goes to Required; -e is excluded
  ASSERT_TRUE(irs::ParseQuery(ctx, "(a OR b) AND +(c d) -e"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().filters.size());

  // First: (a OR b)
  const auto& group_ab = *Required().filters[0];
  ASSERT_EQ(2, SubOptional(group_ab).size());
  ASSERT_EQ(2, SubOptional(group_ab).terms.size());
  AssertTerm(SubOptional(group_ab).terms[0], kFieldId, "a");
  AssertTerm(SubOptional(group_ab).terms[1], kFieldId, "b");

  // Second: (c d)
  const auto& group_cd = *Required().filters[1];
  ASSERT_EQ(2, SubOptional(group_cd).size());
  ASSERT_EQ(2, SubOptional(group_cd).terms.size());
  AssertTerm(SubOptional(group_cd).terms[0], kFieldId, "c");
  AssertTerm(SubOptional(group_cd).terms[1], kFieldId, "d");

  // Excluded: e
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "e");
}

TEST_F(LuceneParserTest, ComplexMixedQueryGrouped) {
  // (a OR b) AND (+(c d) -e) - AND promotes both to Required
  ASSERT_TRUE(irs::ParseQuery(ctx, "(a OR b) AND (+(c d) -e)"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Excluded().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().filters.size());

  // First: group (a OR b)
  const auto& group_ab = *Required().filters[0];
  ASSERT_EQ(2, SubOptional(group_ab).size());
  ASSERT_EQ(2, SubOptional(group_ab).terms.size());
  AssertTerm(SubOptional(group_ab).terms[0], kFieldId, "a");
  AssertTerm(SubOptional(group_ab).terms[1], kFieldId, "b");

  // Second: group with +(c d) -e
  const auto& group2 = *Required().filters[1];
  ASSERT_EQ(1, SubRequired(group2).size());
  ASSERT_EQ(1, SubRequired(group2).filters.size());

  const auto& group_cd = *SubRequired(group2).filters[0];
  ASSERT_EQ(2, SubOptional(group_cd).size());
  ASSERT_EQ(2, SubOptional(group_cd).terms.size());
  AssertTerm(SubOptional(group_cd).terms[0], kFieldId, "c");
  AssertTerm(SubOptional(group_cd).terms[1], kFieldId, "d");

  ASSERT_EQ(1, SubExcluded(group2).size());
  ASSERT_EQ(1, SubExcluded(group2).terms.size());
  AssertTerm(SubExcluded(group2).terms[0], kFieldId, "e");
}

TEST_F(LuceneParserTest, NotOperator) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "NOT hello"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());

  AssertTerm(Excluded().terms[0], kFieldId, "hello");
}

TEST_F(LuceneParserTest, MinusOperator) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "-hello"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());

  AssertTerm(Excluded().terms[0], kFieldId, "hello");
}

TEST_F(LuceneParserTest, PlusOperator) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "+hello"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "hello");
}

TEST_F(LuceneParserTest, MultiplePlusOperators) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "+foo +bar"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "bar");
  AssertTerm(Required().terms[1], kFieldId, "foo");
}

TEST_F(LuceneParserTest, GroupedQuery) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "(hello OR world)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& group = *Optional().filters[0];
  ASSERT_TRUE(SubRequired(group).empty());
  ASSERT_EQ(2, SubOptional(group).size());
  ASSERT_EQ(2, SubOptional(group).terms.size());
  AssertTerm(SubOptional(group).terms[0], kFieldId, "hello");
  AssertTerm(SubOptional(group).terms[1], kFieldId, "world");
}

TEST_F(LuceneParserTest, BoostedGroup) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "(foo bar)^2.5"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& group = *Optional().filters[0];
  EXPECT_FLOAT_EQ(2.5f, group.GetBoost());
  ASSERT_TRUE(SubRequired(group).empty());
  ASSERT_EQ(2, SubOptional(group).size());
  ASSERT_EQ(2, SubOptional(group).terms.size());
  AssertTerm(SubOptional(group).terms[0], kFieldId, "bar");
  AssertTerm(SubOptional(group).terms[1], kFieldId, "foo");
}

TEST_F(LuceneParserTest, ParseError) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "[unclosed"));
  EXPECT_FALSE(ctx.error_message.empty());
}

// Invalid grammar tests

TEST_F(LuceneParserTest, ParseError_UnclosedParenthesis) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "(hello world"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_UnclosedParenthesisNested) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "((foo bar)"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_ExtraClosingParenthesis) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello world)"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_UnclosedBracket) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "[alpha TO omega"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_UnclosedBrace) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "{alpha TO omega"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, RangeMixedBrackets) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "[alpha TO omega}"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "alpha",
              irs::BoundType::Inclusive, "omega", irs::BoundType::Exclusive);
}

TEST_F(LuceneParserTest, ParseError_RangeMissingTO) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "[alpha omega]"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_RangeMissingMinBound) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "[TO omega]"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_RangeMissingMaxBound) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "[alpha TO]"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_TrailingAND) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello AND"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_TrailingOR) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello OR"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_TrailingNOT) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello NOT"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_LeadingAND) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "AND hello"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_LeadingOR) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "OR hello"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_DoubleAND) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello AND AND world"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_FieldMissingValue) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "title:"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_BoostMissingValue) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello^"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_EmptyParentheses) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "()"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_DoubleColon) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "title::hello"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_BoostNonNumeric) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello^abc"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, NotBetweenTerms) {
  // guinea NOT pig -> Optional[guinea], Excluded[pig]
  ASSERT_TRUE(irs::ParseQuery(ctx, "guinea NOT pig"));
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(1, Excluded().size());

  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "guinea");

  ASSERT_EQ(1, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "pig");
}

TEST_F(LuceneParserTest, MinusBetweenTerms) {
  // guinea -pig -> Optional[guinea], Excluded[pig]
  ASSERT_TRUE(irs::ParseQuery(ctx, "guinea -pig"));
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(1, Excluded().size());

  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "guinea");

  ASSERT_EQ(1, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "pig");
}

TEST_F(LuceneParserTest, PlusBetweenTerms) {
  // guinea +pig -> Optional[guinea], Required[pig]
  ASSERT_TRUE(irs::ParseQuery(ctx, "guinea +pig"));
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "pig");

  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "guinea");
}

TEST_F(LuceneParserTest, AndThenOr) {
  // a AND b OR c -> Required[a, b], Optional[c]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND b OR c"));
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "b");

  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "c");
}

TEST_F(LuceneParserTest, OrThenAnd) {
  // a OR b AND c -> Required[b, c], Optional[a]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a OR b AND c"));
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "b");
  AssertTerm(Required().terms[1], kFieldId, "c");

  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "a");
}

TEST_F(LuceneParserTest, FourChainedAnd) {
  // a AND b AND c AND d -> Required[a, b, c, d]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND b AND c AND d"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(4, Required().size());
  ASSERT_EQ(4, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "b");
  AssertTerm(Required().terms[2], kFieldId, "c");
  AssertTerm(Required().terms[3], kFieldId, "d");
}

TEST_F(LuceneParserTest, NotBeforeAnd) {
  // NOT a AND b -> Excluded[a], Required[b]
  ASSERT_TRUE(irs::ParseQuery(ctx, "NOT a AND b"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "a");

  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "b");
}

TEST_F(LuceneParserTest, AndBeforeNot) {
  // a AND NOT b -> Required[a], Excluded[b]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND NOT b"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "a");

  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "b");
}

TEST_F(LuceneParserTest, NotBetweenMultipleTerms) {
  // a NOT b c -> Optional[a, c], Excluded[b]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a NOT b c"));
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(2, Optional().terms.size());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());

  AssertTerm(Optional().terms[0], kFieldId, "a");
  AssertTerm(Optional().terms[1], kFieldId, "c");

  AssertTerm(Excluded().terms[0], kFieldId, "b");
}

TEST_F(LuceneParserTest, AndWithMinusModifier) {
  // a AND -b -> Required[a], Excluded[b]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND -b"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "a");

  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "b");
}

TEST_F(LuceneParserTest, AndWithPlusModifier) {
  // a AND +b -> Required[a, b]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND +b"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Excluded().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "b");
}

TEST_F(LuceneParserTest, ComplexAndNotChain) {
  // a AND -b NOT c NOT d AND e -> Required[a, e], Excluded[b, c, d]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND -b NOT c NOT d AND e"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "e");

  ASSERT_EQ(3, Excluded().size());
  ASSERT_EQ(3, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "b");
  AssertTerm(Excluded().terms[1], kFieldId, "c");
  AssertTerm(Excluded().terms[2], kFieldId, "d");
}

TEST_F(LuceneParserTest, MinusAndChain) {
  // -a AND -b AND -c -> Excluded[a, b, c]
  ASSERT_TRUE(irs::ParseQuery(ctx, "-a AND -b AND -c"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(3, Excluded().size());
  ASSERT_EQ(3, Excluded().terms.size());

  AssertTerm(Excluded().terms[0], kFieldId, "a");
  AssertTerm(Excluded().terms[1], kFieldId, "b");
  AssertTerm(Excluded().terms[2], kFieldId, "c");
}

TEST_F(LuceneParserTest, OrWithMinusModifier) {
  // a OR -b -> Optional[a], Excluded[b]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a OR -b"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());

  AssertTerm(Optional().terms[0], kFieldId, "a");
  AssertTerm(Excluded().terms[0], kFieldId, "b");
}

TEST_F(LuceneParserTest, OrWithPlusModifier) {
  // a OR +b -> Optional[a], Required[b]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a OR +b"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().terms.size());

  AssertTerm(Optional().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[0], kFieldId, "b");
}

TEST_F(LuceneParserTest, MinusOrChain) {
  // -a OR -b -> Excluded[a, b]
  ASSERT_TRUE(irs::ParseQuery(ctx, "-a OR -b"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(2, Excluded().size());
  ASSERT_EQ(2, Excluded().terms.size());

  AssertTerm(Excluded().terms[0], kFieldId, "a");
  AssertTerm(Excluded().terms[1], kFieldId, "b");
}

TEST_F(LuceneParserTest, OrWithMultipleMinusModifiers) {
  // a OR -b OR -c -> Optional[a], Excluded[b, c]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a OR -b OR -c"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  ASSERT_EQ(2, Excluded().size());
  ASSERT_EQ(2, Excluded().terms.size());

  AssertTerm(Optional().terms[0], kFieldId, "a");

  AssertTerm(Excluded().terms[0], kFieldId, "b");
  AssertTerm(Excluded().terms[1], kFieldId, "c");
}

TEST_F(LuceneParserTest, MixedAndOrSimple) {
  // a AND b OR c -> Required[a, b], Optional[c]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND b OR c"));
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "b");
  AssertTerm(Optional().terms[0], kFieldId, "c");
}

TEST_F(LuceneParserTest, MixedOrAndSimple) {
  // a OR b AND c -> Optional[a], Required[b, c]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a OR b AND c"));
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());

  AssertTerm(Optional().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[0], kFieldId, "b");
  AssertTerm(Required().terms[1], kFieldId, "c");
}

TEST_F(LuceneParserTest, AndWithMinusThenOr) {
  // a AND -b OR c -> Required[a], Excluded[b], Optional[c]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND -b OR c"));
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().terms.size());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Excluded().terms[0], kFieldId, "b");
  AssertTerm(Optional().terms[0], kFieldId, "c");
}

TEST_F(LuceneParserTest, OrWithMinusThenAnd) {
  // a OR -b AND c -> Optional[a], Excluded[b], Required[c]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a OR -b AND c"));
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().terms.size());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  ASSERT_EQ(0, root.MinShouldMatch());

  AssertTerm(Required().terms[0], kFieldId, "c");
  AssertTerm(Excluded().terms[0], kFieldId, "b");
  AssertTerm(Optional().terms[0], kFieldId, "a");
}

TEST_F(LuceneParserTest, ComplexMixedAndOrWithModifiers) {
  // +a AND b OR -c AND d -> Required[a, b, d], Excluded[c]
  ASSERT_TRUE(irs::ParseQuery(ctx, "+a AND b OR -c AND d"));
  ASSERT_EQ(3, Required().size());
  ASSERT_EQ(3, Required().terms.size());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  ASSERT_TRUE(Optional().empty());

  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "b");
  AssertTerm(Required().terms[2], kFieldId, "d");

  AssertTerm(Excluded().terms[0], kFieldId, "c");
}

TEST_F(LuceneParserTest, PlusOrMinusAnd) {
  // +a OR -b AND c -> Required[a, c], Excluded[b]
  ASSERT_TRUE(irs::ParseQuery(ctx, "+a OR -b AND c"));
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  ASSERT_TRUE(Optional().empty());

  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Excluded().terms[0], kFieldId, "b");
  AssertTerm(Required().terms[1], kFieldId, "c");
}

TEST_F(LuceneParserTest, AndOrAndFlat) {
  // a AND b OR -c AND d -> Required[a, b, d], Excluded[c]
  // Flat Lucene-like behavior: modifiers create MUST/MUST_NOT regardless of OR
  // This is NOT grouped as (a AND b) OR (-c AND d) - it's flat!
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND b OR -c AND d"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(3, Required().size());
  ASSERT_EQ(3, Required().terms.size());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "b");

  AssertTerm(Excluded().terms[0], kFieldId, "c");

  AssertTerm(Required().terms[2], kFieldId, "d");
}

TEST_F(LuceneParserTest, ManyImplicitOr) {
  // a b c d e -> Optional[a, b, c, d, e]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a b c d e"));
  ASSERT_TRUE(Required().empty());
  ASSERT_TRUE(Excluded().empty());
  ASSERT_EQ(5, Optional().size());
  ASSERT_EQ(5, Optional().terms.size());

  const char* expected[] = {"a", "b", "c", "d", "e"};
  for (size_t i = 0; i < 5; ++i) {
    EXPECT_EQ(expected[i],
              irs::ViewCast<char>(irs::bytes_view{Optional().terms[i].term}));
  }
}

TEST_F(LuceneParserTest, AllExcluded) {
  // -a -b -> Excluded[a, b]
  ASSERT_TRUE(irs::ParseQuery(ctx, "-a -b"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(2, Excluded().size());
  ASSERT_EQ(2, Excluded().terms.size());

  AssertTerm(Excluded().terms[0], kFieldId, "a");
  AssertTerm(Excluded().terms[1], kFieldId, "b");
}

TEST_F(LuceneParserTest, AllRequired) {
  // +a +b +c -> Required[a, b, c]
  ASSERT_TRUE(irs::ParseQuery(ctx, "+a +b +c"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(3, Required().size());
  ASSERT_EQ(3, Required().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "b");
  AssertTerm(Required().terms[2], kFieldId, "c");
}

TEST_F(LuceneParserTest, BoostedPhrase) {
  // "hello world"^2 -> Optional[phrase^2]
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"hello world\"^2"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPhrase(*Optional().filters[0], kFieldId, 2.0f);
}

TEST_F(LuceneParserTest, BoostedPhraseFloat) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"hello world\"^1.5"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPhrase(*Optional().filters[0], kFieldId, 1.5f);
}

TEST_F(LuceneParserTest, FieldWithBoost) {
  // title:hello^3 -> Optional[title:hello^3]
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:hello^3"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello", 3.0f);
}

TEST_F(LuceneParserTest, FieldWithRange) {
  // date:[aaa TO zzz] -> Optional[date:range]
  ASSERT_TRUE(irs::ParseQuery(ctx, "date:[aaa TO zzz]"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "aaa",
              irs::BoundType::Inclusive, "zzz", irs::BoundType::Inclusive);
}

TEST_F(LuceneParserTest, FieldWithExclusiveRange) {
  // price:{low TO high} -> Optional[price:range exclusive]
  ASSERT_TRUE(irs::ParseQuery(ctx, "price:{low TO high}"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "low",
              irs::BoundType::Exclusive, "high", irs::BoundType::Exclusive);
}

TEST_F(LuceneParserTest, FieldWithGroupedAnd) {
  // title:(a AND b) -> Optional[group(Required[title:a, title:b])]
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:(a AND b)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& group = *Optional().filters[0];
  ASSERT_TRUE(SubOptional(group).empty());
  ASSERT_EQ(2, SubRequired(group).size());
  ASSERT_EQ(2, SubRequired(group).terms.size());

  AssertTerm(SubRequired(group).terms[0], kFieldId, "a");
  AssertTerm(SubRequired(group).terms[1], kFieldId, "b");
}

TEST_F(LuceneParserTest, NotGroup) {
  // NOT (a b) -> Excluded[group]
  ASSERT_TRUE(irs::ParseQuery(ctx, "NOT (a b)"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().filters.size());

  const auto& group = *Excluded().filters[0];
  ASSERT_EQ(2, SubOptional(group).size());
}

TEST_F(LuceneParserTest, BoostedFuzzy) {
  // hello~2^3 -> Optional[fuzzy(hello, dist=2, boost=3)]
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello~2^3"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "hello", 2, 3.0f);
}

TEST_F(LuceneParserTest, BoostedFuzzyFloat) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello~1^0.5"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "hello", 1, 0.5f);
}

TEST_F(LuceneParserTest, FieldWithFuzzy) {
  // title:hello~1 -> Optional[title:fuzzy(hello, 1)]
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:hello~1"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "hello", 1);
}

TEST_F(LuceneParserTest, FieldWithPrefix) {
  // title:hel* -> Optional[title:prefix(hel)]
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:hel*"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPrefix(*Optional().filters[0], kFieldId, "hel");
}

TEST_F(LuceneParserTest, BoostedPrefix) {
  // hel*^2 -> Optional[prefix(hel)^2]
  ASSERT_TRUE(irs::ParseQuery(ctx, "hel*^2"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPrefix(*Optional().filters[0], kFieldId, "hel", 2.0f);
}

TEST_F(LuceneParserTest, BoostedPrefixFloat) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hel*^0.8"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPrefix(*Optional().filters[0], kFieldId, "hel", 0.8f);
}

TEST_F(LuceneParserTest, MixedAndImplicitOrAnd) {
  // a AND b c AND d -> Required[a, b, c, d]
  // AND grabs its immediate neighbors; second AND also promotes c
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND b c AND d"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(4, Required().size());
  ASSERT_EQ(4, Required().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "b");
  AssertTerm(Required().terms[2], kFieldId, "c");
  AssertTerm(Required().terms[3], kFieldId, "d");
}

TEST_F(LuceneParserTest, PlusAndMinusGroup) {
  // +(a b) -(c d) -> Required[group(a,b)], Excluded[group(c,d)]
  ASSERT_TRUE(irs::ParseQuery(ctx, "+(a b) -(c d)"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().filters.size());

  const auto& group1 = *Required().filters[0];
  ASSERT_EQ(2, SubOptional(group1).size());

  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().filters.size());
  const auto& group2 = *Excluded().filters[0];
  ASSERT_EQ(2, SubOptional(group2).size());
}

TEST_F(LuceneParserTest, FieldWithWildcard) {
  // title:h*llo -> Optional[title:wildcard(h*llo)]
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:h*llo"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "h%llo");
}

TEST_F(LuceneParserTest, RangeWithUnboundedMax) {
  // [alpha TO *] -> Optional[range(alpha, unbounded)]
  ASSERT_TRUE(irs::ParseQuery(ctx, "[alpha TO *]"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "alpha",
              irs::BoundType::Inclusive, "", irs::BoundType::Unbounded);
}

TEST_F(LuceneParserTest, RangeFullyUnbounded) {
  // [* TO *] -> Optional[range(unbounded, unbounded)]
  ASSERT_TRUE(irs::ParseQuery(ctx, "[* TO *]"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "", irs::BoundType::Unbounded,
              "", irs::BoundType::Unbounded);
}

TEST_F(LuceneParserTest, MultipleFieldQueries) {
  // title:foo AND author:bar AND year:[start TO end]
  ASSERT_TRUE(
    irs::ParseQuery(ctx, "title:foo AND author:bar AND year:[start TO end]"))
    << ctx.error_message;
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(3, Required().size());
  ASSERT_EQ(2, Required().terms.size());
  ASSERT_EQ(1, Required().filters.size());

  AssertTerm(Required().terms[0], kFieldId, "bar");

  AssertTerm(Required().terms[1], kFieldId, "foo");

  AssertRange(*Required().filters[0], kFieldId, "start",
              irs::BoundType::Inclusive, "end", irs::BoundType::Inclusive);
}

TEST_F(LuceneParserTest, NestedGroupsWithModifiers) {
  // +(a (b OR c)) -d -> Required[group], Excluded[d]
  ASSERT_TRUE(irs::ParseQuery(ctx, "+(a (b OR c)) -d"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().filters.size());

  const auto& group = *Required().filters[0];
  ASSERT_EQ(2, SubOptional(group).size());

  ASSERT_EQ(1, SubOptional(group).terms.size());
  AssertTerm(SubOptional(group).terms[0], kFieldId, "a");
  ASSERT_EQ(1, SubOptional(group).filters.size());
  const auto& inner = *SubOptional(group).filters[0];
  ASSERT_EQ(2, SubOptional(inner).size());

  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "d");
}

TEST_F(LuceneParserTest, PhraseWithSlop) {
  // "hello world"~3 -> Optional[phrase with slop]
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"hello world\"~3"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPhrase(*Optional().filters[0], kFieldId, 0.0f, 3);
}

TEST_F(LuceneParserTest, PhraseWithSlopAndBoost) {
  // "hello world"~3^2 -> Optional[phrase with slop and boost]
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"hello world\"~3^2"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPhrase(*Optional().filters[0], kFieldId, 2.0f, 3);
}

TEST_F(LuceneParserTest, FieldPhraseWithSlop) {
  // title:"hello world"~4 -> Optional[title:phrase with slop]
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:\"hello world\"~4"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPhrase(*Optional().filters[0], kFieldId, 0.0f, 4);
}

TEST_F(LuceneParserTest, AndOrChain) {
  // a AND b OR c AND d -> Required[a, b, c, d]
  // First AND promotes a,b; OR leaves c in Optional; second AND promotes c,d
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND b OR c AND d"));
  // After "a AND b": Required[a, b], Optional[]
  // After "OR c": Required[a, b], Optional[c]
  // After "AND d": Required[a, b, c, d], Optional[]
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(4, Required().size());
  ASSERT_EQ(4, Required().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "a");
  AssertTerm(Required().terms[1], kFieldId, "b");
  AssertTerm(Required().terms[2], kFieldId, "c");
  AssertTerm(Required().terms[3], kFieldId, "d");
}

TEST_F(LuceneParserTest, ParseError_TrailingPlus) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello +"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_TrailingMinus) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello -"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_DoubleOR) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello OR OR world"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, ParseError_AndOr) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "hello AND OR world"));
  EXPECT_NE(std::string::npos, ctx.error_message.find("syntax error"));
}

TEST_F(LuceneParserTest, QuestionMarkWildcard) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "Te?m"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "te_m");
}

TEST_F(LuceneParserTest, MultipleQuestionMarkWildcard) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "T??m"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "t__m");
}

TEST_F(LuceneParserTest, FieldQuestionMarkWildcard) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:Te?m"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "te_m");
}

TEST_F(LuceneParserTest, WildcardHeadIsLiteral) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "a_?"));
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "a\\__");
}

TEST_F(LuceneParserTest, WildcardHeadKeepsPercent) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "x%y?"));
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "x\\%y_");
}

TEST_F(LuceneParserTest, WildcardHeadKeepsBackslash) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "x\\\\y?"));
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "x\\\\y_");
}

TEST_F(LuceneParserTest, FnWildcardTermIsLiteral) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:wildcard(a_b)"));
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "a\\_b");
}

TEST_F(LuceneParserTest, SuffixQuery) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "*suffix"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "%suffix");
}

TEST_F(LuceneParserTest, FieldSuffixQuery) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:*suffix"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "%suffix");
}

TEST_F(LuceneParserTest, EscapedMinus) {
  // `a-b` is one term to the query and two words to the analyzer, which is
  // what Lucene asks for under the default operator
  ASSERT_TRUE(irs::ParseQuery(ctx, "a\\-b"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& parts = SubOptional(*Optional().filters[0]);
  ASSERT_EQ(2, parts.size());
  ASSERT_EQ(2, parts.terms.size());
  AssertTerm(parts.terms[0], kFieldId, "a");
  AssertTerm(parts.terms[1], kFieldId, "b");
}

TEST_F(LuceneParserTest, EscapedColon) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "a\\:b"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "a:b");
}

TEST_F(LuceneParserTest, EscapedStar) {
  // an escaped star is a star, not the place a pattern begins
  ASSERT_TRUE(irs::ParseQuery(ctx, "a\\*b"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& parts = SubOptional(*Optional().filters[0]);
  ASSERT_EQ(2, parts.size());
  ASSERT_EQ(2, parts.terms.size());
  AssertTerm(parts.terms[0], kFieldId, "a");
  AssertTerm(parts.terms[1], kFieldId, "b");
}

TEST_F(LuceneParserTest, DoubleAmpersandAnd) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello && world"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "hello");
  AssertTerm(Required().terms[1], kFieldId, "world");
}

TEST_F(LuceneParserTest, DoublePipeOr) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello || world"));
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(2, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello");
  AssertTerm(Optional().terms[1], kFieldId, "world");
}

TEST_F(LuceneParserTest, ExclamationNot) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "!hello"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().terms.size());
  AssertTerm(Excluded().terms[0], kFieldId, "hello");
}

TEST_F(LuceneParserTest, BoostedRange) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "[a TO z]^2"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "a", irs::BoundType::Inclusive,
              "z", irs::BoundType::Inclusive, 2.0f);
}

TEST_F(LuceneParserTest, BoostedRangeFloat) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "[a TO z]^0.5"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "a", irs::BoundType::Inclusive,
              "z", irs::BoundType::Inclusive, 0.5f);
}

TEST_F(LuceneParserTest, BoostedWildcard) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "h*llo^2"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "h%llo", 2.0f);
}

TEST_F(LuceneParserTest, BoostedWildcardFloat) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "h*llo^1.7"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "h%llo", 1.7f);
}

TEST_F(LuceneParserTest, TabSeparator) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello\tworld"));
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(2, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello");
  AssertTerm(Optional().terms[1], kFieldId, "world");
}

TEST_F(LuceneParserTest, NewlineSeparator) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "hello\nworld"));
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(2, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello");
  AssertTerm(Optional().terms[1], kFieldId, "world");
}

TEST_F(LuceneParserTest, TermStartingWithDigits) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "2024abc"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "2024abc");
}

TEST_F(LuceneParserTest, RangeMixedBraceToSquare) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "{alpha TO omega]"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "alpha",
              irs::BoundType::Exclusive, "omega", irs::BoundType::Inclusive);
}

TEST_F(LuceneParserTest, RangeAndTerm) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "[a TO z] AND foo"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(1, Required().filters.size());
  ASSERT_EQ(1, Required().terms.size());

  AssertRange(*Required().filters[0], kFieldId, "a", irs::BoundType::Inclusive,
              "z", irs::BoundType::Inclusive);

  AssertTerm(Required().terms[0], kFieldId, "foo");
}

TEST_F(LuceneParserTest, SingleCharTerm) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "a"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "a");
}

TEST_F(LuceneParserTest, StandaloneNumber) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "123"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "123");
}

TEST_F(LuceneParserTest, StandaloneFloat) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "1.5"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "1.5");
}

TEST_F(LuceneParserTest, ToIsAWordOutsideARange) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "TO"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "to");
}

TEST_F(LuceneParserTest, ToBesideAWord) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "+alpha +TO"));
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "alpha");
  AssertTerm(Required().terms[1], kFieldId, "to");
}

TEST_F(LuceneParserTest, FuzzyNumber) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "12345~1"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "12345", 1);
}

TEST_F(LuceneParserTest, FuzzyFloat) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "1.5~1"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "1.5", 1);
}

TEST_F(LuceneParserTest, ComparisonWithANumber) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "title<20000"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "", irs::BoundType::Unbounded,
              "20000", irs::BoundType::Exclusive);
}

TEST_F(LuceneParserTest, ComparisonWithAFloat) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "title>=1.5"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "1.5",
              irs::BoundType::Inclusive, "", irs::BoundType::Unbounded);
}

TEST_F(LuceneParserTest, FnOrOverNumbers) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:or(12345 94105)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& any = SubOptional(*Optional().filters[0]);
  ASSERT_EQ(2, any.size());
  ASSERT_EQ(2, any.terms.size());
  AssertTerm(any.terms[0], kFieldId, "12345");
  AssertTerm(any.terms[1], kFieldId, "94105");
}

TEST_F(LuceneParserTest, FnAtLeastCountsBeforeItsNumbers) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:atLeast(2 2019 2020 2021)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& any = AsBoolean(*Optional().filters[0]);
  EXPECT_EQ(3, any.Size(irs::Occur::Should));
  EXPECT_EQ(2, any.MinShouldMatch());
}

TEST_F(LuceneParserTest, FnPhraseOverANumber) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:phrase(world war 2)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  EXPECT_EQ(3, phrase.options().size());
}

TEST_F(LuceneParserTest, FnWildcardOverANumber) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:wildcard(2020)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "2020");
}

TEST_F(LuceneParserTest, FnFuzzyTermOverANumber) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:fuzzyTerm(12345)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "12345", 2);
}

TEST_F(LuceneParserTest, FnFuzzyTermOverANumberWithDistance) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:fuzzyTerm(12345 1)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "12345", 1);
}

TEST_F(LuceneParserTest, NGramOverANumber) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:ngram(0.5 covid 19)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& ngram =
    irs::utils::downCast<irs::ByNGramSimilarity>(*Optional().filters[0]);
  EXPECT_FLOAT_EQ(0.5f, ngram.options().threshold);
  EXPECT_EQ(2, ngram.options().ngrams.size());
}

TEST_F(LuceneParserTest, ParseError_EmptyQuery) {
  ASSERT_FALSE(irs::ParseQuery(ctx, ""));
}

TEST_F(LuceneParserTest, ParseError_WhitespaceOnly) {
  ASSERT_FALSE(irs::ParseQuery(ctx, "   "));
}

TEST_F(LuceneParserTest, FieldRestoresAfterSingleTerm) {
  // title:hello world -> hello=title, world=content (default)
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:hello world"));
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(2, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello");

  AssertTerm(Optional().terms[1], kFieldId, "world");
}

TEST_F(LuceneParserTest, FieldScopeWithAnd) {
  // title:a AND b -> a=title, b=content; both Required
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:a AND b"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "a");

  AssertTerm(Required().terms[1], kFieldId, "b");
}

TEST_F(LuceneParserTest, DifferentFieldsWithAnd) {
  // title:a AND author:b -> a=title, b=author; both Required
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:a AND author:b"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "a");

  AssertTerm(Required().terms[1], kFieldId, "b");
}

TEST_F(LuceneParserTest, TwoAndGroupsOrd) {
  // (a AND b) OR (c AND d) -> Optional[group(Req[a,b]), group(Req[c,d])]
  ASSERT_TRUE(irs::ParseQuery(ctx, "(a AND b) OR (c AND d)"));
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(2, Optional().filters.size());
  const auto& g1 = *Optional().filters[0];
  ASSERT_TRUE(SubOptional(g1).empty());
  ASSERT_EQ(2, SubRequired(g1).size());
  ASSERT_EQ(2, SubRequired(g1).terms.size());
  AssertTerm(SubRequired(g1).terms[0], kFieldId, "a");
  AssertTerm(SubRequired(g1).terms[1], kFieldId, "b");

  const auto& g2 = *Optional().filters[1];
  ASSERT_TRUE(SubOptional(g2).empty());
  ASSERT_EQ(2, SubRequired(g2).size());
  ASSERT_EQ(2, SubRequired(g2).terms.size());
  AssertTerm(SubRequired(g2).terms[0], kFieldId, "c");
  AssertTerm(SubRequired(g2).terms[1], kFieldId, "d");
}

TEST_F(LuceneParserTest, NotAndGroup) {
  // NOT (a AND b) -> Excluded[group(Req[a,b])]
  ASSERT_TRUE(irs::ParseQuery(ctx, "NOT (a AND b)"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().filters.size());

  const auto& group = *Excluded().filters[0];
  ASSERT_TRUE(SubOptional(group).empty());
  ASSERT_EQ(2, SubRequired(group).size());
}

TEST_F(LuceneParserTest, ModifiersInsideFieldGroup) {
  // field:(+a -b c) -> group with a=Required, b=Excluded, c=Optional
  ASSERT_TRUE(irs::ParseQuery(ctx, "field:(+a -b c)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& group = *Optional().filters[0];
  ASSERT_EQ(1, SubOptional(group).size());
  ASSERT_EQ(1, SubRequired(group).size());
  ASSERT_EQ(1, SubExcluded(group).size());

  ASSERT_EQ(1, SubOptional(group).terms.size());
  AssertTerm(SubOptional(group).terms[0], kFieldId, "c");

  ASSERT_EQ(1, SubRequired(group).terms.size());
  AssertTerm(SubRequired(group).terms[0], kFieldId, "a");

  ASSERT_EQ(1, SubExcluded(group).terms.size());
  AssertTerm(SubExcluded(group).terms[0], kFieldId, "b");
}

TEST_F(LuceneParserTest, AndWithGroupInMiddle) {
  // a AND (b OR c) AND d -> Required[a, group(Opt[b,c]), d]
  ASSERT_TRUE(irs::ParseQuery(ctx, "a AND (b OR c) AND d"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(3, Required().size());
  ASSERT_EQ(2, Required().terms.size());
  ASSERT_EQ(1, Required().filters.size());

  AssertTerm(Required().terms[0], kFieldId, "a");

  const auto& group = *Required().filters[0];
  ASSERT_EQ(2, SubOptional(group).size());

  AssertTerm(Required().terms[1], kFieldId, "d");
}

TEST_F(LuceneParserTest, DeeplyNestedFieldGroups) {
  // title:(author:(a b) c) d
  // a,b = author field inside inner group
  // c = title field in outer group
  // d = default content field
  ASSERT_TRUE(irs::ParseQuery(ctx, "title:(author:(a b) c) d"));
  // First: outer group (title-scoped)
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  ASSERT_EQ(1, Optional().terms.size());
  const auto& outer = *Optional().filters[0];
  ASSERT_TRUE(SubRequired(outer).empty());
  ASSERT_EQ(2, SubOptional(outer).size());

  // Inner group (author-scoped)
  ASSERT_EQ(1, SubOptional(outer).filters.size());
  const auto& inner = *SubOptional(outer).filters[0];
  ASSERT_TRUE(SubRequired(inner).empty());
  ASSERT_EQ(2, SubOptional(inner).size());
  ASSERT_EQ(2, SubOptional(inner).terms.size());
  AssertTerm(SubOptional(inner).terms[0], kFieldId, "a");
  AssertTerm(SubOptional(inner).terms[1], kFieldId, "b");

  ASSERT_EQ(1, SubOptional(outer).terms.size());
  AssertTerm(SubOptional(outer).terms[0], kFieldId, "c");

  // Second: d with default field
  AssertTerm(Optional().terms[0], kFieldId, "d");
}

TEST_F(LuceneParserTest, ThreeLevelNestedGroups) {
  // ((a AND b) OR c) AND d
  // Inner group: Req[a,b]. Middle group: Opt[inner, c]. AND promotes middle+d.
  ASSERT_TRUE(irs::ParseQuery(ctx, "((a AND b) OR c) AND d"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(1, Required().filters.size());
  ASSERT_EQ(1, Required().terms.size());

  const auto& middle = *Required().filters[0];
  ASSERT_EQ(2, SubOptional(middle).size());

  ASSERT_EQ(1, SubOptional(middle).filters.size());
  const auto& inner = *SubOptional(middle).filters[0];
  ASSERT_TRUE(SubOptional(inner).empty());
  ASSERT_EQ(2, SubRequired(inner).size());
  ASSERT_EQ(2, SubRequired(inner).terms.size());
  AssertTerm(SubRequired(inner).terms[0], kFieldId, "a");
  AssertTerm(SubRequired(inner).terms[1], kFieldId, "b");

  ASSERT_EQ(1, SubOptional(middle).terms.size());
  AssertTerm(SubOptional(middle).terms[0], kFieldId, "c");

  AssertTerm(Required().terms[0], kFieldId, "d");
}

TEST_F(LuceneParserTest, NestedGroupsWithMixedOperators) {
  // (+(a b) AND (c OR d)) OR e
  // Inner: +group(a,b) AND group(c,d) -> all Required in outer group
  // Then OR e at top level
  ASSERT_TRUE(irs::ParseQuery(ctx, "(+(a b) AND (c OR d)) OR e"));
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  ASSERT_EQ(1, Optional().terms.size());
  const auto& outer = *Optional().filters[0];
  ASSERT_TRUE(SubOptional(outer).empty());
  ASSERT_EQ(2, SubRequired(outer).size());
  ASSERT_EQ(2, SubRequired(outer).filters.size());

  const auto& g1 = *SubRequired(outer).filters[0];
  ASSERT_EQ(2, SubOptional(g1).size());
  ASSERT_EQ(2, SubOptional(g1).terms.size());
  AssertTerm(SubOptional(g1).terms[0], kFieldId, "a");
  AssertTerm(SubOptional(g1).terms[1], kFieldId, "b");

  const auto& g2 = *SubRequired(outer).filters[1];
  ASSERT_EQ(2, SubOptional(g2).size());
  ASSERT_EQ(2, SubOptional(g2).terms.size());
  AssertTerm(SubOptional(g2).terms[0], kFieldId, "c");
  AssertTerm(SubOptional(g2).terms[1], kFieldId, "d");

  AssertTerm(Optional().terms[0], kFieldId, "e");
}

TEST_F(LuceneParserTest, DeeplyNestedNotGroups) {
  // NOT (NOT (a AND b))
  // Outer exclusion holds a group that excludes the AND group in turn
  ASSERT_TRUE(irs::ParseQuery(ctx, "NOT (NOT (a AND b))"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(1, Excluded().size());
  ASSERT_EQ(1, Excluded().filters.size());

  // Middle group excludes the inner group
  const auto& middle = *Excluded().filters[0];
  ASSERT_TRUE(SubOptional(middle).empty());
  ASSERT_TRUE(SubRequired(middle).empty());
  ASSERT_EQ(1, SubExcluded(middle).size());
  ASSERT_EQ(1, SubExcluded(middle).filters.size());

  const auto& inner = *SubExcluded(middle).filters[0];
  ASSERT_TRUE(SubOptional(inner).empty());
  ASSERT_EQ(2, SubRequired(inner).size());
  ASSERT_EQ(2, SubRequired(inner).terms.size());
  AssertTerm(SubRequired(inner).terms[0], kFieldId, "a");
  AssertTerm(SubRequired(inner).terms[1], kFieldId, "b");
}

TEST_F(LuceneParserTest, ComplexMultiFieldNested) {
  // title:(+hello -world) AND author:(foo OR bar)^2
  ASSERT_TRUE(
    irs::ParseQuery(ctx, "title:(+hello -world) AND author:(foo OR bar)^2"))
    << ctx.error_message;
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().size());
  ASSERT_EQ(2, Required().filters.size());

  const auto& g1 = *Required().filters[0];
  ASSERT_TRUE(SubOptional(g1).empty());
  ASSERT_EQ(1, SubRequired(g1).size());
  ASSERT_EQ(1, SubRequired(g1).terms.size());
  AssertTerm(SubRequired(g1).terms[0], kFieldId, "hello");
  ASSERT_EQ(1, SubExcluded(g1).size());
  ASSERT_EQ(1, SubExcluded(g1).terms.size());
  AssertTerm(SubExcluded(g1).terms[0], kFieldId, "world");

  const auto& g2 = *Required().filters[1];
  EXPECT_FLOAT_EQ(2.0f, g2.GetBoost());
  ASSERT_EQ(2, SubOptional(g2).size());
  ASSERT_EQ(2, SubOptional(g2).terms.size());
  AssertTerm(SubOptional(g2).terms[0], kFieldId, "bar");
  AssertTerm(SubOptional(g2).terms[1], kFieldId, "foo");
}

// Query: "+open source software licenses"
// Expected: required=[open], optional=[licenses, software, source]
TEST_F(LuceneParserTest, RequiredWithOptionals) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "+open source software licenses"))
    << ctx.error_message;
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().terms.size());
  ASSERT_EQ(3, Optional().size());
  ASSERT_EQ(3, Optional().terms.size());

  AssertTerm(Required().terms[0], kFieldId, "open");
  AssertTerm(Optional().terms[0], kFieldId, "licenses");
  AssertTerm(Optional().terms[1], kFieldId, "software");
  AssertTerm(Optional().terms[2], kFieldId, "source");
}

// Query: "+open" -- required only, no optional
TEST_F(LuceneParserTest, RequiredOnly) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "+open"));
  ASSERT_EQ(1, Required().size());
  ASSERT_EQ(1, Required().terms.size());
  ASSERT_TRUE(Optional().empty());
  AssertTerm(Required().terms[0], kFieldId, "open");
}

// Query: "open source" -- optional only (no + prefix), no required
TEST_F(LuceneParserTest, OptionalOnly) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "open source"));
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(2, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "open");
  AssertTerm(Optional().terms[1], kFieldId, "source");
}

}  // namespace

// What a term is: everything the syntax has not claimed, run through the
// analyzer -- Lucene's `_TERM_START_CHAR` and `getFieldQuery`.

TEST_F(LuceneParserTest, TermIsAnalyzed) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "Hello"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "hello");
}

TEST_F(LuceneParserTest, TermNotAscii) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "Z\xc3\xbcrich"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "z\xc3\xbcrich");
}

TEST_F(LuceneParserTest, TermWithDots) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "u.s.a"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "u.s.a");
}

TEST_F(LuceneParserTest, TermWithApostrophe) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "don't"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "don't");
}

TEST_F(LuceneParserTest, PrefixIsNormalized) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "Hel*"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPrefix(*Optional().filters[0], kFieldId, "hel");
}

TEST_F(LuceneParserTest, FuzzyIsNormalized) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "Hello~1"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "hello", 1);
}

TEST_F(LuceneParserTest, RegexKeepsItsPattern) {
  // `.` and `*` mean what a regular expression means by them
  ASSERT_TRUE(irs::ParseQuery(ctx, "/hel.o/"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& regex =
    irs::utils::downCast<irs::ByRegexp>(*Optional().filters[0]);
  EXPECT_EQ(kFieldId, regex.field_id());
  EXPECT_EQ("hel.o",
            irs::ViewCast<char>(irs::bytes_view{regex.options().pattern}));
}

// Phrases are read as a list of parts rather than one string taken apart
// afterwards.

TEST_F(LuceneParserTest, PhraseKeepsPunctuation) {
  // the analyzer decides what `rock-n-roll` is, not the lexer
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"rock-n-roll\""));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertPhrase(*Optional().filters[0], kFieldId);
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  EXPECT_EQ(3, phrase.options().size());
}

TEST_F(LuceneParserTest, PhraseWithNumber) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"world war 2\""));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  EXPECT_EQ(3, phrase.options().size());
}

TEST_F(LuceneParserTest, PhraseWithGap) {
  // `1-3` says how far the part after it may sit from the part before
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"alpha 1-3 beta\""));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  EXPECT_EQ(2, phrase.options().size());
}

TEST_F(LuceneParserTest, PhraseGapOutOfRangeIsRefused) {
  for (const auto* query :
       {"\"a 4294967296-* b\"", "\"a 7-* b 4294967296-* c\"",
        "\"a 4294967295-* b\"", "\"a 2147483648-* b\"", "\"a 1-4294967296 b\"",
        "\"a 99999999999-1 b\"", "\"a 0-4294967295 b\"", "\"a 0-2147483648 b\"",
        "\"a 5-2 b\""}) {
    SCOPED_TRACE(query);
    irs::BooleanFilter fresh;
    irs::ParserContext fresh_ctx{fresh, kFieldId, irs::StringLayout::kStrings,
                                 *tokenizer};
    fresh_ctx.fields = &any_field;
    EXPECT_ANY_THROW(irs::ParseQuery(fresh_ctx, query));
  }
}

TEST_F(LuceneParserTest, PhraseTooWideIsRefused) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"a 2147483647-2147483647 b\""));
  irs::BooleanFilter fresh;
  irs::ParserContext fresh_ctx{fresh, kFieldId, irs::StringLayout::kStrings,
                               *tokenizer};
  fresh_ctx.fields = &any_field;
  EXPECT_ANY_THROW(
    irs::ParseQuery(fresh_ctx, "\"a 2147483647-2147483647 b 1-1 c\""));
}

TEST_F(LuceneParserTest, NumberOutOfRangeIsRefused) {
  for (const auto* query :
       {"fn:maxgaps(4294967296 fn:ordered(a b))",
        "fn:maxwidth(4294967296 fn:ordered(a b))", "(a b c)@4294967298",
        "fn:atLeast(4294967296 a b)", "fn:fuzzyTerm(a 4294967296)",
        "fn:ngram(4294967296 a b)"}) {
    SCOPED_TRACE(query);
    irs::BooleanFilter fresh;
    irs::ParserContext fresh_ctx{fresh, kFieldId, irs::StringLayout::kStrings,
                                 *tokenizer};
    fresh_ctx.fields = &any_field;
    EXPECT_ANY_THROW(irs::ParseQuery(fresh_ctx, query));
  }
  EXPECT_TRUE(irs::ParseQuery(ctx, "4294967296"));
}

TEST_F(LuceneParserTest, SlopOutOfRangeIsRefused) {
  for (const auto* query :
       {"\"a b\"~65536", "\"a b\"~2147483647", "\"a 1-* b\"~2147483647",
        "\"a 1-3 b\"~2147483647", "\"a b\"^2~2147483647",
        "\"a b\"~999999999999999999999999999999999999999"}) {
    SCOPED_TRACE(query);
    irs::BooleanFilter fresh;
    irs::ParserContext fresh_ctx{fresh, kFieldId, irs::StringLayout::kStrings,
                                 *tokenizer};
    fresh_ctx.fields = &any_field;
    EXPECT_ANY_THROW(irs::ParseQuery(fresh_ctx, query));
  }
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"a b\"~65535"));
  ASSERT_EQ(1, Optional().filters.size());
  EXPECT_EQ(65535U, irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0])
                      .options()
                      .slop());
}

TEST_F(LuceneParserTest, FloatOutOfRangeIsRefused) {
  for (const auto* query :
       {"a^999999999999999999999999999999999999999.5",
        "fn:ngram(999999999999999999999999999999999999999.5 a b)"}) {
    SCOPED_TRACE(query);
    irs::BooleanFilter fresh;
    irs::ParserContext fresh_ctx{fresh, kFieldId, irs::StringLayout::kStrings,
                                 *tokenizer};
    fresh_ctx.fields = &any_field;
    EXPECT_ANY_THROW(irs::ParseQuery(fresh_ctx, query));
  }
  EXPECT_TRUE(
    irs::ParseQuery(ctx, "999999999999999999999999999999999999999.5"));
}

TEST_F(LuceneParserTest, PhraseGapZeroIsTheSamePosition) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"a 0-0 b\""));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(2, phrase.options().size());
  const auto& b = *std::next(phrase.options().begin());
  EXPECT_EQ(0, b.offs_min);
  EXPECT_EQ(0, b.offs_max);
}

TEST_F(LuceneParserTest, PhraseGapAtTheLimit) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"a 2147483646-* b 0-1 c\""));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(3, phrase.options().size());
  const auto& b = *std::next(phrase.options().begin());
  EXPECT_EQ(2147483646U, b.offs_min);
  EXPECT_EQ(irs::pos_limits::kOpenGap, b.offs_max);
  const auto& c = *std::next(phrase.options().begin(), 2);
  EXPECT_EQ(0U, c.offs_min);
  EXPECT_EQ(1U, c.offs_max);
}

TEST_F(LuceneParserTest, PhraseWithOpenGap) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"alpha 1-* beta\""));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(2, phrase.options().size());
  const auto& beta = *std::next(phrase.options().begin());
  EXPECT_EQ(1, beta.offs_min);
  EXPECT_EQ(irs::pos_limits::kOpenGap, beta.offs_max);
}

TEST_F(LuceneParserTest, PhraseWithZeroOpenGap) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"alpha 0-* beta\""));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(2, phrase.options().size());
  const auto& beta = *std::next(phrase.options().begin());
  EXPECT_EQ(0, beta.offs_min);
  EXPECT_EQ(irs::pos_limits::kOpenGap, beta.offs_max);
}

TEST_F(LuceneParserTest, PhraseWithOpenAndBoundedGaps) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"a 2-* b 1-3 c\""));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(3, phrase.options().size());
  const auto& b = *std::next(phrase.options().begin());
  const auto& c = *std::next(phrase.options().begin(), 2);
  EXPECT_EQ(2, b.offs_min);
  EXPECT_EQ(irs::pos_limits::kOpenGap, b.offs_max);
  EXPECT_EQ(1, c.offs_min);
  EXPECT_EQ(3, c.offs_max);
}

TEST_F(LuceneParserTest, FnOrderedJunctionsAreOpen) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:ordered(a b c)"));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(3, phrase.options().size());
  for (auto it = std::next(phrase.options().begin());
       it != phrase.options().end(); ++it) {
    EXPECT_EQ(1, it->offs_min);
    EXPECT_EQ(irs::pos_limits::kOpenGap, it->offs_max);
  }
}

TEST_F(LuceneParserTest, PhraseDigitsDashStarIsAGapUnlessEscaped) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"covid 19-* cases\""));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& gap = irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(2, gap.options().size());
  const auto& cases = *std::next(gap.options().begin());
  EXPECT_EQ(19, cases.offs_min);
  EXPECT_EQ(irs::pos_limits::kOpenGap, cases.offs_max);

  irs::BooleanFilter fresh;
  irs::ParserContext fresh_ctx{fresh, kFieldId, irs::StringLayout::kStrings,
                               *tokenizer};
  fresh_ctx.fields = &any_field;
  ASSERT_TRUE(irs::ParseQuery(fresh_ctx, "\"covid 19\\-* cases\""));
  const auto& filters = fresh.Bucket(irs::Occur::Should).filters;
  ASSERT_EQ(1, filters.size());
  const auto& prefix = irs::utils::downCast<irs::ByPhrase>(*filters[0]);
  ASSERT_EQ(3, prefix.options().size());
  for (const auto& part : prefix.options()) {
    EXPECT_NE(irs::pos_limits::kOpenGap, part.offs_max);
  }
}

TEST_F(LuceneParserTest, PhraseWithPrefixPart) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"alpha bet*\""));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  EXPECT_EQ(2, phrase.options().size());
}

TEST_F(LuceneParserTest, PhraseWithFuzzyPart) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"alpha beta~1\""));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  EXPECT_EQ(2, phrase.options().size());
}

namespace {

std::vector<std::string> SetTerms(
  const irs::ByPhraseOptions::PhrasePart& part) {
  std::vector<std::string> terms;
  absl::c_transform(
    std::get<irs::TermSetOptions>(part).terms, std::back_inserter(terms),
    [](const irs::bstring& term) {
      return std::string{irs::ViewCast<char>(irs::bytes_view{term})};
    });
  return terms;
}

}  // namespace

TEST_F(LuceneParserTest, PhraseStacksSynonymsAtOnePosition) {
  const auto synonyms = irs::analysis::SolrSynonymsTokenizer::Make(
    {.synonyms_text = "car, automobile, auto"}, tests::MakeCtx());
  ctx.tokenizer = synonyms.get();
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"red car\""));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(2, phrase.options().size());
  const auto& red = *phrase.options().begin();
  EXPECT_EQ("red", irs::ViewCast<char>(irs::bytes_view{
                     std::get<irs::ByTermOptions>(red.part).term}));
  const auto& car = *std::next(phrase.options().begin());
  EXPECT_EQ(1, car.offs_min);
  EXPECT_EQ(1, car.offs_max);
  EXPECT_EQ((std::vector<std::string>{"auto", "automobile", "car"}),
            SetTerms(car.part));
}

TEST_F(LuceneParserTest, FnOrderedStacksSynonymsAtOnePosition) {
  const auto synonyms = irs::analysis::SolrSynonymsTokenizer::Make(
    {.synonyms_text = "car, automobile, auto"}, tests::MakeCtx());
  ctx.tokenizer = synonyms.get();
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:ordered(red car)"));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(2, phrase.options().size());
  const auto& car = *std::next(phrase.options().begin());
  EXPECT_EQ(1, car.offs_min);
  EXPECT_EQ(irs::pos_limits::kOpenGap, car.offs_max);
  EXPECT_EQ((std::vector<std::string>{"auto", "automobile", "car"}),
            SetTerms(car.part));
}

// What the flexible parser adds: a minimum match, comparison bounds, and the
// `fn:` family.

TEST_F(LuceneParserTest, GroupMinMatch) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "(alpha beta gamma)@2"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& group = AsBoolean(*Optional().filters[0]);
  EXPECT_EQ(3, group.Size(irs::Occur::Should));
  EXPECT_EQ(2, group.MinShouldMatch());
}

TEST_F(LuceneParserTest, GroupMinMatchBesideRequired) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "(+alpha beta gamma)@2"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& group = AsBoolean(*Optional().filters[0]);
  EXPECT_EQ(0, group.Size(irs::Occur::Should));
  ASSERT_EQ(2, group.Size(irs::Occur::Must));
  const auto& required = group.Bucket(irs::Occur::Must);
  ASSERT_EQ(1, required.terms.size());
  AssertTerm(required.terms[0], kFieldId, "alpha");
  ASSERT_EQ(1, required.filters.size());
  const auto& threshold = AsBoolean(*required.filters[0]);
  EXPECT_EQ(2, threshold.Size(irs::Occur::Should));
  EXPECT_EQ(2, threshold.MinShouldMatch());
}

TEST_F(LuceneParserTest, GroupMinMatchZeroWithExclusion) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "(alpha -beta)@0"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& group = AsBoolean(*Optional().filters[0]);
  EXPECT_EQ(0, group.Size(irs::Occur::Should));
  ASSERT_EQ(1, group.Size(irs::Occur::Must));
  EXPECT_EQ(irs::Type<irs::All>::id(),
            group.Bucket(irs::Occur::Must).filters[0]->type());
  ASSERT_EQ(1, group.Size(irs::Occur::MustNot));
  AssertTerm(group.Bucket(irs::Occur::MustNot).terms[0], kFieldId, "beta");
}

TEST_F(LuceneParserTest, ComparisonLess) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "title<beta"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "", irs::BoundType::Unbounded,
              "beta", irs::BoundType::Exclusive);
}

TEST_F(LuceneParserTest, ComparisonGreaterOrEqual) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "title>=alpha"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "alpha",
              irs::BoundType::Inclusive, "", irs::BoundType::Unbounded);
}

TEST_F(LuceneParserTest, ComparisonWithAStarIsUnbounded) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "title<*"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "", irs::BoundType::Unbounded,
              "", irs::BoundType::Unbounded);
}

TEST_F(LuceneParserTest, FnOrIsADisjunction) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:or(Alpha beta)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& any = SubOptional(*Optional().filters[0]);
  ASSERT_EQ(2, any.size());
  ASSERT_EQ(2, any.terms.size());
  // the terms of a function are terms of the index, like every other term
  AssertTerm(any.terms[0], kFieldId, "alpha");
  AssertTerm(any.terms[1], kFieldId, "beta");
}

TEST_F(LuceneParserTest, FnUnorderedIsAConjunction) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:unordered(alpha beta)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  EXPECT_EQ(2, SubRequired(*Optional().filters[0]).size());
}

TEST_F(LuceneParserTest, FnOrderedIsAPhrase) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:ordered(alpha beta)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  EXPECT_EQ(2, phrase.options().size());
}

TEST_F(LuceneParserTest, FnAtLeast) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:atLeast(2 alpha beta gamma)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& any = AsBoolean(*Optional().filters[0]);
  EXPECT_EQ(3, any.Size(irs::Occur::Should));
  EXPECT_EQ(2, any.MinShouldMatch());
}

TEST_F(LuceneParserTest, NGram) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:ngram(0.6 alpha beta gamma)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& ngram =
    irs::utils::downCast<irs::ByNGramSimilarity>(*Optional().filters[0]);
  EXPECT_EQ(kFieldId, ngram.field_id());
  EXPECT_FLOAT_EQ(0.6f, ngram.options().threshold);
  EXPECT_EQ(3, ngram.options().ngrams.size());
}

// What is read and refused, so that the message names what was asked for.

TEST_F(LuceneParserTest, FnWithoutAnAlgebraIsRefused) {
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "fn:before(alpha beta)"));
}

TEST_F(LuceneParserTest, FnOverANonTermIsRefused) {
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "fn:ordered(alpha \"beta gamma\")"));
}

TEST_F(LuceneParserTest, FnRefusalNamesTheSource) {
  const auto refusal = [&](std::string_view query) -> std::string {
    try {
      irs::ParseQuery(ctx, query);
    } catch (const irs::SqlException& e) {
      return e.Message();
    }
    return {};
  };
  constexpr std::string_view kWhy =
    " is not supported: it would ask where the matches lie, and only terms "
    "can be answered for here";
  EXPECT_EQ(absl::StrCat("`fn:or` over a prefix", kWhy),
            refusal("fn:or(alp* beta)"));
  EXPECT_EQ(absl::StrCat("`fn:or` over a wildcard", kWhy),
            refusal("fn:or(al?ha beta)"));
  EXPECT_EQ(absl::StrCat("`fn:or` over a regular expression", kWhy),
            refusal("fn:or(/al.ha/ beta)"));
  EXPECT_EQ(absl::StrCat("`fn:or` over a function", kWhy),
            refusal("fn:or(fn:fuzzyTerm(alpha) beta)"));
}

TEST_F(LuceneParserTest, MaxGapsOverMoreThanAPairIsRefused) {
  // over one pair a gap bound is a distance; over more it bounds a total,
  // which a phrase cannot say
  EXPECT_ANY_THROW(
    irs::ParseQuery(ctx, "fn:maxgaps(2 fn:ordered(alpha beta gamma))"));
}

TEST_F(LuceneParserTest, SlopOverAnIntervalGapIsRefused) {
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "\"alpha 1-3 beta\"~2"));
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "\"alpha 1-3 beta\"^2~2"));
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "\"a 1-* b\"~2"));
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "fn:ordered(alpha beta)^2~2"));
}

TEST_F(LuceneParserTest, SlopOverAnExactGapIsAPhrase) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\"alpha 2-2 beta\"~1"));
  ASSERT_EQ(1, Optional().filters.size());
  AssertPhrase(*Optional().filters[0], kFieldId, 0.0f, 1);
}

TEST_F(LuceneParserTest, FieldExistenceIsRefused) {
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "title:*"));
}

// Rules the grammar has that nothing else here reaches.

TEST_F(LuceneParserTest, UnicodeEscape) {
  // `\uXXXX` is the character it names -- Lucene's `discardEscapeChar`
  ASSERT_TRUE(irs::ParseQuery(ctx, "caf\\u00e9"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "caf\xc3\xa9");
}

TEST_F(LuceneParserTest, UnicodeEscapesOfASurrogatePairAreOneCharacter) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "\\uD801\\uDC37 \\uD801x"));
  ASSERT_EQ(2, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "x");
  AssertTerm(Optional().terms[1], kFieldId, "\xf0\x90\x90\xb7");
}

TEST_F(LuceneParserTest, EscapeKeepsWhatItProtected) {
  // the `+` is part of the term rather than an operator, and the analyzer
  // makes two words of what it protected
  ASSERT_TRUE(irs::ParseQuery(ctx, "a\\+b"));
  ASSERT_TRUE(Required().empty());
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& parts = SubOptional(*Optional().filters[0]);
  ASSERT_EQ(2, parts.size());
  ASSERT_EQ(2, parts.terms.size());
  AssertTerm(parts.terms[0], kFieldId, "a");
  AssertTerm(parts.terms[1], kFieldId, "b");
}

TEST_F(LuceneParserTest, LoneOperatorIsAWordWithoutTokens) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "alpha + beta"));
  ASSERT_EQ(2, Optional().size());
  ASSERT_EQ(2, Optional().terms.size());
  AssertTerm(Optional().terms[0], kFieldId, "alpha");
  AssertTerm(Optional().terms[1], kFieldId, "beta");
}

TEST_F(LuceneParserTest, ClausesWithoutTokensAreLeftOut) {
  ASSERT_TRUE(
    irs::ParseQuery(ctx, "alpha AND - AND (\"-\" OR \"..\") AND beta"));
  ASSERT_TRUE(Optional().empty());
  ASSERT_EQ(2, Required().terms.size());
  AssertTerm(Required().terms[0], kFieldId, "alpha");
  AssertTerm(Required().terms[1], kFieldId, "beta");
}

TEST_F(LuceneParserTest, MatchAll) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "*:*"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  EXPECT_EQ(irs::Type<irs::All>::id(), Optional().filters[0]->type());
}

TEST_F(LuceneParserTest, RangeWithQuotedBound) {
  // a quoted bound holds what a bare one cannot: spaces, and the word TO
  ASSERT_TRUE(irs::ParseQuery(ctx, "[\"alpha beta\" TO gamma]"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertRange(*Optional().filters[0], kFieldId, "alpha beta",
              irs::BoundType::Inclusive, "gamma", irs::BoundType::Inclusive);
}

TEST_F(LuceneParserTest, FnPhrase) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:phrase(alpha beta)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  EXPECT_EQ(2, phrase.options().size());
}

TEST_F(LuceneParserTest, FnWildcard) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:wildcard(al*ha)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertWildcard(*Optional().filters[0], kFieldId, "al%ha");
}

TEST_F(LuceneParserTest, FnFuzzyTerm) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:fuzzyTerm(alpha)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "alpha", 2);
}

TEST_F(LuceneParserTest, FnFuzzyTermWithDistance) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:fuzzyTerm(alpha 1)"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "alpha", 1);
}

TEST_F(LuceneParserTest, FnFuzzyTermAtMostThreeEdits) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:fuzzyTerm(alpha 3)"));
  ASSERT_EQ(1, Optional().filters.size());
  AssertFuzzy(*Optional().filters[0], kFieldId, "alpha", 3);
  for (const auto query :
       {"fn:fuzzyTerm(alpha 4)", "fn:fuzzyTerm(alpha 256)"}) {
    SCOPED_TRACE(query);
    try {
      irs::ParseQuery(ctx, query);
      ADD_FAILURE() << "parsed";
    } catch (const irs::SqlException& e) {
      EXPECT_TRUE(
        e.Message().starts_with("`fn:fuzzyTerm` allows at most 3 "
                                "edits, got "));
    }
  }
}

TEST_F(LuceneParserTest, FnMaxGapsOverAPair) {
  // over one pair a gap bound is a distance, which a phrase can say
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:maxgaps(2 fn:ordered(alpha beta))"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  EXPECT_EQ(2, phrase.options().size());
}

TEST_F(LuceneParserTest, FnMaxWidthOverAPair) {
  ASSERT_TRUE(irs::ParseQuery(ctx, "fn:maxwidth(3 fn:ordered(alpha beta))"));
  ASSERT_EQ(1, Optional().size());
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  EXPECT_EQ(2, phrase.options().size());
  EXPECT_EQ(3U, phrase.options().max_width());
  const auto& beta = *std::next(phrase.options().begin());
  EXPECT_EQ(1U, beta.offs_min);
  EXPECT_EQ(2U, beta.offs_max);
}

TEST_F(LuceneParserTest, FnMaxWidthOverManyTerms) {
  ASSERT_TRUE(
    irs::ParseQuery(ctx, "fn:maxwidth(5 fn:ordered(alpha beta gamma))"));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(3, phrase.options().size());
  EXPECT_EQ(5U, phrase.options().max_width());
  for (const auto& info :
       std::span{phrase.options().begin() + 1, phrase.options().end()}) {
    EXPECT_EQ(1U, info.offs_min);
    EXPECT_EQ(3U, info.offs_max);
  }
}

TEST_F(LuceneParserTest, FnMaxWidthAsNarrowAsItsTermsIsAPhrase) {
  ASSERT_TRUE(
    irs::ParseQuery(ctx, "fn:maxwidth(3 fn:ordered(alpha beta gamma))"));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(3, phrase.options().size());
  EXPECT_EQ(0U, phrase.options().max_width());
  EXPECT_FALSE(phrase.options().HasIntervals());
}

TEST_F(LuceneParserTest, FnMaxWidthTooNarrowIsRefused) {
  EXPECT_ANY_THROW(irs::ParseQuery(ctx, "fn:maxwidth(1 fn:ordered(a b))"));
  try {
    irs::ParseQuery(ctx, "fn:maxwidth(2 fn:ordered(alpha beta gamma))");
    ADD_FAILURE() << "parsed";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.Message(),
              "maxwidth 2 is narrower than the phrase, which spans at least 3 "
              "positions");
  }
}

TEST_F(LuceneParserTest, FnMaxWidthWidestOverManyTerms) {
  ASSERT_TRUE(irs::ParseQuery(
    ctx, "fn:maxwidth(2147483647 fn:ordered(alpha beta gamma delta))"));
  ASSERT_EQ(1, Optional().filters.size());
  const auto& phrase =
    irs::utils::downCast<irs::ByPhrase>(*Optional().filters[0]);
  ASSERT_EQ(4, phrase.options().size());
  EXPECT_EQ(2147483647U, phrase.options().max_width());
  for (const auto& info :
       std::span{phrase.options().begin() + 1, phrase.options().end()}) {
    EXPECT_EQ(1U, info.offs_min);
    EXPECT_EQ(2147483644U, info.offs_max);
  }
  EXPECT_NO_THROW(phrase.options().CheckWidth());
}

#ifdef SDB_FAULT_INJECTION
TEST_F(LuceneParserTest, AFailedAllocationIsOutOfMemory) {
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  ASSERT_TRUE(duckdb::FaultPoints::Arm("unpooled_allocation_failure"));
  EXPECT_THROW(irs::ParseQuery(ctx, "hello"), irs::OutOfMemory);
}
#endif

namespace {

enum class ParseOutcome : uint8_t {
  Accepted,
  Rejected,
  Threw,
};

ParseOutcome ParseOnce(std::string_view query) {
  irs::BooleanFilter root;
  auto tokenizer = irs::analysis::TextTokenizer::Make(
    irs::analysis::TextTokenizer::Options{}, tests::MakeCtx());
  irs::ParserContext ctx{root, kFieldId, irs::StringLayout::kStrings,
                         *tokenizer};
  try {
    return irs::ParseQuery(ctx, query) ? ParseOutcome::Accepted
                                       : ParseOutcome::Rejected;
  } catch (...) {
    return ParseOutcome::Threw;
  }
}

constexpr std::string_view kConcurrentQueries[] = {
  "hello",          "quick AND brown",
  "+fox -red",      "\"hello world\"",
  "hel*",           "content:alpha OR beta",
  "[a TO z]",       "term~2",
  "alpha^2.5",      "fn:ordered(alpha beta)",
  "\"unterminated", "[unclosed",
  "((((",           "a AND",
};

}  // namespace

TEST(LuceneParserConcurrency, ParsesDoNotShareScannerState) {
  constexpr size_t kThreads = 16;
  constexpr size_t kRounds = 400;
  constexpr size_t kQueries = std::size(kConcurrentQueries);

  std::array<ParseOutcome, kQueries> expected{};
  for (size_t q = 0; q < kQueries; ++q) {
    expected[q] = ParseOnce(kConcurrentQueries[q]);
  }

  std::vector<std::vector<ParseOutcome>> seen(
    kThreads, std::vector<ParseOutcome>(kQueries, ParseOutcome::Accepted));
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (size_t t = 0; t < kThreads; ++t) {
    threads.emplace_back([t, &seen] {
      for (size_t round = 0; round < kRounds; ++round) {
        const size_t q = (round + t) % kQueries;
        seen[t][q] = ParseOnce(kConcurrentQueries[q]);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }

  for (size_t t = 0; t < kThreads; ++t) {
    for (size_t q = 0; q < kQueries; ++q) {
      EXPECT_EQ(expected[q], seen[t][q])
        << "thread " << t << " read `" << kConcurrentQueries[q]
        << "` differently than a parse on its own";
    }
  }
}
