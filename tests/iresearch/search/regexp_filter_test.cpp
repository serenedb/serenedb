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

#include <absl/strings/str_cat.h>

#include <chrono>
#include <iresearch/search/filters/all_filter.hpp>
#include <iresearch/search/filters/automaton_filter.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/filter_optimizer.hpp>
#include <iresearch/search/filters/prefix_filter.hpp>
#include <iresearch/search/filters/regexp_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/queries/multiterm_query.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <type_traits>

#include "filter_test_case_base.hpp"
#include "tests_shared.hpp"

namespace {

// Stable per-name field ids for the regexp tests. Values come from the
// canonical `tests::FieldIdFor` mapping so the shared factories and these
// tests agree on which id a name maps to.
[[maybe_unused]] inline constexpr irs::field_id kAltId =
  tests::FieldIdFor("alt");
[[maybe_unused]] inline constexpr irs::field_id kClassId =
  tests::FieldIdFor("class");
[[maybe_unused]] inline constexpr irs::field_id kDuplicatedId =
  tests::FieldIdFor("duplicated");
[[maybe_unused]] inline constexpr irs::field_id kFieldId =
  tests::FieldIdFor("field");
[[maybe_unused]] inline constexpr irs::field_id kField1Id =
  tests::FieldIdFor("field1");
[[maybe_unused]] inline constexpr irs::field_id kFooId =
  tests::FieldIdFor("foo");
[[maybe_unused]] inline constexpr irs::field_id kLongId =
  tests::FieldIdFor("long");
[[maybe_unused]] inline constexpr irs::field_id kMetaId =
  tests::FieldIdFor("meta");
[[maybe_unused]] inline constexpr irs::field_id kNameId =
  tests::FieldIdFor("name");
[[maybe_unused]] inline constexpr irs::field_id kNonexistentId =
  tests::FieldIdFor("nonexistent");
[[maybe_unused]] inline constexpr irs::field_id kOptId =
  tests::FieldIdFor("opt");
[[maybe_unused]] inline constexpr irs::field_id kPlusId =
  tests::FieldIdFor("plus");
[[maybe_unused]] inline constexpr irs::field_id kPrefixId =
  tests::FieldIdFor("prefix");
[[maybe_unused]] inline constexpr irs::field_id kRedosId =
  tests::FieldIdFor("redos");
[[maybe_unused]] inline constexpr irs::field_id kSameId =
  tests::FieldIdFor("same");
[[maybe_unused]] inline constexpr irs::field_id kSame1Id =
  tests::FieldIdFor("same1");
[[maybe_unused]] inline constexpr irs::field_id kTermId =
  tests::FieldIdFor("term");
[[maybe_unused]] inline constexpr irs::field_id kUtf8Id =
  tests::FieldIdFor("utf8");
[[maybe_unused]] inline constexpr irs::field_id kWsId = tests::FieldIdFor("ws");

template<typename Filter = irs::ByRegexp>
Filter MakeFilter(std::string_view field, std::string_view value,
                  irs::RegexpSyntax syntax = irs::RegexpSyntax::Perl) {
  Filter q;
  *q.mutable_field_id() = tests::FieldIdFor(field);
  if constexpr (std::is_same_v<Filter, irs::ByRegexp>) {
    *q.mutable_options() =
      irs::ByRegexpOptions{irs::ViewCast<irs::byte_type>(value), syntax};
  } else {
    q.mutable_options()->term = irs::ViewCast<irs::byte_type>(value);
  }
  return q;
}

irs::Filter::ptr MakeRegexp(std::string_view field, std::string_view value) {
  auto filter =
    irs::CreateByRegexp(tests::FieldIdFor(field), irs::StringLayout::kStrings,
                        irs::ViewCast<irs::byte_type>(value));
  irs::Optimize(filter);
  return filter;
}

irs::Filter::ptr MakeRegexp(std::string_view field, std::string_view value,
                            const irs::Scorer* scorer) {
  auto filter =
    irs::CreateByRegexp(tests::FieldIdFor(field), irs::StringLayout::kStrings,
                        irs::ViewCast<irs::byte_type>(value));
  filter->SetScorer(scorer);
  irs::Optimize(filter, {.scored = true});
  return filter;
}

std::unique_ptr<irs::ByRegexp> MakeRegexpPtr(irs::field_id field,
                                             std::string_view value) {
  auto q = std::make_unique<irs::ByRegexp>();
  *q->mutable_field_id() = field;
  *q->mutable_options() =
    irs::ByRegexpOptions{irs::ViewCast<irs::byte_type>(value)};
  return q;
}

irs::Filter::ptr Optimized(irs::Filter::ptr f) {
  irs::Optimize(f);
  return f;
}

template<typename F>
irs::Filter::ptr OptimizedMove(F&& filter) {
  return Optimized(std::make_unique<std::decay_t<F>>(std::move(filter)));
}

}  // namespace

// Unit tests (no index needed)

TEST(by_regexp_test, options) {
  irs::ByRegexpOptions opts;
  ASSERT_TRUE(opts.pattern.empty());
}

TEST(by_regexp_test, ctor) {
  irs::ByRegexp q;
  ASSERT_EQ(irs::Type<irs::ByRegexp>::id(), q.type());
  ASSERT_EQ(irs::ByRegexpOptions{}, q.options());
  ASSERT_FALSE(irs::field_limits::valid(q.field_id()));
  ASSERT_EQ(irs::kNoBoost, q.GetBoost());
}

TEST(by_regexp_test, equal) {
  const irs::ByRegexp q = MakeFilter("field", "bar.*");
  ASSERT_EQ(q, MakeFilter("field", "bar.*"));
  ASSERT_NE(q, MakeFilter("field1", "bar.*"));
  ASSERT_NE(q, MakeFilter("field", "bar"));
}

TEST(by_regexp_test, boost) {
  MaxMemoryCounter counter;
  {
    irs::ByRegexp q = MakeFilter("field", "bar.*");
    ASSERT_EQ(irs::kNoBoost, OptimizedMove(std::move(q))->GetBoost());
  }
  {
    irs::score_t boost = 1.5f;
    irs::ByRegexp q = MakeFilter("field", "bar.*");
    q.SetBoost(boost);
    auto lowered = OptimizedMove(std::move(q));
    ASSERT_EQ(boost, lowered->GetBoost());

    tests::PreparedFilter prepared{*lowered, irs::SegmentView::Empty(), nullptr,
                                   counter};
    ASSERT_TRUE(irs::QueryBuilder::IsEmpty(*prepared.Query(0)));
    ASSERT_EQ(irs::kNoBoost, prepared.Query(0)->Boost());
  }
  EXPECT_EQ(counter.current, 0);
  counter.Reset();
}

TEST(by_regexp_test, type_of_prepared_query) {
  MaxMemoryCounter counter;
  {
    tests::PreparedFilter lhs{MakeFilter<irs::ByTerm>("foo", "bar"),
                              irs::SegmentView::Empty(), nullptr, counter};
    tests::PreparedFilter rhs{*OptimizedMove(MakeFilter("foo", "bar")),
                              irs::SegmentView::Empty(), nullptr, counter};
    auto& lhs_ref = *lhs.Query(0);
    auto& rhs_ref = *rhs.Query(0);
    ASSERT_EQ(typeid(lhs_ref), typeid(rhs_ref));
  }
  counter.Reset();
  {
    tests::PreparedFilter lhs{MakeFilter<irs::ByPrefix>("foo", "bar"),
                              irs::SegmentView::Empty(), nullptr, counter};
    tests::PreparedFilter rhs{*OptimizedMove(MakeFilter("foo", "bar.*")),
                              irs::SegmentView::Empty(), nullptr, counter};
    auto& lhs_ref = *lhs.Query(0);
    auto& rhs_ref = *rhs.Query(0);
    ASSERT_EQ(typeid(lhs_ref), typeid(rhs_ref));
  }
  counter.Reset();
  {
    tests::PreparedFilter lhs{MakeFilter<irs::ByTerm>("foo", ""),
                              irs::SegmentView::Empty(), nullptr, counter};
    tests::PreparedFilter rhs{*OptimizedMove(MakeFilter("foo", "")),
                              irs::SegmentView::Empty(), nullptr, counter};
    auto& lhs_ref = *lhs.Query(0);
    auto& rhs_ref = *rhs.Query(0);
    ASSERT_EQ(typeid(lhs_ref), typeid(rhs_ref));
  }
  counter.Reset();
}

// Parametrized tests
namespace {

class TermsGenerator : public tests::DocGeneratorBase {
 public:
  explicit TermsGenerator(std::vector<std::string> terms)
    : _terms{std::move(terms)} {}

  const tests::Document* next() final {
    if (_pos == _terms.size()) {
      return nullptr;
    }
    _doc.clear();
    auto field = std::make_shared<tests::StringField>("name", _terms[_pos++]);
    field->id = kNameId;
    _doc.insert(field);
    return &_doc;
  }

  void reset() final { _pos = 0; }

 private:
  std::vector<std::string> _terms;
  size_t _pos{0};
  tests::Document _doc;
};

}  // namespace

class RegexpFilterTestCase : public tests::FilterTestCaseBase {};

// A term other terms extend is written inside the block it names, as the
// entry with an empty suffix. A pattern that ends where such a block begins
// has to descend into it, which needs an acceptor that can still read -- see
// `EmplaceSinkArcs`.
TEST_P(RegexpFilterTestCase, term_a_block_is_named_by) {
  constexpr size_t kTermsPerBlock = 32;  // over the dictionary's block minimum

  std::vector<std::string> terms{"hello"};
  for (size_t i = 0; i < kTermsPerBlock; ++i) {
    terms.push_back(absl::StrCat("hello", i));
  }
  terms.emplace_back("hellp");

  {
    TermsGenerator gen{terms};
    add_segment(gen);
  }

  auto rdr = open_reader();

  const Docs both{0, irs::doc_id_t(terms.size()) - 1};  // hello, hellp
  CheckQuery(*MakeRegexp("name", "hell."), both, Costs{both.size()}, rdr);
  CheckQuery(*MakeRegexp("name", "hel(l|p)o"), Docs{0}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("name", "(hello)"), Docs{0}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("name", "hel[l]o"), Docs{0}, Costs{1}, rdr);
}

// Basic patterns

TEST_P(RegexpFilterTestCase, by_regexp_foo_dot_star_bar) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "foo.*bar"),
             Docs{0, 1, 2, 3, 4, 5, 6, 7, 13, 15, 19}, Costs{11}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_foo_star_bar) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "foo*bar"), Docs{0, 14, 15}, Costs{3}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_suffix) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", ".*bar"),
             Docs{0, 1, 2, 3, 4, 5, 6, 7, 9, 11, 13, 14, 15, 16, 19}, Costs{15},
             rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_prefix) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "foo.*"),
             Docs{0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 13, 15, 17, 19}, Costs{15},
             rdr);
}

// Optional ?

TEST_P(RegexpFilterTestCase, by_regexp_optional_colou_r) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("opt", "colou?r"), Docs{0, 1}, Costs{2}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_optional_gra_y) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("opt", "gra?y"), Docs{7, 11}, Costs{2}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_optional_multiple) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("opt", "a?bb?"), Docs{17}, Costs{1}, rdr);
}

// Plus +

TEST_P(RegexpFilterTestCase, by_regexp_plus_fo_bar) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("plus", "fo+bar"), Docs{0, 1, 2, 7}, Costs{4}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_plus_f_bar) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("plus", "f+bar"), Docs{3, 10, 14}, Costs{3}, rdr);
}

// Alternation |

TEST_P(RegexpFilterTestCase, by_regexp_alternation_two) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("alt", "cat|dog"),
             Docs{0, 1, 3, 5, 7, 9, 10, 13, 14, 16, 17, 19}, Costs{12}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_alternation_three) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("alt", "cat|dog|bird"),
             Docs{0, 1, 2, 3, 5, 6, 7, 9, 10, 11, 13, 14, 15, 16, 17, 19},
             Costs{16}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_alternation_single) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("alt", "mouse"), Docs{8}, Costs{1}, rdr);
}

// Char classes [...]

TEST_P(RegexpFilterTestCase, by_regexp_char_class_lower_digits) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("class", "[a-z]+[0-9]+"),
             Docs{0, 1, 3, 7, 9, 11, 13, 15, 17, 19}, Costs{10}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_char_class_upper_digits) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("class", "[A-Z]+[0-9]+"),
             Docs{2, 6, 8, 10, 12, 14, 16, 18}, Costs{8}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_char_class_digits_letters) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("class", "[0-9]+[a-z]+"), Docs{4, 5}, Costs{2}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_negation_char_class) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("class", "[^a-z]+[0-9]+"),
             Docs{2, 6, 8, 10, 12, 14, 16, 18}, Costs{8}, rdr);
}

// Dot

TEST_P(RegexpFilterTestCase, by_regexp_dot_single) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "foo.bar"), Docs{13, 19}, Costs{2}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_dot_multiple) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "foo...bar"), Docs{1, 2, 3, 5, 6}, Costs{5},
             rdr);
}

// Combined

TEST_P(RegexpFilterTestCase, by_regexp_combined_group_quantifier) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "(foo|fo).*bar"),
             Docs{0, 1, 2, 3, 4, 5, 6, 7, 13, 14, 15, 19}, Costs{12}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_combined_optional_star) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "foo?.*bar"),
             Docs{0, 1, 2, 3, 4, 5, 6, 7, 13, 14, 15, 19}, Costs{12}, rdr);
}

// Edge cases

TEST_P(RegexpFilterTestCase, by_regexp_empty_filter) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", ""), Docs{}, Costs{0}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_no_match) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "nomatch.*"), Docs{}, Costs{0}, rdr);
  CheckQuery(*MakeRegexp("term", "zzz"), Docs{}, Costs{0}, rdr);
  CheckQuery(*MakeRegexp("nonexistent", ".*"), Docs{}, Costs{0}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_exact_match) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "foobar"), Docs{0}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("term", "foo"), Docs{8}, Costs{1}, rdr);
}

// Scoring

TEST_P(RegexpFilterTestCase, by_regexp_scoring_custom_sort) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    Docs docs{0, 3, 8, 15, 20, 23, 25, 28, 30, 31};
    size_t finish_count = 0;
    uint64_t finish_docs_with_field = 0;
    uint64_t finish_docs_with_term = 0;
    std::array<irs::Scorer::ptr, 1> order{
      std::make_unique<tests::sort::CustomSort>()};
    auto& scorer = static_cast<tests::sort::CustomSort&>(*order.front());
    scorer.collectors_collect = [&](irs::byte_type*,
                                    const irs::FieldCollector* field,
                                    const irs::TermCollector* term) {
      ++finish_count;
      ASSERT_NE(nullptr, field);
      ASSERT_NE(nullptr, term);
      finish_docs_with_field += field->docs_with_field;
      finish_docs_with_term += term->docs_with_term;
    };
    CheckQuery(*MakeRegexp("prefix", ".*", order.front().get()), order, docs,
               rdr);
    ASSERT_EQ(9, finish_count);
    ASSERT_GT(finish_docs_with_field, 0u);  // scorer collected field stats
    ASSERT_GT(finish_docs_with_term, 0u);   // scorer collected term stats
  }
}

TEST_P(RegexpFilterTestCase, by_regexp_scoring_frequency_sort) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    std::array<irs::Scorer::ptr, 1> order{
      std::make_unique<tests::sort::FrequencySort>()};
    CheckQuery(*MakeRegexp("prefix", ".*", order.front().get()), order,
               Docs{30, 31, 0, 3, 8, 15, 20, 23, 25, 28}, rdr);
  }
  {
    std::array<irs::Scorer::ptr, 1> order{
      std::make_unique<tests::sort::FrequencySort>()};
    CheckQuery(*MakeRegexp("prefix", "a.*", order.front().get()), order,
               Docs{30, 31, 0, 3, 15, 20, 25, 28}, rdr);
  }
}

TEST_P(RegexpFilterTestCase, by_regexp_scoring_complex_custom_sort) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    Docs docs{0, 3, 8, 20, 25, 30, 31};
    size_t finish_count = 0, field_docs = 0;
    std::array<irs::Scorer::ptr, 1> order{
      std::make_unique<tests::sort::CustomSort>()};
    auto& scorer = static_cast<tests::sort::CustomSort&>(*order.front());
    scorer.collectors_collect = [&](irs::byte_type*,
                                    const irs::FieldCollector* field,
                                    const irs::TermCollector*) {
      ++finish_count;
      if (field) {
        field_docs += field->docs_with_field;
      }
    };
    CheckQuery(*MakeRegexp("prefix", ".*c.*", order.front().get()), order, docs,
               rdr);
    ASSERT_GT(field_docs, 0);
    ASSERT_GT(finish_count, 0);
  }
}

TEST_P(RegexpFilterTestCase, by_regexp_scoring_complex_frequency_sort) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  // ".*c.*" is Complex -> exercises the full parser + scoring pipeline
  {
    Docs docs{30, 31, 0, 3, 8, 20, 25};
    Costs costs{docs.size()};
    std::array<irs::Scorer::ptr, 1> order{
      std::make_unique<tests::sort::FrequencySort>()};
    CheckQuery(*MakeRegexp("prefix", ".*c.*", order.front().get()), order, docs,
               rdr);
  }
}

TEST_P(RegexpFilterTestCase, by_regexp_scoring_complex_with_boost) {
  MaxMemoryCounter counter;
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  // Complex pattern + boost
  {
    irs::score_t boost = 2.5f;
    auto q = MakeFilter("prefix", ".*c.*");
    q.SetBoost(boost);
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr, nullptr,
                                   counter};
    ASSERT_NE(nullptr, prepared.Query(0));
    ASSERT_EQ(boost, prepared.Query(0)->Boost());
  }
  counter.Reset();
}

// Match all / match nothing

TEST_P(RegexpFilterTestCase, by_regexp_match_all) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential_utf8.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  Docs all;
  for (size_t i = 0; i < 32; ++i) {
    all.push_back(irs::doc_id_t(i));
  }
  Costs all_costs{all.size()};
  CheckQuery(*MakeRegexp("same", ".*"), all, all_costs, rdr);
  CheckQuery(*MakeRegexp("same", "..."), all, all_costs, rdr);
  CheckQuery(*MakeRegexp("same", ".+"), all, all_costs, rdr);
  CheckQuery(*MakeRegexp("same", "x.z"), all, all_costs, rdr);
  CheckQuery(*MakeRegexp("same", "x.*z"), all, all_costs, rdr);
  CheckQuery(*MakeRegexp("same", "."), Docs{}, Costs{0}, rdr);
  CheckQuery(*MakeRegexp("same", ".."), Docs{}, Costs{0}, rdr);
  CheckQuery(*Optimized(std::make_unique<irs::ByRegexp>()), Docs{}, Costs{0},
             rdr);
  CheckQuery(*MakeRegexp("", "xyz.*"), Docs{}, Costs{0}, rdr);
  CheckQuery(*MakeRegexp("same1", "xyz.*"), Docs{}, Costs{0}, rdr);
  CheckQuery(*MakeRegexp("same", "xyz_invalid.*"), Docs{}, Costs{0}, rdr);
  CheckQuery(*MakeRegexp("duplicated", ""), Docs{}, Costs{0}, rdr);
}

// Wildcard-equivalent

TEST_P(RegexpFilterTestCase, by_regexp_wildcard_equivalent_patterns) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential_utf8.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("duplicated", "v.z.*"), Docs{1, 2, 7, 13, 16, 18, 23},
             Costs{7}, rdr);
  CheckQuery(*MakeRegexp("duplicated", "v.*c"), Docs{1, 2, 7, 13, 16, 18, 23},
             Costs{7}, rdr);
  CheckQuery(*MakeRegexp("duplicated", ".*c"), Docs{1, 2, 7, 13, 16, 18, 23},
             Costs{7}, rdr);
  CheckQuery(*MakeRegexp("duplicated", ".*.c"), Docs{1, 2, 7, 13, 16, 18, 23},
             Costs{7}, rdr);
  CheckQuery(*MakeRegexp("duplicated", "a.*"), Docs{0, 4, 10, 20, 26, 30},
             Costs{6}, rdr);
  CheckQuery(*MakeRegexp("duplicated", "vcz.*"), Docs{1, 2, 7, 13, 16, 18, 23},
             Costs{7}, rdr);
  CheckQuery(*MakeRegexp("prefix", ".*c.*"), Docs{0, 3, 8, 20, 25, 30, 31},
             Costs{7}, rdr);
  CheckQuery(*MakeRegexp("prefix", "abc.*"), Docs{0, 3, 20, 25, 30, 31},
             Costs{6}, rdr);
  CheckQuery(*MakeRegexp("prefix", "a.*d.*"), Docs{0, 3, 15, 25}, Costs{4},
             rdr);
  CheckQuery(*MakeRegexp("prefix", "b.*"), Docs{8, 23}, Costs{2}, rdr);
  CheckQuery(*MakeRegexp("prefix", "bateradsfsfasdf"), Docs{23}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("name", "!.*"), Docs{27}, Costs{1}, rdr);
}

// UTF-8

TEST_P(RegexpFilterTestCase, by_regexp_utf8_execution) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential_utf8.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("utf8", "\xD0\xBF.*"), Docs{0, 2}, Costs{2}, rdr);
  CheckQuery(*MakeRegexp("utf8", ".*\xD0\xB9"), Docs{0, 25}, Costs{2}, rdr);
  CheckQuery(*MakeRegexp("utf8", "\xD0\xB2.*\xD0\xB9"), Docs{25}, Costs{1},
             rdr);
  CheckQuery(*MakeRegexp("utf8", ".*\xD0\xBB\xD0\xBE\xD1\x82"), Docs{1, 2},
             Costs{2}, rdr);
  CheckQuery(*MakeRegexp("utf8", "\xD0\xBF.."), Docs{0}, Costs{1}, rdr);
  CheckQuery(
    *MakeRegexp("utf8", "\xD0\xBF\xD1\x83\xD0\xB9|\xD0\xB2\xD0\xB8\xD0\xB9"),
    Docs{0, 25}, Costs{2}, rdr);
  CheckQuery(*MakeRegexp("utf8", ".*"), Docs{0, 1, 2, 13, 16, 23, 25}, Costs{7},
             rdr);
  CheckQuery(*MakeRegexp("utf8", "\xD1\x8F.*"), Docs{}, Costs{0}, rdr);
}

// Cross-validation vs ByTerm/ByPrefix

TEST_P(RegexpFilterTestCase, by_regexp_cross_validation) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "foobar"), Docs{0}, Costs{1}, rdr);
  CheckQuery(MakeFilter<irs::ByTerm>("term", "foobar"), Docs{0}, Costs{1}, rdr);
  Docs prefix_expected{0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 13, 15, 17, 19};
  CheckQuery(*MakeRegexp("term", "foo.*"), prefix_expected, Costs{15}, rdr);
  CheckQuery(MakeFilter<irs::ByPrefix>("term", "foo"), prefix_expected,
             Costs{15}, rdr);
  Docs all_expected;
  for (irs::doc_id_t i = 0; i < 20; ++i) {
    all_expected.push_back(i);
  }
  CheckQuery(*MakeRegexp("term", ".*"), all_expected, Costs{20}, rdr);
  CheckQuery(MakeFilter<irs::ByPrefix>("term", ""), all_expected, Costs{20},
             rdr);
}

// Invalid patterns

TEST_P(RegexpFilterTestCase, by_regexp_invalid_pattern_execution) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  ASSERT_THROW(CheckQuery(*MakeRegexp("term", "(abc"), Docs{}, Costs{0}, rdr),
               irs::SqlException);
  ASSERT_THROW(CheckQuery(*MakeRegexp("term", "[abc"), Docs{}, Costs{0}, rdr),
               irs::SqlException);
}

// Filter reuse

TEST_P(RegexpFilterTestCase, by_regexp_filter_reuse) {
  MaxMemoryCounter counter;
  auto q = OptimizedMove(MakeFilter("same", ".*"));
  {
    tests::PreparedFilter prepared{*q, irs::SegmentView::Empty(), nullptr,
                                   counter};
    ASSERT_NE(nullptr, prepared.Query(0));
    ASSERT_EQ(irs::kNoBoost, prepared.Query(0)->Boost());
  }
  counter.Reset();
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    Docs all;
    for (size_t i = 0; i < 32; ++i) {
      all.push_back(irs::doc_id_t(i));
    }
    CheckQuery(*q, all, Costs{32}, rdr);
  }
}

// Anchoring

TEST_P(RegexpFilterTestCase, by_regexp_anchoring) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "^foobar$"), Docs{0}, Costs{1}, rdr);
  {
    auto q = MakeFilter("term", "^foo");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("term", "foo$");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("term", "^$");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// Case sensitivity

TEST_P(RegexpFilterTestCase, by_regexp_case_sensitivity) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("class", "[a-z]+"), Docs{}, Costs{0}, rdr);
  CheckQuery(*MakeRegexp("class", "[A-Z]+"), Docs{}, Costs{0}, rdr);
  CheckQuery(*MakeRegexp("class", "abc123"), Docs{0}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("class", "ABC123"), Docs{2}, Costs{1}, rdr);
}

// Greedy quantifiers

TEST_P(RegexpFilterTestCase, by_regexp_greedy_quantifiers) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", ".*bar.*bar.*"), Docs{3, 4}, Costs{2}, rdr);
  CheckQuery(
    *MakeRegexp("term", ".*oo.*"),
    Docs{0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13, 15, 16, 17, 18, 19},
    Costs{18}, rdr);
}

// ReDoS resistance

TEST_P(RegexpFilterTestCase, by_regexp_redos_resistance) {
  {
    tests::JsonDocGenerator gen(resource("regexp_stress_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    auto start = std::chrono::steady_clock::now();
    tests::PreparedFilter prepared{
      *OptimizedMove(MakeFilter("redos", "(a+)+b")), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
    ASSERT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::seconds(5));
  }
  {
    auto start = std::chrono::steady_clock::now();
    tests::PreparedFilter prepared{
      *OptimizedMove(MakeFilter("redos", "(a|a)*b")), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
    ASSERT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::seconds(5));
  }
  {
    auto start = std::chrono::steady_clock::now();
    tests::PreparedFilter prepared{
      *OptimizedMove(MakeFilter("redos", "(.*){10}")), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
    ASSERT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::seconds(5));
  }
}

// Metacharacters in data

TEST_P(RegexpFilterTestCase, by_regexp_metacharacters_in_data) {
  {
    tests::JsonDocGenerator gen(resource("regexp_stress_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("meta", "a\\.b"), Docs{0}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("meta", "a.b"), Docs{0, 1, 3, 4, 6, 7, 9, 10},
             Costs{8}, rdr);
  CheckQuery(*MakeRegexp("meta", "a\\*b"), Docs{1}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("meta", "\\(foo\\)"), Docs{2}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("meta", "a\\+b"), Docs{3}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("meta", "a\\?b"), Docs{4}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("meta", "\\[x\\]"), Docs{5}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("meta", "a\\|b"), Docs{6}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("meta", "a\\\\b"), Docs{7}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("meta", "a..b"), Docs{11}, Costs{1}, rdr);
}

// Whitespace

TEST_P(RegexpFilterTestCase, by_regexp_whitespace_in_terms) {
  {
    tests::JsonDocGenerator gen(resource("regexp_stress_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    auto q = MakeFilter("ws", "a.b");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  CheckQuery(*MakeRegexp("ws", "a b"), Docs{2}, Costs{1}, rdr);
}

// Long terms

TEST_P(RegexpFilterTestCase, by_regexp_long_terms) {
  {
    tests::JsonDocGenerator gen(resource("regexp_stress_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("long", ".*"), Docs{0, 1, 2, 3, 4, 5, 6, 7, 8, 9},
             Costs{10}, rdr);
  {
    std::string p(1000, 'a');
    CheckQuery(*MakeRegexp("long", p), Docs{0}, Costs{1}, rdr);
  }
  CheckQuery(*MakeRegexp("long", "a.*"), Docs{0, 6, 9}, Costs{3}, rdr);
}

// Boolean queries

TEST_P(RegexpFilterTestCase, by_regexp_boolean_queries) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    irs::BooleanFilter d;
    d.Add(MakeRegexpPtr(kAltId, "cat"), irs::Occur::Should);
    d.Add(MakeRegexpPtr(kAltId, "dog"), irs::Occur::Should);
    d.SetMinShouldMatch(1);
    CheckQuery(*OptimizedMove(std::move(d)),
               Docs{0, 1, 3, 5, 7, 9, 10, 13, 14, 16, 17, 19}, rdr);
  }
  {
    irs::BooleanFilter c;
    c.Add(MakeRegexpPtr(kTermId, "foo.*"), irs::Occur::Must);
    c.Add(MakeRegexpPtr(kAltId, "cat"), irs::Occur::Must);
    CheckQuery(*OptimizedMove(std::move(c)), Docs{0, 3, 7, 13, 19}, rdr);
  }
  {
    irs::BooleanFilter d;
    d.Add(MakeRegexpPtr(kTermId, "foobar"), irs::Occur::Should);
    d.Add(irs::TermClause{.field = kTermId,
                          .term = irs::bstring{irs::ViewCast<irs::byte_type>(
                            std::string_view("bar"))}},
          irs::Occur::Should);
    d.SetMinShouldMatch(1);
    CheckQuery(*OptimizedMove(std::move(d)), Docs{0, 9}, rdr);
  }
}

// Determinism

TEST_P(RegexpFilterTestCase, by_regexp_determinism) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  auto q = OptimizedMove(MakeFilter("term", "foo.*bar"));
  Docs run1, run2;
  {
    tests::PreparedFilter p{*q, rdr, nullptr, irs::IResourceManager::gNoop};
    for (size_t i = 0; [[maybe_unused]] auto& s : rdr) {
      auto d = p.Execute(i);
      while (!irs::doc_limits::eof(d->Next())) {
        run1.push_back(d->Value());
      }
      ++i;
    }
  }
  {
    tests::PreparedFilter p{*q, rdr, nullptr, irs::IResourceManager::gNoop};
    for (size_t i = 0; [[maybe_unused]] auto& s : rdr) {
      auto d = p.Execute(i);
      while (!irs::doc_limits::eof(d->Next())) {
        run2.push_back(d->Value());
      }
      ++i;
    }
  }
  ASSERT_EQ(run1, run2);
  ASSERT_FALSE(run1.empty());
}

// Two segments

TEST_P(RegexpFilterTestCase, by_regexp_two_segments) {
  auto writer = open_writer();
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(writer, gen);
  }
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(writer, gen);
  }
  auto rdr = open_reader();
  ASSERT_EQ(2, rdr.size());
  {
    Docs all;
    for (size_t i = 0; i < 32; ++i) {
      all.push_back(irs::doc_id_t(i));
    }
    CheckQuery(*MakeRegexp("same", ".*"), all, rdr);
  }
  CheckQuery(*MakeRegexp("nonexistent", ".*"), Docs{}, rdr);
}

// Compaction

TEST_P(RegexpFilterTestCase, by_regexp_compaction) {
  auto writer = open_writer();
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(writer, gen);
  }
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(writer, gen);
  }
  {
    auto rdr = open_reader();
    ASSERT_EQ(2, rdr.size());
    Docs all;
    for (size_t i = 0; i < 32; ++i) {
      all.push_back(irs::doc_id_t(i));
    }
    CheckQuery(*MakeRegexp("same", ".*"), all, rdr);
  }
  dir().Merge(
    irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()));
  dir().Commit(writer);
  {
    auto rdr = open_reader();
    ASSERT_EQ(1, rdr.size());
    Docs result;
    auto q = OptimizedMove(MakeFilter("same", ".*"));
    tests::PreparedFilter p{*q, rdr, nullptr, irs::IResourceManager::gNoop};
    for (size_t i = 0; [[maybe_unused]] auto& s : rdr) {
      auto d = p.Execute(i);
      while (!irs::doc_limits::eof(d->Next())) {
        result.push_back(d->Value());
      }
      ++i;
    }
    ASSERT_EQ(32, result.size());
  }
}

// Concurrent readers

TEST_P(RegexpFilterTestCase, by_regexp_concurrent_readers) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr1 = open_reader();
  auto rdr2 = open_reader();
  Docs expected{0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 13, 15, 17, 19};
  CheckQuery(*MakeRegexp("term", "foo.*"), expected, Costs{15}, rdr1);
  CheckQuery(*MakeRegexp("term", "foo.*"), expected, Costs{15}, rdr2);
}

// Visitor API

TEST_P(RegexpFilterTestCase, by_regexp_visit_literal) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto index = open_reader();
  auto& segment = index[0];
  const auto* reader = segment.Field(kPrefixId);
  ASSERT_NE(nullptr, reader);
  {
    auto term = irs::ViewCast<irs::byte_type>(std::string_view("abc"));
    tests::EmptyFilterVisitor v;
    auto fv = irs::AutomatonFilter::visitor(
      irs::MakePatternSource(term, irs::PatternKind::RegexpPerl));
    ASSERT_TRUE(fv);
    fv(segment, *reader, v);
    ASSERT_EQ(1, v.prepare_calls_counter());
    ASSERT_EQ(1, v.visit_calls_counter());
  }
}

TEST_P(RegexpFilterTestCase, by_regexp_visit_prefix) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto index = open_reader();
  auto& segment = index[0];
  const auto* reader = segment.Field(kPrefixId);
  {
    auto p = irs::ViewCast<irs::byte_type>(std::string_view("ab.*"));
    tests::EmptyFilterVisitor v;
    auto fv = irs::AutomatonFilter::visitor(
      irs::MakePatternSource(p, irs::PatternKind::RegexpPerl));
    fv(segment, *reader, v);
    ASSERT_EQ(1, v.prepare_calls_counter());
    ASSERT_EQ(6, v.visit_calls_counter());
  }
}

TEST_P(RegexpFilterTestCase, by_regexp_visit_wildcard_like) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto index = open_reader();
  auto& segment = index[0];
  const auto* reader = segment.Field(kPrefixId);
  {
    auto p = irs::ViewCast<irs::byte_type>(std::string_view("a.c.*"));
    tests::EmptyFilterVisitor v;
    auto fv = irs::AutomatonFilter::visitor(
      irs::MakePatternSource(p, irs::PatternKind::RegexpPerl));
    ASSERT_TRUE(fv);
    fv(segment, *reader, v);
    ASSERT_EQ(1, v.prepare_calls_counter());
    ASSERT_EQ(5, v.visit_calls_counter());
  }
}

TEST_P(RegexpFilterTestCase, by_regexp_visit_invalid_pattern) {
  for (const std::string_view pattern : {"(abc", "[abc"}) {
    ASSERT_THROW(irs::MakePatternSource(irs::ViewCast<irs::byte_type>(pattern),
                                        irs::PatternKind::RegexpPerl),
                 irs::SqlException);
  }
}

// Perl-extension: counted quantifiers {n}, {n,}, {n,m}

TEST_P(RegexpFilterTestCase, by_regexp_counted_quantifiers) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "fo{2}bar"), Docs{0}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("term", "fo{1,3}bar"), Docs{0, 14}, Costs{2}, rdr);
  CheckQuery(*MakeRegexp("term", "fo{2,}bar"), Docs{0, 15}, Costs{2}, rdr);
  {
    auto q = MakeFilter("term", ".{6}");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// Perl-extension: non-capturing groups (?:...)

TEST_P(RegexpFilterTestCase, by_regexp_non_capturing_group) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    auto q = MakeFilter("term", "(?:foo)+bar");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("term", "(?:fo|ba)+r");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// Perl-extension: Perl classes \d \w \s \D \W \S

TEST_P(RegexpFilterTestCase, by_regexp_perl_classes) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    auto q = MakeFilter("class", "\\d+");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    Docs docs;
    for (irs::doc_id_t i = 0; i < 20; ++i) {
      docs.push_back(i);
    }
    CheckQuery(*MakeRegexp("class", "\\w+"), docs, Costs{20}, rdr);
  }
  {
    auto q = MakeFilter("class", "\\D+");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("class", "\\W+");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("class", "\\s");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    Docs docs;
    for (irs::doc_id_t i = 0; i < 20; ++i) {
      docs.push_back(i);
    }
    CheckQuery(*MakeRegexp("class", "\\S+"), docs, Costs{20}, rdr);
  }
}

// Perl-extension: word boundary \b \B

TEST_P(RegexpFilterTestCase, by_regexp_word_boundary) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "\\bfoo\\b"), Docs{8}, Costs{1}, rdr);
  {
    auto q = MakeFilter("term", "\\Bfoo");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// Perl-extension: case-insensitive (?i:...)

TEST_P(RegexpFilterTestCase, by_regexp_case_insensitive_flag) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    auto q = MakeFilter("class", "(?i:abc)123");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("class", "(?i:abc).*");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// Perl-extension: Unicode property \p{...} \P{...}

TEST_P(RegexpFilterTestCase, by_regexp_unicode_property_classes) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential_utf8.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    auto q = MakeFilter("utf8", "\\p{Cyrillic}+");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("utf8", "\\P{Cyrillic}+");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// Perl-extension: literal quoting \Q...\E

TEST_P(RegexpFilterTestCase, by_regexp_literal_quoting) {
  {
    tests::JsonDocGenerator gen(resource("regexp_stress_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("meta", "\\Q(foo)\\E"), Docs{2}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("meta", "\\Qa.b\\E"), Docs{0}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("meta", "\\Qa*b\\E"), Docs{1}, Costs{1}, rdr);
}

// Perl-extension: named captures (?P<n>...)

TEST_P(RegexpFilterTestCase, by_regexp_named_captures) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "(?P<prefix>foo)bar"), Docs{0}, Costs{1}, rdr);
  CheckQuery(*MakeRegexp("term", "(?P<a>foo|fo).*bar"),
             Docs{0, 1, 2, 3, 4, 5, 6, 7, 13, 14, 15, 19}, Costs{12}, rdr);
}

// Perl-extension: empty alternation branch

TEST_P(RegexpFilterTestCase, by_regexp_empty_alternation_branch) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  CheckQuery(*MakeRegexp("term", "(|foo)bar"), Docs{0, 9}, Costs{2}, rdr);
  {
    auto q = MakeFilter("term", "a|");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// Walker Copy() - shared subtrees (DAG after Simplify)

TEST_P(RegexpFilterTestCase, by_regexp_shared_subtrees) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    auto q = MakeFilter("term", "(o{2,5}){1,2}");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("term", "(.{1,3}){1,3}");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// Large NFA stress

TEST_P(RegexpFilterTestCase, by_regexp_large_nfa) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    auto q = MakeFilter("term", ".{20}");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("term", "[a-z]{5,10}");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("term", "foo|bar|baz|qux|quux|corge|grault|garply");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// UTF-8 char classes (multi-byte ranges in BuildCharClass)

TEST_P(RegexpFilterTestCase, by_regexp_utf8_char_class) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential_utf8.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    auto q = MakeFilter("utf8", "[\xD0\xB0-\xD1\x8F]+");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("utf8",
                        "[\xD0\xB0-\xD1\x8F"
                        "a-z]+");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("utf8", "[^\xD0\xB0-\xD1\x8F]+");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// kRegexpAnyByte - \C

TEST_P(RegexpFilterTestCase, by_regexp_any_byte) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    auto q = MakeFilter("term", "\\C{6}");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    auto q = MakeFilter("term", "foo\\Cbar");
    tests::PreparedFilter prepared{*OptimizedMove(std::move(q)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// Very long pattern

TEST_P(RegexpFilterTestCase, by_regexp_very_long_pattern) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  {
    std::string p(2000, 'x');
    tests::PreparedFilter prepared{*OptimizedMove(MakeFilter("term", p)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  {
    std::string p;
    for (int i = 1; i <= 50; ++i) {
      if (i > 1) {
        p += '|';
      }
      p += std::string(i, 'x');
    }
    tests::PreparedFilter prepared{*OptimizedMove(MakeFilter("term", p)), rdr};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
}

// Syntax dialect - POSIX ERE vs Perl

TEST(by_regexp_test, options_syntax_default) {
  irs::ByRegexpOptions opts;
  ASSERT_EQ(irs::RegexpSyntax::Perl, opts.syntax);
}

TEST(by_regexp_test, equal_syntax_differs) {
  irs::ByRegexp q = MakeFilter("field", "bar.*");
  irs::ByRegexp q1 = MakeFilter("field", "bar.*");
  // Identical in every field except syntax -> must compare unequal.
  q1.mutable_options()->syntax = irs::RegexpSyntax::PosixEre;
  ASSERT_NE(q, q1);
  // Changing back restores equality.
  q1.mutable_options()->syntax = irs::RegexpSyntax::Perl;
  ASSERT_EQ(q, q1);
}

TEST_P(RegexpFilterTestCase,
       by_regexp_syntax_perl_accepts_perl_class_baseline) {
  // Baseline counterpart to by_regexp_syntax_posix_rejects_perl_class:
  // with the default Perl syntax \w+ matches every indexed term.  The
  // existing by_regexp_perl_classes already covers this, but keeping a
  // paired test next to the POSIX reject case makes the contrast
  // explicit for reviewers.
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  Docs expected;
  for (irs::doc_id_t i = 0; i < 20; ++i) {
    expected.push_back(i);
  }
  CheckQuery(*MakeRegexp("class", "\\w+"), expected, Costs{20}, rdr);
}

TEST_P(RegexpFilterTestCase, by_regexp_syntax_posix_rejects_perl_class) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  auto q = MakeFilter("class", "\\w+", irs::RegexpSyntax::PosixEre);
  ASSERT_THROW(CheckQuery(*OptimizedMove(std::move(q)), Docs{}, Costs{0}, rdr),
               irs::SqlException);
}

TEST_P(RegexpFilterTestCase, by_regexp_syntax_posix_accepts_posix_class) {
  // POSIX mode must handle the POSIX bracket class [[:alpha:]].  Two
  // cross-checks:
  //   (a) [[:alpha:]]+[[:digit:]]+ in POSIX matches the same set as its
  //       Perl-syntax equivalent [a-zA-Z]+[0-9]+ - proves POSIX accepts
  //       the POSIX class at all.
  //   (b) The same [[:alpha:]]+[[:digit:]]+ pattern in POSIX and in
  //       Perl matches the same set - guards against a future
  //       regression where POSIX parses but builds a different
  //       automaton than Perl for a pattern both accept.
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();

  auto collect = [&](const irs::Filter& q) {
    Docs out;
    tests::PreparedFilter prepared{q, rdr, nullptr,
                                   irs::IResourceManager::gNoop};
    for (size_t i = 0; [[maybe_unused]] auto& s : rdr) {
      auto d = prepared.Execute(i);
      while (!irs::doc_limits::eof(d->Next())) {
        out.push_back(d->Value());
      }
      ++i;
    }
    return out;
  };

  auto q_posix = OptimizedMove(MakeFilter("class", "[[:alpha:]]+[[:digit:]]+",
                                          irs::RegexpSyntax::PosixEre));
  auto q_perl_equiv = OptimizedMove(MakeFilter("class", "[a-zA-Z]+[0-9]+"));
  auto q_perl_same =
    OptimizedMove(MakeFilter("class", "[[:alpha:]]+[[:digit:]]+"));

  auto posix_docs = collect(*q_posix);
  auto perl_equiv_docs = collect(*q_perl_equiv);
  auto perl_same_docs = collect(*q_perl_same);
  ASSERT_EQ(perl_equiv_docs, posix_docs);  // (a)
  ASSERT_EQ(perl_same_docs, posix_docs);   // (b)
  ASSERT_FALSE(posix_docs.empty());
}

TEST_P(RegexpFilterTestCase, by_regexp_syntax_fast_paths_are_agnostic) {
  // A literal and a literal followed by .* mean the same in both dialects,
  // so the two modes must produce identical results for them.
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();

  auto run = [&](std::string_view field, std::string_view pattern,
                 irs::RegexpSyntax syntax) {
    auto q = OptimizedMove(MakeFilter(field, pattern, syntax));
    Docs out;
    tests::PreparedFilter prepared{*q, rdr, nullptr,
                                   irs::IResourceManager::gNoop};
    for (size_t i = 0; [[maybe_unused]] auto& s : rdr) {
      auto d = prepared.Execute(i);
      while (!irs::doc_limits::eof(d->Next())) {
        out.push_back(d->Value());
      }
      ++i;
    }
    return out;
  };

  // Literal pattern -> ByTerm fast path
  {
    auto perl = run("term", "foobar", irs::RegexpSyntax::Perl);
    auto posix = run("term", "foobar", irs::RegexpSyntax::PosixEre);
    ASSERT_EQ(perl, posix);
    ASSERT_FALSE(perl.empty());
  }
  {
    auto perl = run("term", "foo.*", irs::RegexpSyntax::Perl);
    auto posix = run("term", "foo.*", irs::RegexpSyntax::PosixEre);
    ASSERT_EQ(perl, posix);
    ASSERT_FALSE(perl.empty());
  }
}

TEST_P(RegexpFilterTestCase, by_regexp_prepare_with_syntax) {
  {
    tests::JsonDocGenerator gen(resource("regexp_test_data.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();
  // Perl: non-capturing group parses, prepared query is non-null.
  {
    auto lowered =
      OptimizedMove(MakeFilter("term", "(?:foo)bar", irs::RegexpSyntax::Perl));
    tests::PreparedFilter prepared{*lowered, rdr[0]};
    ASSERT_NE(nullptr, prepared.Query(0));
  }
  const auto prepare_posix = [&] {
    auto lowered = OptimizedMove(
      MakeFilter("term", "(?:foo)bar", irs::RegexpSyntax::PosixEre));
    tests::PreparedFilter prepared{*lowered, rdr[0]};
  };
  ASSERT_THROW(prepare_posix(), irs::SqlException);
}

TEST_P(RegexpFilterTestCase, by_regexp_visit_with_syntax) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto index = open_reader();
  auto& segment = index[0];
  const auto* reader = segment.Field(kPrefixId);
  ASSERT_NE(nullptr, reader);

  auto p = irs::ViewCast<irs::byte_type>(std::string_view("\\d+"));
  {
    auto fv = irs::AutomatonFilter::visitor(
      irs::MakePatternSource(p, irs::PatternKind::RegexpPerl));
    ASSERT_TRUE(fv);
    tests::EmptyFilterVisitor v;
    fv(segment, *reader, v);
  }
  ASSERT_THROW(irs::MakePatternSource(p, irs::PatternKind::RegexpPosixEre),
               irs::SqlException);
}

static constexpr auto kTestDirs = tests::kDirParams;

INSTANTIATE_TEST_SUITE_P(regexp_filter_test, RegexpFilterTestCase,
                         ::testing::Combine(::testing::ValuesIn(kTestDirs)),
                         RegexpFilterTestCase::to_string);
