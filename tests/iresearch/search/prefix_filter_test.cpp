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
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstdint>
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/norm.hpp>
#include <iresearch/search/detail/term_predicate.hpp>
#include <iresearch/search/filters/filter_visitor.hpp>
#include <iresearch/search/filters/prefix_filter.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <random>
#include <vector>

#include "filter_test_case_base.hpp"
#include "formats/column/test_cs_helpers.hpp"
#include "insert_field.hpp"
#include "tests_shared.hpp"

namespace {

// Stable field ids for the simple_sequential / AdventureWorks test data,
// sourced from `tests::FieldIdFor` so the shared JSON factories and these
// tests agree on the id-per-name.
[[maybe_unused]] inline constexpr irs::field_id kPrefixId =
  tests::FieldIdFor("prefix");
[[maybe_unused]] inline constexpr irs::field_id kSameId =
  tests::FieldIdFor("same");
[[maybe_unused]] inline constexpr irs::field_id kDuplicatedId =
  tests::FieldIdFor("duplicated");
[[maybe_unused]] inline constexpr irs::field_id kNameId =
  tests::FieldIdFor("name");
[[maybe_unused]] inline constexpr irs::field_id kNameSchemaId =
  tests::FieldIdFor("Name");
[[maybe_unused]] inline constexpr irs::field_id kInvalidId =
  tests::FieldIdFor("same1");
[[maybe_unused]] inline constexpr irs::field_id kEmptyFieldId =
  irs::field_limits::invalid();

irs::ByPrefix MakeFilter(irs::field_id field, const std::string_view term) {
  irs::ByPrefix q{TestAccount()};
  *q.mutable_field_id() = field;
  q.mutable_options()->term = irs::ViewCast<irs::byte_type>(term);
  return q;
}

irs::ByPrefix MakeFilter(irs::field_id field, const std::string_view term,
                         const irs::Scorer* scorer) {
  auto q = MakeFilter(field, term);
  q.SetScorer(scorer);
  return q;
}

irs::ByPrefixes MakePrefixesFilter(
  irs::field_id field, const std::vector<std::string_view>& prefixes) {
  irs::ByPrefixes q{TestAccount()};
  *q.mutable_field_id() = field;
  irs::containers::TrackedStrings terms{TestAccount()};
  for (const auto prefix : prefixes) {
    terms.push_back(prefix);
  }
  q.mutable_options()->SetPrefixes(std::move(terms));
  return q;
}

class PrefixFilterTestCase : public tests::FilterTestCaseBase {
 protected:
  void ByPrefixesSequential() {
    {
      tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                  &tests::GenericJsonFieldFactory);
      add_segment(gen);
    }
    auto rdr = open_reader();

    CheckQuery(irs::ByPrefixes{TestAccount()}, Docs{}, rdr);
    CheckQuery(MakePrefixesFilter(kDuplicatedId, {}), Docs{}, rdr);
    CheckQuery(MakePrefixesFilter(kInvalidId, {"a"}), Docs{}, rdr);
    CheckQuery(MakePrefixesFilter(kSameId, {"xyz_invalid"}), Docs{}, rdr);
    CheckQuery(MakePrefixesFilter(kDuplicatedId, {"a", "vcz"}),
               Docs{1, 2, 3, 5, 8, 11, 14, 17, 19, 21, 24, 27, 31}, rdr);
    CheckQuery(MakePrefixesFilter(kPrefixId, {"a", "abc"}),
               Docs{1, 4, 16, 21, 26, 29, 31, 32}, rdr);
    CheckQuery(MakePrefixesFilter(kPrefixId, {"0", "abc", "abz", "b", "zzz"}),
               Docs{1, 4, 9, 21, 24, 26, 31, 32}, rdr);
    CheckQuery(MakePrefixesFilter(kNameId, {"!"}), Docs{28}, rdr);
  }

  void ByPrefixOrder() {
    // add segment
    {
      tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                  &tests::GenericJsonFieldFactory);
      add_segment(gen);
    }

    auto rdr = open_reader();

    // empty query
    CheckQuery(irs::ByPrefix{TestAccount()}, Docs{}, Costs{0}, rdr);

    // empty prefix test collector call count for field/term/finish
    {
      Docs docs{1, 4, 9, 16, 21, 24, 26, 29, 31, 32};
      Costs costs{docs.size()};
      size_t finish_count = 0;
      uint64_t finish_docs_with_field = 0;
      uint64_t finish_docs_with_term = 0;

      std::array<irs::Scorer::ptr, 1> order{
        irs::MakeTrackedUnique<tests::sort::CustomSort>(TestAccount())};

      auto& scorer = static_cast<tests::sort::CustomSort&>(*order.front());

      scorer.collectors_collect = [&](irs::byte_type*,
                                      const irs::FieldCollector* field,
                                      const irs::TermCollector* term) -> void {
        ++finish_count;
        ASSERT_NE(nullptr, field);
        ASSERT_NE(nullptr, term);
        finish_docs_with_field += field->docs_with_field;
        finish_docs_with_term += term->docs_with_term;
      };
      CheckQuery(MakeFilter(kPrefixId, "", order.front().get()), order, docs,
                 rdr);
      ASSERT_EQ(9, finish_count);
      ASSERT_GT(finish_docs_with_field, 0u);  // scorer collected field stats
      ASSERT_GT(finish_docs_with_term, 0u);   // scorer collected term stats
    }

    // empty prefix
    {
      Docs docs{31, 32, 1, 4, 9, 16, 21, 24, 26, 29};
      Costs costs{docs.size()};

      irs::Scorer::ptr scorer{
        irs::MakeTrackedUnique<tests::sort::FrequencySort>(TestAccount())};

      CheckQuery(MakeFilter(kPrefixId, "", scorer.get()), std::span{&scorer, 1},
                 docs, rdr);
    }

    // prefix
    {
      Docs docs{31, 32, 1, 4, 16, 21, 26, 29};
      Costs costs{docs.size()};

      std::array<irs::Scorer::ptr, 1> order{
        irs::MakeTrackedUnique<tests::sort::FrequencySort>(TestAccount())};

      CheckQuery(MakeFilter(kPrefixId, "a", order.front().get()), order, docs,
                 rdr);
    }

    // prefix
    {
      Docs docs{31, 32, 1, 4, 16, 21, 26, 29};
      Costs costs{docs.size()};

      std::array<irs::Scorer::ptr, 2> order{
        irs::MakeTrackedUnique<tests::sort::FrequencySort>(TestAccount()),
        irs::MakeTrackedUnique<tests::sort::FrequencySort>(TestAccount())};

      CheckQuery(MakeFilter(kPrefixId, "a", order.front().get()), order, docs,
                 rdr);
    }
  }

  void ByPrefixSequential(bool score_prune) {
    irs::BM25 bm25;
    irs::Scorer* score = &bm25;
    tests::IndexOptions opts;
    if (score_prune) {
      opts.scorer = score;
    }
    // add segment
    {
      tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                  &tests::NormStringJsonFieldFactory);
      add_segment(gen, tests::kOmCreate, std::move(opts));
    }

    auto rdr = open_reader();

    // empty query
    CheckQuery(irs::ByPrefix{TestAccount()}, Docs{}, Costs{0}, rdr);

    // empty field
    CheckQuery(MakeFilter(kEmptyFieldId, "xyz"), Docs{}, Costs{0}, rdr);

    // invalid field
    CheckQuery(MakeFilter(kInvalidId, "xyz"), Docs{}, Costs{0}, rdr);

    // invalid prefix
    CheckQuery(MakeFilter(kSameId, "xyz_invalid"), Docs{}, Costs{0}, rdr);

    // valid prefix
    {
      Docs result;
      for (size_t i = 0; i < 32; ++i) {
        result.push_back(irs::doc_id_t((irs::doc_limits::min)() + i));
      }

      Costs costs{result.size()};

      CheckQuery(MakeFilter(kSameId, "xyz"), result, costs, rdr);
    }

    // empty prefix : get all fields
    {
      Docs docs{1, 2, 3, 5, 8, 11, 14, 17, 19, 21, 24, 27, 31};
      Costs costs{docs.size()};

      CheckQuery(MakeFilter(kDuplicatedId, ""), docs, costs, rdr);
    }

    // single digit prefix
    {
      Docs docs{1, 5, 11, 21, 27, 31};
      Costs costs{docs.size()};

      CheckQuery(MakeFilter(kDuplicatedId, "a"), docs, costs, rdr);
    }

    CheckQuery(MakeFilter(kNameId, "!"), Docs{28}, Costs{1}, rdr);
    CheckQuery(MakeFilter(kPrefixId, "b"), Docs{9, 24}, Costs{2}, rdr);

    // multiple digit prefix
    {
      Docs docs{2, 3, 8, 14, 17, 19, 24};
      Costs costs{docs.size()};

      CheckQuery(MakeFilter(kDuplicatedId, "vcz"), docs, costs, rdr);
    }

    {
      Docs docs{1, 4, 21, 26, 31, 32};
      Costs costs{docs.size()};
      CheckQuery(MakeFilter(kPrefixId, "abc"), docs, costs, rdr);
    }

    {
      Docs docs{1, 4, 21, 26, 31, 32};
      Costs costs{docs.size()};

      CheckQuery(MakeFilter(kPrefixId, "abc"), docs, costs, rdr);
    }

    // whole word
    CheckQuery(MakeFilter(kPrefixId, "bateradsfsfasdf"), Docs{24}, Costs{1},
               rdr);
  }

  void ByPrefixSchemas() {
    // write segments
    {
      auto writer = open_writer(tests::kOmCreate);

      std::vector<tests::DocGeneratorBase::ptr> gens;
      gens.emplace_back(new tests::JsonDocGenerator(
        resource("AdventureWorks2014.json"), &tests::GenericJsonFieldFactory));
      gens.emplace_back(
        new tests::JsonDocGenerator(resource("AdventureWorks2014Edges.json"),
                                    &tests::GenericJsonFieldFactory));
      gens.emplace_back(new tests::JsonDocGenerator(
        resource("Northwnd.json"), &tests::GenericJsonFieldFactory));
      gens.emplace_back(new tests::JsonDocGenerator(
        resource("NorthwndEdges.json"), &tests::GenericJsonFieldFactory));
      add_segments(writer, gens);
    }

    auto rdr = open_reader();

    CheckQuery(MakeFilter(kNameSchemaId, "Addr"), Docs{1, 2, 77, 78}, rdr);
  }
};

TEST(by_prefix_test, options) {
  irs::ByPrefixOptions opts{TestAccount()};
  ASSERT_TRUE(opts.term.empty());
}

TEST(by_prefix_test, ctor) {
  irs::ByPrefix q{TestAccount()};
  ASSERT_EQ(irs::Type<irs::ByPrefix>::id(), q.type());
  ASSERT_EQ(irs::ByPrefixOptions{TestAccount()}, q.options());
  ASSERT_EQ(irs::field_limits::invalid(), q.field_id());
  ASSERT_EQ(irs::kNoBoost, q.GetBoost());
}

TEST(by_prefix_test, equal) {
  constexpr irs::field_id kField = 1;
  constexpr irs::field_id kField1 = 2;
  {
    irs::ByPrefix q = MakeFilter(kField, "term");

    ASSERT_EQ(q, MakeFilter(kField, "term"));
    ASSERT_NE(q, MakeFilter(kField1, "term"));
    ASSERT_NE(q, MakeFilter(kField, "terms"));
  }
}

TEST(by_prefix_test, boost) {
  constexpr irs::field_id kField = 1;

  // no boost
  {
    irs::ByPrefix q = MakeFilter(kField, "term");
    ASSERT_EQ(irs::kNoBoost, q.GetBoost());

    tests::PreparedFilter prepared{q, irs::SegmentView::Empty(), nullptr};
    ASSERT_TRUE(irs::QueryBuilder::IsEmpty(*prepared.Query(0)));
    ASSERT_EQ(irs::kNoBoost, prepared.Query(0)->Boost());
  }

  // with boost
  {
    irs::score_t boost = 1.5f;
    irs::ByPrefix q = MakeFilter(kField, "term");
    q.SetBoost(boost);
    ASSERT_EQ(boost, q.GetBoost());

    // a segment without the field matches nothing, and nothing carries no
    // boost -- so the boost is only observable where the field exists
    tests::PreparedFilter prepared{q, irs::SegmentView::Empty(), nullptr};
    ASSERT_TRUE(irs::QueryBuilder::IsEmpty(*prepared.Query(0)));
    ASSERT_EQ(irs::kNoBoost, prepared.Query(0)->Boost());
  }
}

TEST_P(PrefixFilterTestCase, by_prefix) {
  ByPrefixOrder();
  ByPrefixSequential(false);
  ByPrefixSequential(true);
  ByPrefixSchemas();
}

TEST_P(PrefixFilterTestCase, by_prefixes) { ByPrefixesSequential(); }

TEST_P(PrefixFilterTestCase, by_prefixes_terms) {
  for (const auto mode : {tests::kOmCreate, tests::kOmAppend}) {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen, mode);
  }
  auto rdr = open_reader();
  ASSERT_EQ(2, rdr.size());

  const std::vector<std::vector<std::string_view>> cases{
    {},
    {""},
    {"a"},
    {"a", "abc"},
    {"abc", "a"},
    {"b", "a", "b"},
    {"0", "abc", "abz", "b", "zzz"},
    {"vcz", "a", "x"},
    {"a", "ab", "abc", "abcd", "abcde"}};
  for (const auto& segment : rdr) {
    for (const auto field : {kPrefixId, kDuplicatedId}) {
      const auto* reader = segment.Field(field);
      ASSERT_NE(nullptr, reader);
      for (const auto& prefixes : cases) {
        irs::ArenaAllocator arena{TestAlloc().Budget()};
        std::vector<irs::bstring> expected;
        for (auto it = reader->iterator(arena); it->next();) {
          const irs::bytes_view term = it->value();
          if (std::ranges::any_of(prefixes, [&](std::string_view prefix) {
                return term.starts_with(irs::ViewCast<irs::byte_type>(prefix));
              })) {
            expected.emplace_back(term);
          }
        }
        const auto filter = MakePrefixesFilter(field, prefixes);
        std::vector<irs::bstring> iterated;
        for (auto cursor = filter.CompileTermIterator(*reader, arena);
             cursor->next();) {
          iterated.emplace_back(cursor->value());
        }
        EXPECT_EQ(expected, iterated);
        const auto pred = filter.CompileTermPredicate();
        ASSERT_NE(nullptr, pred);
        std::vector<irs::bstring> accepted;
        for (auto it = reader->iterator(arena); it->next();) {
          if (pred->Accepts(it->value())) {
            accepted.emplace_back(it->value());
          }
        }
        EXPECT_EQ(expected, accepted);
      }
    }
  }
}

TEST_P(PrefixFilterTestCase, by_prefixes_scored) {
  tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                              &tests::GenericJsonFieldFactory);
  add_segment(gen);
  auto rdr = open_reader();
  std::array<irs::Scorer::ptr, 1> order{
    irs::MakeTrackedUnique<tests::sort::FrequencySort>(TestAccount())};
  auto filter = MakePrefixesFilter(kPrefixId, {"a"});
  filter.SetScorer(order.front().get());
  CheckQuery(filter, order, Docs{31, 32, 1, 4, 16, 21, 26, 29}, rdr);
}

TEST(ByPrefixesOptionsTest, SetPrefixesKeepsSortedUncoveredPrefixes) {
  const auto prefixes_of = [](const std::vector<std::string_view>& input) {
    irs::containers::TrackedStrings terms{TestAccount()};
    for (const auto prefix : input) {
      terms.push_back(prefix);
    }
    irs::ByPrefixesOptions options{TestAccount()};
    options.SetPrefixes(std::move(terms));
    std::vector<std::string> result;
    for (const auto& prefix : options.Prefixes()) {
      result.emplace_back(prefix.AsView());
    }
    return result;
  };
  EXPECT_EQ((std::vector<std::string>{}), prefixes_of({}));
  EXPECT_EQ((std::vector<std::string>{"a", "b", "c"}),
            prefixes_of({"b", "ab", "a", "b", "abc", "c"}));
  EXPECT_EQ((std::vector<std::string>{""}), prefixes_of({"x", "", "y"}));
  EXPECT_EQ((std::vector<std::string>{"ab", "ac", "b"}),
            prefixes_of({"b", "ac", "ab", "abz", "acz"}));
}

TEST_P(PrefixFilterTestCase, visit) {
  // add segment
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }

  const irs::field_id field = kPrefixId;
  const irs::bytes_view term =
    irs::ViewCast<irs::byte_type>(std::string_view("ab"));

  tests::EmptyFilterVisitor visitor;
  // read segment
  auto index = open_reader();
  ASSERT_EQ(1, index.size());
  auto& segment = index[0];
  // get term dictionary for field
  const auto* reader = segment.Field(field);
  ASSERT_NE(nullptr, reader);
  irs::ByPrefixOptions options{TestAccount()};
  options.term = irs::bstring{term};
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  irs::ByPrefix::visit(segment, *reader, options, visitor, arena);
  ASSERT_EQ(1, visitor.prepare_calls_counter());
  ASSERT_EQ(6, visitor.visit_calls_counter());
  ASSERT_EQ((std::vector<std::pair<std::string_view, irs::score_t>>{
              {"abc", irs::kNoBoost},
              {"abcd", irs::kNoBoost},
              {"abcde", irs::kNoBoost},
              {"abcdrer", irs::kNoBoost},
              {"abcy", irs::kNoBoost},
              {"abde", irs::kNoBoost}}),
            visitor.term_refs<char>());

  visitor.reset();
}

TEST_P(PrefixFilterTestCase, by_prefix_order_partial_field_stats) {
  // segment 1 carries the "prefix" field
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  // segment 2 has no "prefix" field at all
  {
    tests::JsonDocGenerator gen(
      resource("simple_sequential.json"),
      [](tests::Document& doc, const std::string& name,
         const tests::JsonDocGenerator::JsonValue& data) {
        if (name == "name" && data.is_string()) {
          auto f = std::make_shared<tests::StringField>(name, data.str);
          f->id = tests::FieldIdForRuntime(name);
          doc.insert(std::move(f));
        }
      });
    add_segment(gen, tests::kOmAppend);
  }

  auto rdr = open_reader();
  ASSERT_EQ(2, rdr.size());

  // only the segments that have the field contribute to docs_with_field
  uint64_t expected_docs_with_field = 0;
  size_t segments_with_field = 0;
  for (const auto& segment : rdr) {
    if (const auto* field = segment.Field(kPrefixId)) {
      expected_docs_with_field += field->docs_count();
      ++segments_with_field;
    }
  }
  ASSERT_EQ(1u, segments_with_field);  // field present in a single segment
  ASSERT_GT(expected_docs_with_field, 0u);

  const irs::FieldCollector* shared_field = nullptr;
  size_t finish_count = 0;

  std::array<irs::Scorer::ptr, 1> order{
    irs::MakeTrackedUnique<tests::sort::CustomSort>(TestAccount())};
  auto& scorer = static_cast<tests::sort::CustomSort&>(*order.front());
  scorer.collectors_collect = [&](irs::byte_type*,
                                  const irs::FieldCollector* field,
                                  const irs::TermCollector* term) -> void {
    ++finish_count;
    ASSERT_NE(nullptr, field);
    ASSERT_NE(nullptr, term);
    if (shared_field == nullptr) {
      shared_field = field;
    } else {
      ASSERT_EQ(shared_field, field);  // same collector reused for every term
    }
    ASSERT_EQ(expected_docs_with_field, field->docs_with_field);
  };

  const auto filter = MakeFilter(kPrefixId, "", &scorer);
  tests::PreparedFilter prepared{filter, rdr, &scorer};
  ASSERT_NE(nullptr, prepared.Query(0));

  ASSERT_GT(finish_count, 1u);       // multiple scored terms
  ASSERT_NE(nullptr, shared_field);  // field stats were collected
}

TEST_P(PrefixFilterTestCase, by_prefix_order_multiple_terms_score) {
  // single field "name", three terms with frequencies 2 / 1 / 3
  {
    auto writer = open_writer(tests::kOmCreate);
    {
      auto& ctx = writer;
      for (const auto* value : {"aa", "aa", "ab", "ac", "ac", "ac"}) {
        auto doc = ctx.Insert();
        tests::StringField field{"name", value};
        field.id = kNameId;
        tests::InsertField(doc, field);
      }
    }
    dir().Commit(writer);
  }

  auto rdr = open_reader();
  ASSERT_EQ(1, rdr.size());

  // prefix "a" matches all three terms; each doc carries exactly one term, so
  // FrequencySort scores it 1 / docs_with_term:
  //   doc 1,2 -> "aa" (freq 2) -> 0.5
  //   doc 3   -> "ab" (freq 1) -> 1.0
  //   doc 4,5,6 -> "ac" (freq 3) -> 1/3
  ScoredDocs expected{
    {1, {0.5f}},    {2, {0.5f}},    {3, {1.f}},
    {4, {1.f / 3}}, {5, {1.f / 3}}, {6, {1.f / 3}},
  };

  irs::Scorer::ptr scorer{
    irs::MakeTrackedUnique<tests::sort::FrequencySort>(TestAccount())};
  CheckQuery(MakeFilter(kNameId, "a", scorer.get()), std::span{&scorer, 1},
             expected, rdr);
}

TEST_P(PrefixFilterTestCase, by_prefix_no_collector) {
  {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen);
  }
  auto rdr = open_reader();

  const irs::ByPrefix q = MakeFilter(kPrefixId, "ab");

  const auto collect = [&](tests::PreparedFilter::CollectMode mode) {
    tests::PreparedFilter prepared{q, rdr, nullptr, nullptr, mode};
    Docs docs;
    for (size_t i = 0, n = prepared.size(); i < n; ++i) {
      auto it = prepared.Execute(i);
      while (!irs::doc_limits::eof(it->Next())) {
        docs.push_back(it->Value());
      }
    }
    return docs;
  };

  const auto with_collector =
    collect(tests::PreparedFilter::CollectMode::Single);
  const auto without_collector =
    collect(tests::PreparedFilter::CollectMode::NoCollector);
  ASSERT_FALSE(without_collector.empty());
  ASSERT_EQ(with_collector, without_collector);
}

inline constexpr irs::field_id kNetworkId = tests::FieldIdFor("network");

void AppendBigEndian(irs::bstring& out, uint64_t value, size_t bytes) {
  for (size_t i = bytes; i != 0; --i) {
    out.push_back(static_cast<irs::byte_type>(value >> ((i - 1) * 8)));
  }
}

uint32_t NetworkOf(uint32_t address, uint32_t mask) {
  return mask == 0 ? 0 : address & ~((uint32_t{1} << (32 - mask)) - 1);
}

irs::bstring ExactTerm(uint32_t network, uint32_t mask) {
  irs::bstring term{0x40};
  AppendBigEndian(term, network, 4);
  AppendBigEndian(term, mask, 2);
  return term;
}

// One row of a column whose values are written as several terms of one
// field: an exact term, one term per coarser level, and a mask term.
std::vector<irs::bstring> NetworkTerms(uint32_t address, uint32_t mask) {
  const auto network = NetworkOf(address, mask);
  std::vector<irs::bstring> terms{ExactTerm(network, mask)};
  if (address != network) {
    AppendBigEndian(terms.back(), address, 4);
  }
  for (size_t level = 1; level <= 3; ++level) {
    irs::bstring term{static_cast<irs::byte_type>(0x40 + level)};
    AppendBigEndian(term, network >> (8 * level), 4 - level);
    terms.push_back(std::move(term));
  }
  if (mask < 32) {
    terms.push_back(irs::bstring{0x48, static_cast<irs::byte_type>(mask)});
  }
  return terms;
}

class TermsDocGenerator final : public tests::DocGeneratorBase {
 public:
  explicit TermsDocGenerator(
    const std::vector<std::vector<irs::bstring>>& rows) {
    _docs.reserve(rows.size());
    for (const auto& row : rows) {
      auto& doc = _docs.emplace_back();
      for (const auto& term : row) {
        auto field = std::make_shared<tests::BinaryField>();
        field->Name("network");
        field->id = kNetworkId;
        field->value(term);
        doc.insert(field, true, false);
      }
    }
  }

  const tests::Document* next() final {
    return _next < _docs.size() ? &_docs[_next++] : nullptr;
  }

  void reset() final { _next = 0; }

 private:
  std::vector<tests::Document> _docs;
  size_t _next = 0;
};

TEST_P(PrefixFilterTestCase, by_prefixes_matches_every_prefix_of_a_network) {
  std::mt19937 random{3};
  std::vector<std::vector<irs::bstring>> rows;
  for (size_t i = 0; i < 3000; ++i) {
    const uint32_t address = random() % 4 == 0
                               ? (random() % 2 == 0 ? 0xFFFFFFFF : 0xFEFFFFFF)
                               : static_cast<uint32_t>(random());
    rows.push_back(NetworkTerms(address, random() % 33));
  }
  {
    TermsDocGenerator gen{rows};
    add_segment(gen);
  }
  auto rdr = open_reader();

  std::mt19937 targets{7};
  for (size_t i = 0; i < 100; ++i) {
    const uint32_t address = i % 3 == 0 ? 0xFE000000 : targets();
    const uint32_t bits = targets() % 33;
    std::vector<irs::bstring> prefixes;
    for (uint32_t mask = 0; mask <= bits; ++mask) {
      prefixes.push_back(ExactTerm(NetworkOf(address, mask), mask));
    }
    Docs expected;
    for (size_t row = 0; row < rows.size(); ++row) {
      const bool matches = absl::c_any_of(rows[row], [&](const auto& term) {
        return absl::c_any_of(prefixes, [&](const auto& prefix) {
          return irs::bytes_view{term}.starts_with(prefix);
        });
      });
      if (matches) {
        expected.push_back(irs::doc_limits::min() + row);
      }
    }
    irs::ByPrefixes q{TestAccount()};
    *q.mutable_field_id() = kNetworkId;
    irs::containers::TrackedStrings tracked{TestAccount()};
    for (const auto& prefix : prefixes) {
      tracked.push_back(irs::ViewCast<char>(irs::bytes_view{prefix}));
    }
    q.mutable_options()->SetPrefixes(std::move(tracked));
    SCOPED_TRACE(testing::Message() << "target " << address << "/" << bits);
    CheckQuery(q, expected, rdr);
    if (HasFatalFailure() || HasNonfatalFailure()) {
      return;
    }
  }
}

TEST_P(PrefixFilterTestCase, seek_ge_after_seek_ge_lands_on_the_lower_bound) {
  std::mt19937 random{3};
  std::vector<std::vector<irs::bstring>> rows;
  std::vector<irs::bstring> all;
  for (size_t i = 0; i < 3000; ++i) {
    const uint32_t address = random() % 4 == 0
                               ? (random() % 2 == 0 ? 0xFFFFFFFF : 0xFEFFFFFF)
                               : static_cast<uint32_t>(random());
    rows.push_back(NetworkTerms(address, random() % 33));
    all.insert(all.end(), rows.back().begin(), rows.back().end());
  }
  absl::c_sort(all);
  all.erase(std::unique(all.begin(), all.end()), all.end());
  {
    TermsDocGenerator gen{rows};
    add_segment(gen);
  }
  auto rdr = open_reader();
  ASSERT_EQ(1, rdr.size());
  const auto* field = rdr[0].Field(kNetworkId);
  ASSERT_NE(nullptr, field);

  std::mt19937 pick{11};
  const auto near = [&](size_t index) {
    auto target = all[index];
    switch (pick() % 3) {
      case 0:
        target.resize(1 + pick() % target.size());
        break;
      case 1:
        target.push_back(0);
        break;
      default:
        break;
    }
    return target;
  };
  for (size_t i = 0; i < 20000; ++i) {
    const size_t first = pick() % all.size();
    auto from = near(first);
    auto to = near(first + pick() % (all.size() - first));
    if (to < from) {
      std::swap(from, to);
    }
    irs::ArenaAllocator arena{TestAlloc().Budget()};
    auto it = field->iterator(arena);
    for (const auto& target : {from, to}) {
      const auto expected = std::lower_bound(all.begin(), all.end(), target);
      const auto result = it->seek_ge(target);
      if (expected == all.end()) {
        ASSERT_EQ(irs::SeekResult::End, result) << i;
        break;
      }
      ASSERT_NE(irs::SeekResult::End, result) << i;
      ASSERT_EQ(irs::bytes_view{*expected}, it->value()) << i;
      ASSERT_EQ(*expected == target ? irs::SeekResult::Found
                                    : irs::SeekResult::NotFound,
                result)
        << i;
    }
  }
}

static constexpr auto kTestDirs = tests::kDirParams;

INSTANTIATE_TEST_SUITE_P(prefix_filter_test, PrefixFilterTestCase,
                         ::testing::Combine(::testing::ValuesIn(kTestDirs)),
                         PrefixFilterTestCase::to_string);

}  // namespace
