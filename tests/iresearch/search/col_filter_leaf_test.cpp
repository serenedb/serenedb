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

#include <algorithm>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/search/detail/lazy_bitset.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>

#include "filter_test_case_base.hpp"
#include "tests_shared.hpp"

namespace {

std::unique_ptr<irs::ByTerm> MakeFilter(std::string_view field,
                                        std::string_view term) {
  auto filter = std::make_unique<irs::ByTerm>();
  *filter->mutable_field_id() = tests::FieldIdFor(field);
  filter->mutable_options()->term = irs::ViewCast<irs::byte_type>(term);
  return filter;
}

class MultiplesGenerator : public tests::DocGeneratorBase {
 public:
  explicit MultiplesGenerator(irs::doc_id_t count) : _count{count} {}

  const tests::Document* next() final {
    if (_pos == _count) {
      return nullptr;
    }
    _doc.clear();
    Insert("three", _pos % 3 == 0);
    Insert("five", _pos % 5 == 0);
    ++_pos;
    return &_doc;
  }

  void reset() final { _pos = 0; }

 private:
  void Insert(std::string_view name, bool multiple) {
    auto field =
      std::make_shared<tests::StringField>(name, multiple ? "yes" : "no");
    field->id = tests::FieldIdFor(name);
    _doc.insert(field);
  }

  irs::doc_id_t _count;
  irs::doc_id_t _pos = 0;
  tests::Document _doc;
};

class ColFilterLeafTestCase : public tests::FilterTestCaseBase {
 protected:
  static Docs Members(const irs::Filter& filter,
                      const irs::SegmentView& segment) {
    irs::ColFilterLeaf leaf{filter, segment};
    const irs::doc_id_t end = segment.Docs();
    Docs docs;
    for (auto doc = irs::doc_limits::kMin; doc < end; ++doc) {
      if (leaf.Contains(doc)) {
        docs.push_back(doc);
      }
    }
    EXPECT_FALSE(leaf.Contains(end));
    return docs;
  }

  void AddSequential(tests::OpenMode mode = tests::kOmCreate) {
    tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                                &tests::GenericJsonFieldFactory);
    add_segment(gen, mode);
  }
};

TEST_P(ColFilterLeafTestCase, term) {
  AddSequential();
  auto rdr = open_reader();
  ASSERT_EQ(1, rdr.size());
  const auto filter = MakeFilter("duplicated", "abcd");
  const auto docs = Members(*filter, rdr[0]);
  EXPECT_GT(docs.size(), 1);
  CheckQuery(*filter, docs, rdr);
}

TEST_P(ColFilterLeafTestCase, missing_term) {
  AddSequential();
  auto rdr = open_reader();
  ASSERT_EQ(1, rdr.size());
  EXPECT_TRUE(Members(*MakeFilter("duplicated", "missing"), rdr[0]).empty());
  EXPECT_TRUE(Members(*MakeFilter("missing", "abcd"), rdr[0]).empty());
}

TEST_P(ColFilterLeafTestCase, disjunction) {
  AddSequential();
  auto rdr = open_reader();
  ASSERT_EQ(1, rdr.size());
  irs::BooleanFilter any;
  any.Add(MakeFilter("name", "A"), irs::Occur::Should);
  any.Add(MakeFilter("duplicated", "vczc"), irs::Occur::Should);
  any.SetMinShouldMatch(1);
  const auto docs = Members(any, rdr[0]);
  EXPECT_GT(docs.size(), 1);
  CheckQuery(any, docs, rdr);
}

TEST_P(ColFilterLeafTestCase, per_segment) {
  AddSequential();
  AddSequential(tests::kOmAppend);
  auto rdr = open_reader();
  ASSERT_EQ(2, rdr.size());
  const auto filter = MakeFilter("name", "C");
  EXPECT_EQ(Members(*filter, rdr[0]), Members(*filter, rdr[1]));
  EXPECT_EQ(1, Members(*filter, rdr[0]).size());
}

TEST_P(ColFilterLeafTestCase, count_in) {
  constexpr auto kWindow = irs::detail::kWindowDocs;
  constexpr irs::doc_id_t kDocs = 3 * kWindow + 100;
  MultiplesGenerator gen{kDocs};
  add_segment(gen);
  auto rdr = open_reader();
  ASSERT_EQ(1, rdr.size());
  const irs::SegmentView& segment = rdr[0];
  ASSERT_EQ(kDocs, segment.Docs());

  const auto three = MakeFilter("three", "yes");
  const auto five = MakeFilter("five", "yes");
  const auto missing = MakeFilter("five", "missing");
  const auto query = three->PrepareSegment(segment, {});

  struct Range {
    irs::doc_id_t begin;
    irs::doc_id_t end;
  };
  const std::vector<std::vector<Range>> cases{
    {{0, kDocs}},
    {{0, 1}, {1, 15}, {15, 16}, {16, 64}, {64, 129}, {129, kWindow}},
    {{kWindow - 1, kWindow + 1}, {kWindow + 1, 2 * kWindow}},
    {{2 * kWindow + 7, 3 * kWindow - 7}, {3 * kWindow - 7, kDocs}},
    {{kDocs - 50, kDocs + kWindow}, {kDocs + 1, kDocs + 2}},
  };
  for (const auto& ranges : cases) {
    auto docs = irs::detail::MakeDocSet(query.get(), kDocs);
    irs::ColFilterLeaf leaf{*five, segment};
    irs::ColFilterLeaf none{*missing, segment};
    for (const auto& [begin, end] : ranges) {
      uint64_t expected = 0;
      for (auto doc = begin; doc < std::min(end, kDocs); ++doc) {
        expected += doc % 15 == 0;
      }
      docs.SkipTo(begin);
      EXPECT_EQ(expected, leaf.CountIn(docs, begin, end))
        << begin << ' ' << end;
      EXPECT_EQ(0, none.CountIn(docs, begin, end)) << begin << ' ' << end;
    }
  }
}

static constexpr auto kTestDirs = tests::kDirParams;

INSTANTIATE_TEST_SUITE_P(col_filter_leaf_test, ColFilterLeafTestCase,
                         ::testing::Combine(::testing::ValuesIn(kTestDirs)),
                         ColFilterLeafTestCase::to_string);

}  // namespace
