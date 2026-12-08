////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2019 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#include <iresearch/index/norm.hpp>
#include <unordered_set>

#include "formats/column/test_cs_helpers.hpp"
#include "formats_test_case_base.hpp"
#include "index_dir.hpp"
#include "insert_field.hpp"
#include "tests_shared.hpp"

namespace {

inline constexpr irs::field_id kNameId = tests::FieldIdFor("name");
inline constexpr irs::field_id kSameId = tests::FieldIdFor("same");

using tests::FormatTestCase;

bool InsertWithName(irs::SegmentSession& writer, const tests::Document& doc) {
  auto& ctx = writer;
  {
    auto d = ctx.Insert();
    if (!tests::InsertFields(d, doc.indexed.begin(), doc.indexed.end())) {
      return false;
    }
    const auto* name =
      dynamic_cast<const tests::StringField*>(doc.indexed.get_by_id(kNameId));
    if (name != nullptr) {
      if (auto* cs = d.Columns(); cs != nullptr) {
        irs::tests::StoreFieldAt(*cs, kNameId, d.DocId(), *name);
      }
    }
  }
  return true;
}

class Format11TestCase : public FormatTestCase {};

TEST_P(Format11TestCase, open_10_with_11) {
  tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                              &tests::GenericJsonFieldFactory);

  const tests::Document* doc1 = gen.next();

  // write segment with format10
  {
    auto writer = open_writer(tests::kOmCreate, tests::IndexOptions{});
    ASSERT_TRUE(InsertWithName(writer, *doc1));

    dir().Commit(writer);
  }

  // check index
  auto index = dir().Read();
  ASSERT_EQ(1, index.size());
  ASSERT_EQ(1, index.Docs());
  ASSERT_EQ(1, index.LiveDocs());

  // check segment 0
  {
    auto& segment = index[0];
    ASSERT_EQ(1, segment.Docs());
    ASSERT_EQ(1, segment.LiveDocs());

    std::unordered_set<std::string_view> expected_name = {"A"};
    const auto* column = segment.Column(kNameId);
    ASSERT_NE(nullptr, column);
    irs::tests::BlobPointReader values{segment, *column};
    ASSERT_EQ(expected_name.size(),
              segment.Docs());  // total count of documents
    auto terms = segment.Field(kSameId);
    ASSERT_NE(nullptr, terms);
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    auto term_itr = terms->iterator(arena);
    ASSERT_TRUE(term_itr->next());

    for (auto docs_itr =
           tests::Docs(term_itr->postings(irs::IndexFeatures::None));
         !irs::doc_limits::eof(docs_itr->Next());) {
      ASSERT_EQ(1,
                expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
                  values, docs_itr->Value())));
    }

    ASSERT_TRUE(expected_name.empty());
  }
}

TEST_P(Format11TestCase, formats_11) {
  tests::JsonDocGenerator gen(resource("simple_sequential.json"),
                              &tests::GenericJsonFieldFactory);

  const tests::Document* doc1 = gen.next();
  const tests::Document* doc2 = gen.next();

  // write segment with format10
  {
    auto writer = open_writer(tests::kOmCreate, tests::IndexOptions{});
    ASSERT_TRUE(InsertWithName(writer, *doc1));

    dir().Commit(writer);
  }

  // write segment with format11
  {
    auto writer = open_writer(tests::kOmAppend, tests::IndexOptions{});
    ASSERT_TRUE(InsertWithName(writer, *doc2));

    dir().Commit(writer);
  }

  // check index
  auto index = dir().Read();
  ASSERT_EQ(2, index.size());
  ASSERT_EQ(2, index.Docs());
  ASSERT_EQ(2, index.LiveDocs());

  // check segment 0
  {
    auto& segment = index[0];
    ASSERT_EQ(1, segment.Docs());
    ASSERT_EQ(1, segment.LiveDocs());

    std::unordered_set<std::string_view> expected_name = {"A"};
    const auto* column = segment.Column(kNameId);
    ASSERT_NE(nullptr, column);
    irs::tests::BlobPointReader values{segment, *column};
    ASSERT_EQ(expected_name.size(),
              segment.Docs());  // total count of documents
    auto terms = segment.Field(kSameId);
    ASSERT_NE(nullptr, terms);
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    auto term_itr = terms->iterator(arena);
    ASSERT_TRUE(term_itr->next());

    for (auto docs_itr =
           tests::Docs(term_itr->postings(irs::IndexFeatures::None));
         !irs::doc_limits::eof(docs_itr->Next());) {
      ASSERT_EQ(1,
                expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
                  values, docs_itr->Value())));
    }

    ASSERT_TRUE(expected_name.empty());
  }

  // check segment 1
  {
    auto& segment = index[1];
    ASSERT_EQ(1, segment.Docs());
    ASSERT_EQ(1, segment.LiveDocs());

    std::unordered_set<std::string_view> expected_name = {"B"};
    const auto* column = segment.Column(kNameId);
    ASSERT_NE(nullptr, column);
    irs::tests::BlobPointReader values{segment, *column};
    ASSERT_EQ(expected_name.size(),
              segment.Docs());  // total count of documents
    auto terms = segment.Field(kSameId);
    ASSERT_NE(nullptr, terms);
    irs::LocalBudget arena_budget{TestAccount()};
    irs::ArenaAllocator arena{arena_budget};
    auto term_itr = terms->iterator(arena);
    ASSERT_TRUE(term_itr->next());

    for (auto docs_itr =
           tests::Docs(term_itr->postings(irs::IndexFeatures::None));
         !irs::doc_limits::eof(docs_itr->Next());) {
      ASSERT_EQ(1,
                expected_name.erase(irs::tests::ReadStoredStr<std::string_view>(
                  values, docs_itr->Value())));
    }

    ASSERT_TRUE(expected_name.empty());
  }
}

static constexpr auto kTestDirs = tests::kDirParams;
static const auto kTestValues =
  ::testing::Combine(::testing::ValuesIn(kTestDirs));

// 1.1 specific tests
INSTANTIATE_TEST_SUITE_P(Format11Test, Format11TestCase, kTestValues,
                         Format11TestCase::to_string);

}  // namespace
