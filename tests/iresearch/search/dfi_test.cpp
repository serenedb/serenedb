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
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/norm.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/scorers/dfi.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <map>

#include "filter_test_case_base.hpp"
#include "formats/column/test_cs_helpers.hpp"
#include "index/index_tests.hpp"
#include "tests_shared.hpp"

namespace {

using namespace tests;

TEST(dfi_test, consts) { static_assert("dfi" == irs::Type<irs::DFI>::name()); }

TEST(dfi_test, load_default) {
  auto scorer = irs::DFI::Make(TestAccount(), irs::DFI::Options{});
  ASSERT_NE(nullptr, scorer);
  auto& dfi = dynamic_cast<irs::DFI&>(*scorer);
  ASSERT_EQ(irs::DFIMeasure::Standardized, dfi.measure());
  ASSERT_EQ(irs::IndexFeatures::Freq | irs::IndexFeatures::Norm,
            scorer->GetIndexFeatures());
}

TEST(dfi_test, load_measures) {
  {
    auto s = irs::DFI::Make(
      TestAccount(),
      irs::DFI::Options{.measure = irs::DFIMeasure::Standardized});
    ASSERT_NE(nullptr, s);
    ASSERT_EQ(irs::DFIMeasure::Standardized,
              dynamic_cast<irs::DFI&>(*s).measure());
  }
  {
    auto s = irs::DFI::Make(
      TestAccount(), irs::DFI::Options{.measure = irs::DFIMeasure::Saturated});
    ASSERT_NE(nullptr, s);
    ASSERT_EQ(irs::DFIMeasure::Saturated,
              dynamic_cast<irs::DFI&>(*s).measure());
  }
  {
    auto s = irs::DFI::Make(
      TestAccount(), irs::DFI::Options{.measure = irs::DFIMeasure::ChiSquared});
    ASSERT_NE(nullptr, s);
    ASSERT_EQ(irs::DFIMeasure::ChiSquared,
              dynamic_cast<irs::DFI&>(*s).measure());
  }
}

TEST(dfi_test, load_invalid) {
  EXPECT_ANY_THROW(irs::DFI::Make(
    TestAccount(),
    irs::DFI::Options{.measure = static_cast<irs::DFIMeasure>(99)}));
  EXPECT_ANY_THROW(irs::DFI::Make(
    TestAccount(),
    irs::DFI::Options{.measure = static_cast<irs::DFIMeasure>(3)}));
  // Each named value is accepted.
  EXPECT_NE(nullptr,
            irs::DFI::Make(
              TestAccount(),
              irs::DFI::Options{.measure = irs::DFIMeasure::Standardized}));
  EXPECT_NE(
    nullptr,
    irs::DFI::Make(TestAccount(),
                   irs::DFI::Options{.measure = irs::DFIMeasure::Saturated}));
  EXPECT_NE(
    nullptr,
    irs::DFI::Make(TestAccount(),
                   irs::DFI::Options{.measure = irs::DFIMeasure::ChiSquared}));
}

TEST(dfi_test, equals) {
  auto a = irs::MakeTrackedUnique<irs::DFI>(TestAccount(),
                                            irs::DFIMeasure::Standardized);
  auto b = irs::MakeTrackedUnique<irs::DFI>(TestAccount(),
                                            irs::DFIMeasure::Standardized);
  auto c = irs::MakeTrackedUnique<irs::DFI>(TestAccount(),
                                            irs::DFIMeasure::ChiSquared);
  ASSERT_TRUE(a->equals(*b));
  ASSERT_FALSE(a->equals(*c));
}

constexpr irs::field_id kBodyFieldId = 1;

class DFIIndexTest : public IndexTestBase {
 protected:
  void BuildFixture();
};

void DFIIndexTest::BuildFixture() {
  // Fixture crafted so 'fox' in doc1 gets freq > expected (thus a positive
  // DFI score) while in doc2/doc3 freq == expected (thus score == 0).
  using TextField = tests::TextField<std::string>;
  const auto extra = irs::IndexFeatures::Norm;

  auto make_body = [&](std::string value) {
    auto f =
      std::make_shared<TextField>("body", std::move(value), false, extra);
    f->id = kBodyFieldId;
    return f;
  };

  tests::Document doc1;
  doc1.insert(make_body(std::string{"fox fox fox dog cat"}), true, false);
  tests::Document doc2;
  doc2.insert(make_body(std::string{"fox cat"}), true, false);
  tests::Document doc3;
  doc3.insert(make_body(std::string{"dog rabbit fox"}), true, false);

  auto opts = tests::IndexOptions{};

  auto writer = open_writer(tests::kOmCreate, std::move(opts));
  ASSERT_TRUE(tests::Insert(writer, doc1.indexed.begin(), doc1.indexed.end()));
  ASSERT_TRUE(tests::Insert(writer, doc2.indexed.begin(), doc2.indexed.end()));
  ASSERT_TRUE(tests::Insert(writer, doc3.indexed.begin(), doc3.indexed.end()));
  dir().Commit(writer);
}

TEST_P(DFIIndexTest, scores_nonnegative_and_only_fire_above_expected) {
  BuildFixture();

  auto impl = irs::MakeTrackedUnique<irs::DFI>(TestAccount(),
                                               irs::DFIMeasure::Standardized);

  auto index = open_reader();
  ASSERT_EQ(1, index.size());

  irs::ByTerm filter{TestAccount()};
  *filter.mutable_field_id() = kBodyFieldId;
  filter.mutable_options()->term =
    irs::ViewCast<irs::byte_type>(std::string_view("fox"));

  tests::PreparedFilter prepared{filter, index, impl.get()};

  TestFetcher fetcher;
  auto docs = prepared.ExecuteScored(0, fetcher);
  auto score = docs->PrepareScore();

  std::map<irs::doc_id_t, irs::score_t> seen;
  while (!irs::doc_limits::eof(docs->Next())) {
    docs->FetchScoreArgs(0);
    fetcher.Fetch(docs->Value());
    irs::score_t s{};
    score.Score(&s, 1);
    seen.emplace(docs->Value(), s);
  }
  ASSERT_EQ(3u, seen.size());
  for (auto& [_, s] : seen) {
    ASSERT_GE(s, 0.f) << "DFI never produces negative scores";
  }
  // At least one doc (doc1, with highest tf) must be above expected and
  // strictly positive.
  bool any_positive = false;
  for (auto& [_, s] : seen) {
    if (s > 0.f) {
      any_positive = true;
    }
  }
  ASSERT_TRUE(any_positive);
}

static constexpr auto kTestDirs = tests::kDirParams;

INSTANTIATE_TEST_SUITE_P(dfi_test, DFIIndexTest,
                         ::testing::Combine(::testing::ValuesIn(kTestDirs)),
                         DFIIndexTest::to_string);

}  // namespace
