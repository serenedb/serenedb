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

#include <array>
#include <iresearch/formats/empty_term_reader.hpp>
#include <iresearch/formats/posting_meta.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/detail/window.hpp>
#include <iresearch/search/fill/make.hpp>
#include <iresearch/search/fill/single_posting_docs.hpp>
#include <iresearch/search/queries/term_state.hpp>
#include <vector>

#include "tests_shared.hpp"

namespace {

using irs::doc_id_t;
using irs::detail::kWindowBits;
using irs::detail::kWindowDocs;

constexpr doc_id_t kWindows = 3;

irs::PostingMeta Single(doc_id_t doc) {
  return {.docs_count = 1, .freq = 1, .first = doc, .last = doc};
}

irs::PostingMeta Pair(doc_id_t first, doc_id_t last) {
  return {.docs_count = 2, .freq = 2, .first = first, .last = last, .index = 1};
}

irs::PostingMeta Range(doc_id_t first, uint32_t docs) {
  return {.docs_count = docs,
          .freq = docs,
          .first = first,
          .last = first + static_cast<doc_id_t>(docs - 1)};
}

std::vector<doc_id_t> DocsOf(const irs::PostingMeta& meta) {
  std::vector<doc_id_t> docs;
  if (irs::ShapeOf(meta) == irs::PostingShape::Pair) {
    return {meta.first, meta.last};
  }
  for (auto doc = meta.first; doc <= meta.last; ++doc) {
    docs.push_back(doc);
  }
  return docs;
}

bool Has(const irs::detail::Scratch& mask, doc_id_t offset) {
  return (mask[offset / kWindowBits] >> (offset % kWindowBits) & 1) != 0;
}

class InlinePostingTest : public ::testing::TestWithParam<irs::PostingMeta> {};

TEST_P(InlinePostingTest, fill_sets_and_clears_each_document_of_its_window) {
  const auto meta = GetParam();
  ASSERT_TRUE(irs::IsInline(meta));
  const auto docs = DocsOf(meta);
  irs::fill::InlineDocs set{meta};
  irs::fill::InlineDocs cleared{meta};
  for (doc_id_t window = 0; window != kWindows; ++window) {
    const doc_id_t min = window * kWindowDocs;
    const doc_id_t max = min + kWindowDocs;
    SCOPED_TRACE(min);
    irs::detail::Scratch ones;
    absl::c_fill(ones, ~uint64_t{0});
    irs::detail::Scratch zeros{};
    const auto next_set = set.FillOr(min, max, zeros.data());
    const auto next_cleared = cleared.FillAndNot(min, max, ones.data());
    EXPECT_EQ(next_set, next_cleared);
    const auto after = absl::c_upper_bound(docs, max - 1);
    EXPECT_EQ(after == docs.end() ? irs::doc_limits::kEOF : *after, next_set);
    for (doc_id_t offset = 0; offset != kWindowDocs; ++offset) {
      const bool member = absl::c_binary_search(docs, min + offset);
      ASSERT_EQ(member, Has(zeros, offset)) << min + offset;
      ASSERT_EQ(!member, Has(ones, offset)) << min + offset;
    }
  }
}

INSTANTIATE_TEST_SUITE_P(inline_posting_test, InlinePostingTest,
                         ::testing::Values(Single(70), Single(kWindowDocs),
                                           Pair(60, 2 * kWindowDocs),
                                           Pair(kWindowDocs - 1, kWindowDocs),
                                           Range(kWindowDocs - 40, 200),
                                           Range(3, 3),
                                           Range(2 * kWindowDocs - 256, 256)));

TEST(InlinePostingScoredTest, an_unscored_document_fills_without_scores) {
  const irs::EmptyTermReader reader{1};
  const irs::detail::PostingClause posting{irs::TermState{&reader, Single(70)}};
  ASSERT_EQ(nullptr, posting.stats.stats);
  auto node = irs::fill::MakeSinglePostingScored(
    posting, irs::SegmentView::Empty(), {}, irs::ScoreMergeType::Sum);
  ASSERT_NE(nullptr, node);
  irs::detail::Scratch mask{};
  std::array<irs::score_t, kWindowDocs> scores;
  scores.fill(7);
  EXPECT_EQ(irs::doc_limits::kEOF,
            node->Fill(0, kWindowDocs, mask.data(), scores.data()));
  for (doc_id_t offset = 0; offset != kWindowDocs; ++offset) {
    ASSERT_EQ(offset == 70, Has(mask, offset)) << offset;
    ASSERT_EQ(7, scores[offset]) << offset;
  }
}

}  // namespace
