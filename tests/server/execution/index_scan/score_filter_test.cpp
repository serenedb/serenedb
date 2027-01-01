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

#include <array>
#include <bit>
#include <cstdint>
#include <memory>
#include <numeric>
#include <random>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/session/connection.hpp"

namespace {

TEST(ScoreFilterTest, RunsAndMasksKeepTheScoresBelowTheBound) {
  constexpr uint32_t kWords = irs::doc_limits::kMinCapacity / 64;
  constexpr uint32_t kDocs = kWords * 64;
  constexpr irs::score_t kBound = 0.4F;
  const duckdb::ExpressionFilter below{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_LESSTHAN,
      std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::FLOAT, 0),
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value::FLOAT(kBound)))};
  duckdb::Connection con;
  irs::ColFilterStateCache states;
  auto& state = states.State(*con.context, below);
  std::mt19937 rng{7};
  std::uniform_real_distribution<irs::score_t> random;
  std::vector<irs::score_t> scores(kDocs);
  for (auto& score : scores) {
    score = random(rng);
  }
  for (const uint32_t n : {uint32_t{1}, uint32_t{63}, uint32_t{65}, kDocs}) {
    SCOPED_TRACE(n);
    std::vector<irs::doc_id_t> docs(kDocs);
    std::iota(docs.begin(), docs.end(), irs::doc_id_t{1});
    auto kept_scores = scores;
    std::vector<irs::doc_id_t> want;
    for (uint32_t i = 0; i != n; ++i) {
      if (scores[i] < kBound) {
        want.push_back(docs[i]);
      }
    }
    docs.resize(irs::ColFilterChain::FilterDocsScores(state, docs.data(),
                                                      kept_scores.data(), n));
    ASSERT_EQ(want, docs);
    for (size_t i = 0; i != docs.size(); ++i) {
      ASSERT_EQ(scores[docs[i] - 1], kept_scores[i]);
    }
  }
  std::array<uint64_t, kWords> in;
  for (auto& word : in) {
    word = (uint64_t{rng()} << 32) | rng();
  }
  in[1] = 0;
  std::array<uint64_t, kWords> out;
  const auto kept = irs::ColFilterChain::FilterMaskScores(
    state, in.data(), out.data(), scores.data(), kWords);
  uint32_t count = 0;
  for (uint32_t i = 0; i != kDocs; ++i) {
    const auto bit = uint64_t{1} << (i % 64);
    const bool want = (in[i / 64] & bit) != 0 && scores[i] < kBound;
    ASSERT_EQ(want, (out[i / 64] & bit) != 0) << i;
    count += want ? 1 : 0;
  }
  EXPECT_EQ(count, kept);
}

}  // namespace
