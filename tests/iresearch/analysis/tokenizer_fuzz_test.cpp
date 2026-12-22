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
#include "iresearch/analysis/tokenizer_config.hpp"
#include <variant>
#include <vector>

#include "tests/iresearch/analysis/tokenizer_fuzz_cases.hpp"
#include "tests/iresearch/analysis/tokenizer_fuzz_checks.hpp"
#include "tests/iresearch/analysis/tokenizer_fuzz_specs.hpp"

namespace {

using namespace tests::fuzz;

TEST(TokenizerFuzz, SpecsCoverEveryTokenizerKind) {
  using Config = decltype(irs::analysis::TokenizerOptions::config);
  constexpr auto kKinds = std::variant_size_v<Config>;
  std::vector<bool> seen(kKinds, false);
  for (const auto& spec : AllSpecs()) {
    SCOPED_TRACE(spec.name);
    const auto cfg = spec.config();
    ASSERT_LT(cfg.config.index(), kKinds);
    seen[cfg.config.index()] = true;
  }
  std::vector<size_t> optional{
    Config{irs::analysis::SqlTokenizer::Options{}}.index()};
  if (!ModelsAvailable()) {
    optional.push_back(
      Config{irs::analysis::ClassificationTokenizer::Options{}}.index());
    optional.push_back(
      Config{irs::analysis::NearestNeighborsTokenizer::Options{}}.index());
  }
  for (size_t i = 0; i < kKinds; ++i) {
    if (std::find(optional.begin(), optional.end(), i) != optional.end()) {
      continue;
    }
    EXPECT_TRUE(seen[i]) << "TokenizerOptions alternative " << i
                         << " has no fuzz spec";
  }
}

TEST(TokenizerFuzz, EverySpecConstructsAndDeclaresSaneTraits) {
  CheckTraits(SelectedSpecs());
}

TEST(TokenizerFuzz, EdgeCases) { CheckEdgeCases(SelectedSpecs()); }

TEST(TokenizerFuzz, Mutation) { CheckMutations(SelectedSpecs()); }

TEST(TokenizerFuzz, BlockFillMatchesPerValue) {
  CheckBlockFill(SelectedSpecs());
}

TEST(TokenizerFuzz, StableTermsSurviveFinish) {
  CheckStableTerms(SelectedSpecs());
}

TEST(TokenizerFuzz, RecoversAfterRejectedValue) {
  CheckRecovery(SelectedSpecs());
}

TEST(TokenizerFuzz, BatchBoundaryResumption) {
  CheckBatchBoundaries(SelectedSpecs());
}

TEST(TokenizerFuzz, HugeValues) { CheckHugeValues(SelectedFamilies()); }

TEST(TokenizerFuzz, RebindCycles) { CheckRebinds(SelectedSpecs()); }

TEST(TokenizerFuzz, MemoryUsageStaysBounded) {
  CheckMemoryUsage(SelectedSpecs());
}

class TokenizerFuzzLoad : public testing::TestWithParam<LoadPart> {};

TEST_P(TokenizerFuzzLoad, ManyValues) { CheckLoad(GetParam()); }

INSTANTIATE_TEST_SUITE_P(Families, TokenizerFuzzLoad,
                         testing::ValuesIn(LoadParts(SelectedFamilies())),
                         [](const testing::TestParamInfo<LoadPart>& info) {
                           return LoadPartName(info.param);
                         });

}  // namespace
