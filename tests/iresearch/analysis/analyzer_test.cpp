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

#include "iresearch/analysis/tokenizer.hpp"

#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/text_chain.hpp"
#include "tests/iresearch/token_sink_utils.hpp"

namespace tests {

class AnalyzerTest : public ::testing::Test {};

}  // namespace tests

using namespace tests;

TEST_F(AnalyzerTest, test_load) {
  {
    auto analyzer = tests::MakeTextChain({.locale = "en"});

    ASSERT_NE(nullptr, analyzer);
    ASSERT_TRUE(tests::Analyze(*analyzer, "abc").has_value());
  }

  {
    auto analyzer = tests::MakeTextChain(
      {.locale = "en", .stopwords = {"abc", "def", "ghi"}});

    ASSERT_NE(nullptr, analyzer);
    const auto tokens = tests::Analyze(*analyzer, "abc");
    ASSERT_TRUE(tokens.has_value());
    ASSERT_TRUE(tokens->empty());
  }

  {
    ASSERT_ANY_THROW(irs::analysis::StemmingTokenizer::Make(
      irs::analysis::StemmingTokenizer::Options{}, tests::MakeCtx()));
  }
}
