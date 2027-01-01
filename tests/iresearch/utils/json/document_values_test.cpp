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
#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <string>
#include <string_view>

#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace duckdb {
namespace {

TEST(JsonValuesTest, InvalidNumbersAndUtf8NeedExplicitPermission) {
  constexpr auto kNan = std::numeric_limits<double>::quiet_NaN();
  constexpr auto kInfinity = -std::numeric_limits<double>::infinity();
  constexpr std::string_view kInvalid = "a\xff";
  const auto long_invalid = absl::StrCat(std::string(70, 'b'), kInvalid);
  JSONStringWriter strict;
  EXPECT_THROW(strict.Double(kNan), irs::NumericValueOutOfRange);
  EXPECT_THROW(strict.Double(kInfinity), irs::NumericValueOutOfRange);
  EXPECT_THROW(strict.String(kInvalid), irs::CharacterNotInRepertoire);
  EXPECT_THROW(strict.String(long_invalid), irs::CharacterNotInRepertoire);
  strict.StartObject();
  EXPECT_THROW(strict.Key(kInvalid), irs::CharacterNotInRepertoire);

  JSONStringWriter writer{JSONWriteFlags::ALLOW_INF_AND_NAN |
                          JSONWriteFlags::ALLOW_INVALID_UNICODE};
  writer.StartObject();
  writer.Key(kInvalid);
  writer.StartArray();
  writer.Double(kNan);
  writer.Double(kInfinity);
  writer.String(kInvalid);
  writer.String(long_invalid);
  writer.EndArray();
  writer.EndObject();
  EXPECT_EQ(writer.ToString(),
            absl::StrCat("{\"a\xff\":[NaN,-Infinity,\"a\xff\",\"", long_invalid,
                         "\"]}"));
}

class JsonParserBudgetTest : public TestBase {};

TEST_F(JsonParserBudgetTest, ParseBuffersAndNodesUseTheSuppliedAllocator) {
  constexpr size_t kElements = 100000;
  std::string text{"["};
  text.reserve(kElements * 5 + 3);
  for (size_t i = 0; i < kElements; ++i) {
    text += R"("ab",)";
  }
  text += "1]";
  SharedBudget budget;
  Allocator allocator{&budget};
  {
    JSONTreeParser parser{JSONReadFlags::NONE, allocator};
    JSONParseError error;
    auto root = parser.ParseAppend(text.data(), text.size(), error);
    ASSERT_TRUE(root.IsValid());
    EXPECT_EQ(parser.Node(root.GetIndex())->size, kElements + 1);
    EXPECT_GE(budget.Used(), text.size() * sizeof(uint32_t) +
                               (kElements + 2) * sizeof(JSONNode));
  }
  EXPECT_EQ(budget.Used(), 0);
}

TEST_F(JsonParserBudgetTest, OutOfMemoryIsNotAParseError) {
  SharedBudget budget{1};
  Allocator allocator{&budget};
  JSONTreeParser parser{JSONReadFlags::NONE, allocator};
  std::string document{"[1, 2]"};
  const auto length = document.size();
  document.append(JSONTreeParser::PADDING, '\0');
  JSONParseError error;
  EXPECT_THROW(
    parser.ParseAppend(document.data(), length, document.size(), error),
    irs::OutOfMemory);
  EXPECT_FALSE(error.HasError());
}

}  // namespace
}  // namespace duckdb
