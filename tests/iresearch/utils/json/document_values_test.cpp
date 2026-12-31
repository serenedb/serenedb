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
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace duckdb {
namespace {

TEST(JsonValuesTest, MissingAndMismatchedValues) {
  constexpr std::string_view kText =
    R"({"s":"text","n":1,"t":true,"f":false,"nil":null,"a":[1],"big":18446744073709551616})";
  auto doc = JSONDocument::Parse(kText.data(), kText.size(),
                                 JSONReadFlags::BIGNUM_AS_RAW);
  auto root = doc->GetRoot();
  const auto missing = root.GetMember("absent");
  EXPECT_FALSE(missing.IsValid());
  EXPECT_EQ(missing.GetType(), JSONValueType::INVALID);
  EXPECT_FALSE(missing.IsNull());
  EXPECT_FALSE(missing.IsArray());
  EXPECT_FALSE(missing.IsInteger());
  EXPECT_FALSE(missing.GetBoolean());
  EXPECT_TRUE(missing.GetString().empty());
  EXPECT_FALSE(missing.GetMember("s").IsValid());
  EXPECT_THROW(missing.ToString(), irs::InternalError);
  EXPECT_TRUE(root.GetMember("nil").IsNull());
  const auto text = root.GetMember("s");
  EXPECT_FALSE(text.IsNull());
  EXPECT_FALSE(text.IsArray());
  EXPECT_FALSE(text.IsObject());
  EXPECT_EQ(text.GetString(), "text");
  EXPECT_TRUE(root.GetMember("a").IsArray());
  EXPECT_EQ(root.GetMember("big").GetString(), "18446744073709551616");
  EXPECT_TRUE(root.GetMember("n").GetString().empty());
  EXPECT_FALSE(root.GetMember("n").GetBoolean());
  EXPECT_TRUE(root.GetMember("t").GetBoolean());
  EXPECT_FALSE(root.GetMember("f").GetBoolean());
  root.IterateArray([](JSONValue) { ADD_FAILURE(); });
  root.GetMember("a").IterateObject(
    [](std::string_view, JSONValue) { ADD_FAILURE(); });
}

TEST(JsonValuesTest, CopyPreservesEveryNodeKind) {
  constexpr std::string_view kText =
    R"({"t":true,"f":false,"u":1,"s":-2,"d":0.5,"str":"x","nil":null,)"
    R"("raw":18446744073709551616,"a":[1,{"k":[]}],"o":{}})";
  ArenaAllocator arena{Allocator::DefaultAllocator()};
  JSONBuilder builder{arena};
  auto value = builder.Object();
  JSONBuilder::Add(*value, "t", builder.Boolean(true));
  JSONBuilder::Add(*value, "f", builder.Boolean(false));
  JSONBuilder::Add(*value, "u", builder.UnsignedInteger(1));
  JSONBuilder::Add(*value, "s", builder.SignedInteger(-2));
  JSONBuilder::Add(*value, "d", builder.Double(0.5));
  JSONBuilder::Add(*value, "str", builder.String("x"));
  JSONBuilder::Add(*value, "nil", builder.Null());
  JSONBuilder::Add(*value, "raw", builder.Raw("18446744073709551616"));
  auto elements = builder.Array();
  JSONBuilder::Append(*elements, builder.UnsignedInteger(1));
  auto nested = builder.Object();
  JSONBuilder::Add(*nested, "k", builder.Array());
  JSONBuilder::Append(*elements, nested);
  JSONBuilder::Add(*value, "a", elements);
  JSONBuilder::Add(*value, "o", builder.Object());
  auto root = builder.Object();
  JSONBuilder::Add(*root, builder.Key(std::string{"copy"}),
                   builder.Copy(*value));
  JSONBuilder::Append(*elements, builder.Null());
  JSONBuilder::Add(*root, "missing", builder.Null());
  JSONStringWriter writer;
  writer.Value(*root);
  EXPECT_EQ(writer.ToString(),
            absl::StrCat(R"({"copy":)", kText, R"(,"missing":null})"));
}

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
