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

#include <simdjson.h>

#include <array>
#include <cstddef>
#include <cstring>
#include <string_view>
#include <utility>

#include "iresearch/utils/bits/read_within_page.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/json/path.hpp"
#include "iresearch/utils/json/raw_reader.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

TEST(JsonDocumentTest, PageBoundariesAndTrailingBytes) {
  constexpr std::string_view kDocuments[] = {
    "[12,34]", R"({"a":"x\"y","b":[true,null]})", "1234", R"("quoted")", "true",
    "null",
  };
  constexpr std::string_view kAfter = "5678\"]}, \x01\xff";
  constexpr size_t kPage = duckdb::READ_WITHIN_PAGE_BYTES;
  alignas(kPage) std::array<char, 2 * kPage> pages;
  pages.fill('9');
  duckdb::JSONTreeParser parser;
  for (auto document : kDocuments) {
    SCOPED_TRACE(document);
    const auto size = document.size();
    for (auto at : {size_t{100}, kPage - size - 10, kPage - size}) {
      SCOPED_TRACE(at);
      auto* data = pages.data() + at;
      std::memcpy(data, document.data(), size);
      std::memcpy(data + size, kAfter.data(), kAfter.size());
      duckdb::JSONParseError error;
      const auto* root = parser.Parse(data, size, error);
      ASSERT_TRUE(root);
      duckdb::JSONStringWriter parsed;
      parsed.Value(*root);
      EXPECT_EQ(parsed.ToString(), document);

      duckdb::JSONStringWriter written;
      ASSERT_TRUE(parser.Write(data, size, written, error));
      EXPECT_EQ(written.ToString(), document);
      EXPECT_TRUE(parser.IsValid(data, size, error));
    }
  }
}

TEST(JsonDocumentTest, MoveParserDocumentAndWriter) {
  constexpr std::string_view kText = R"([1,-2,2.5,"x"])";
  // The parser and document support move construction only. Keep both
  // transfers and check that the final owners can still read the data.
  duckdb::JSONTreeParser first;
  duckdb::JSONTreeParser moved{std::move(first)};
  duckdb::JSONTreeParser parser{std::move(moved)};

  // The throwing parse API lives on JSONCommon. The parser alone reports
  // errors through its output parameter.
  const auto& root =
    duckdb::JSONCommon::ReadDocument(parser, kText.data(), kText.size());
  EXPECT_EQ(root.size, 4);
  try {
    duckdb::JSONCommon::ReadDocument(parser, "[1,", 3);
    FAIL() << "An unfinished array must fail to parse";
  } catch (const irs::InvalidTextRepresentation& error) {
    EXPECT_TRUE(std::string_view{error.what()}.contains("Malformed JSON"))
      << error.what();
  }

  auto document = duckdb::JSONDocument::Parse(kText.data(), kText.size());
  duckdb::JSONDocument moved_document{std::move(*document)};
  duckdb::JSONDocument final_document{std::move(moved_document)};
  constexpr std::array kNumeric{true, true, true, false};
  constexpr std::array kNumbers{1.0, -2.0, 2.5, 0.0};
  size_t index = 0;
  // The numeric predicates and conversion now belong to JSONNode.
  for (const auto& node : final_document.GetRoot().Elements()) {
    ASSERT_LT(index, kNumbers.size());
    EXPECT_EQ(node.IsNumber(), kNumeric[index]);
    EXPECT_EQ(node.GetNumber(), kNumbers[index]);
    ++index;
  }
  EXPECT_EQ(index, kNumbers.size());
  const duckdb::JSONNode invalid{.type = duckdb::JSONValueType::INVALID};
  EXPECT_FALSE(invalid.IsNumber());
  EXPECT_EQ(invalid.GetNumber(), 0);

  duckdb::JSONStringWriter writer;
  writer.StartObject();
  writer.Key("k");
  writer.String("v");
  writer.EndObject();
  duckdb::JSONStringWriter moved_writer{std::move(writer)};
  duckdb::JSONStringWriter assigned_writer;
  assigned_writer = std::move(moved_writer);
  EXPECT_EQ(assigned_writer.ToString(), R"({"k":"v"})");
}

TEST(JsonDocumentTest, NormalizedNumbersSurviveAppendsAndNestedReads) {
  duckdb::JSONTreeParser parser{duckdb::JSONReadFlags::NORMALIZE_NUMBERS};
  duckdb::JSONParseError error;
  char input[] = R"([90071992547409930e-1,123456789012345.60,"x\u0079",""])";
  constexpr std::string_view kSecond = "[120e-2,1.00e-500]";
  const auto first = parser.ParseAppend(input, sizeof(input) - 1, error);
  ASSERT_TRUE(first.IsValid());
  memset(input, ' ', sizeof(input));
  const auto second = parser.ParseAppend(kSecond.data(), kSecond.size(), error);
  ASSERT_TRUE(second.IsValid());
  EXPECT_EQ(parser.Node(first.GetIndex())->ToString(),
            R"([9007199254740993.0,123456789012345.6,"xy",""])");
  EXPECT_EQ(parser.Node(second.GetIndex())->ToString(), "[1.2,1e-500]");

  const simdjson::padded_string text{
    std::string_view{R"({"data":[10e-9,1.200]})"}};
  simdjson::ondemand::parser reader;
  simdjson::ondemand::document document;
  ASSERT_EQ(reader.iterate(text).get(document), simdjson::SUCCESS);
  simdjson::ondemand::value data;
  ASSERT_EQ(document["data"].get(data), simdjson::SUCCESS);
  const auto* node =
    parser.ParseValue(data, text.data(), text.data() + text.size());
  ASSERT_NE(node, nullptr);
  EXPECT_EQ(node->ToString(), "[1e-8,1.2]");
}

TEST(JsonDocumentTest, RawSlicesReferToOriginalTextAfterRetry) {
  duckdb::JSONTreeParser parser{duckdb::JSON_TYPE_READ_FLAGS};
  constexpr std::string_view kText = R"({"a": [1,  2,], "b": 3,})";
  size_t attempts = 0;
  duckdb::JSONParseError error;
  const auto read =
    [&](simdjson::ondemand::document& document,
        const duckdb::JSONSource& source) -> simdjson::error_code {
    if (++attempts == 1) {
      return simdjson::TAPE_ERROR;
    }
    EXPECT_TRUE(source.commas);
    simdjson::ondemand::object object;
    if (auto failed = document.get_object().get(object)) {
      return failed;
    }
    simdjson::ondemand::value a;
    if (auto failed = object.find_field("a").get(a)) {
      return failed;
    }
    std::string_view slice;
    if (auto failed = a.raw_json().get(slice)) {
      return failed;
    }
    EXPECT_EQ(source.Original(slice), "[1,  2,]");
    simdjson::ondemand::value b;
    if (auto failed = object.find_field("b").get(b)) {
      return failed;
    }
    EXPECT_EQ(source.Token(b.raw_json_token()), "3");
    return simdjson::SUCCESS;
  };
  ASSERT_TRUE(
    duckdb::JSONReader::Read(parser, kText.data(), kText.size(), error, read));
  EXPECT_EQ(attempts, 2);

  attempts = 0;
  constexpr std::string_view kPlain = "[1, 2]";
  ASSERT_TRUE(duckdb::JSONReader::Read(
    parser, kPlain.data(), kPlain.size(), error,
    [&](simdjson::ondemand::document&, const duckdb::JSONSource& source) {
      ++attempts;
      EXPECT_FALSE(source.commas);
      return simdjson::SUCCESS;
    }));
  EXPECT_EQ(attempts, 1);
}

}  // namespace
