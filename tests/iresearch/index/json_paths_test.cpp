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

#include <iresearch/index/json_paths.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "tests_shared.hpp"

namespace {

irs::bstring KeyPath(std::span<const std::string_view> keys) {
  irs::bstring path;
  for (const auto key : keys) {
    irs::AppendKeyStep(path, key);
  }
  return path;
}

std::string LeafText(const irs::JsonPaths& paths,
                     const irs::JsonPathLeaf& leaf) {
  const auto value = [&] -> std::string {
    switch (leaf.value.kind) {
      case irs::JsonLeafKind::String:
        return absl::StrCat("'", leaf.value.string, "'");
      case irs::JsonLeafKind::Number:
        return absl::StrCat(leaf.value.number);
      case irs::JsonLeafKind::Bool:
        return leaf.value.boolean ? "true" : "false";
      case irs::JsonLeafKind::Null:
        return "null";
      default:
        return "?";
    }
  }();
  return absl::StrCat(irs::PathText(paths.Path(leaf.node)), "@", leaf.doc, "=",
                      value);
}

struct Walked {
  irs::JsonPaths paths;
  duckdb::ArenaAllocator strings{duckdb::Allocator::DefaultAllocator()};
  std::vector<irs::JsonPathLeaf> leaves;

  std::vector<std::string> Walk(irs::doc_id_t doc, std::string_view json) {
    leaves.clear();
    paths.Walk(paths.Root(42), doc, json, strings, leaves);
    std::vector<std::string> texts;
    for (const auto& leaf : leaves) {
      texts.push_back(LeafText(paths, leaf));
    }
    return texts;
  }
};

}  // namespace

TEST(JsonPathsTest, ASubtreeIsAPrefixOfItsPaths) {
  const auto user = KeyPath({"user"});
  const auto user_name = KeyPath({"user", "name"});
  const auto username = KeyPath({"username"});
  EXPECT_TRUE(irs::bytes_view{user_name}.starts_with(irs::bytes_view{user}));
  EXPECT_FALSE(irs::bytes_view{username}.starts_with(irs::bytes_view{user}));
}

TEST(JsonPathsTest, KeepsEveryByteOfAKey) {
  const auto zero = KeyPath({std::string_view{"a\0b", 3}});
  const auto escape = KeyPath({"\x01"});
  irs::bstring array;
  irs::AppendArrayStep(array);
  EXPECT_NE(zero, array);
  EXPECT_NE(escape, array);
  EXPECT_NE(KeyPath({""}), array);
  EXPECT_FALSE(irs::HasArrayStep(zero));
  EXPECT_FALSE(irs::HasArrayStep(escape));
  EXPECT_TRUE(irs::HasArrayStep(array));
  EXPECT_EQ("$.\"a\\u0000b\"", irs::PathText(zero));
  EXPECT_EQ("$.\"\\u0001\"", irs::PathText(escape));
}

TEST(JsonPathsTest, ShowsAPathAsJsonPath) {
  irs::bstring items = KeyPath({"items"});
  irs::AppendArrayStep(items);
  irs::AppendKeyStep(items, "name");
  EXPECT_EQ("$.items[*].name", irs::PathText(items));
  EXPECT_TRUE(irs::HasArrayStep(items));
  EXPECT_EQ("$.\"a.b\".\"\".\"q\\\"u\".\"1a\"",
            irs::PathText(KeyPath({"a.b", "", "q\"u", "1a"})));
  EXPECT_EQ("$", irs::PathText({}));
}

TEST(JsonPathsTest, WalksObjectsAndArrays) {
  Walked walked;
  EXPECT_EQ((std::vector<std::string>{
              "$.user.name@7='ann'",
              "$.user.age@7=3",
              "$.tags[*]@7='a'",
              "$.tags[*]@7=null",
              "$.tags[*]@7=true",
              "$.k@7=1",
              "$.\"e\\\"sc\"@7='\"q\"'",
            }),
            walked.Walk(7, R"({"user": {"name": "ann", "age": 3},
                               "tags": ["a", null, true],
                               "k": 1, "k": 2,
                               "e\"sc": "\"q\"",
                               "nested": {"empty": {}, "list": []}})"));
}

TEST(JsonPathsTest, KeepsThePathsOfASession) {
  Walked walked;
  walked.Walk(1, R"({"user": {"name": "ann"}})");
  ASSERT_EQ(1, walked.leaves.size());
  const auto name = walked.leaves.front().node;
  walked.Walk(2, R"({"other": 1, "user": {"name": "bob"}})");
  ASSERT_EQ(2, walked.leaves.size());
  EXPECT_EQ(name, walked.leaves.back().node);
  EXPECT_EQ(2, walked.leaves.back().doc);
  EXPECT_NE(walked.paths.Root(42), walked.paths.Root(43));
  EXPECT_EQ(walked.paths.Root(42), walked.paths.Root(42));
}

TEST(JsonPathsTest, KeepsTheFirstOfEqualKeys) {
  Walked walked;
  EXPECT_EQ((std::vector<std::string>{"$.k@1='first'", "$.o.k@1=1"}),
            walked.Walk(1, R"({"k": "first", "o": {"k": 1, "k": 2},
                               "k": "second"})"));
}

TEST(JsonPathsTest, WalksAnArrayDocument) {
  Walked walked;
  EXPECT_EQ((std::vector<std::string>{"$[*]@3=1", "$[*].deep@3=true"}),
            walked.Walk(3, R"([1, {"deep": true}])"));
}

TEST(JsonPathsTest, RefusesADocumentItCannotRead) {
  Walked walked;
  ASSERT_SQL_ERROR(walked.Walk(1, R"({"a": })"),
                   ERRCODE_INVALID_TEXT_REPRESENTATION);
}
