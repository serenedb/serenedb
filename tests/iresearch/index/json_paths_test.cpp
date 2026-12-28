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

#include <cmath>
#include <iresearch/common/exception.hpp>
#include <iresearch/index/json_paths.hpp>
#include <iresearch/index/path_fields.hpp>
#include <iresearch/index/path_tree.hpp>
#include <iresearch/json/json_common.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <limits>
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

irs::bstring PathOf(const irs::PathTree& tree, uint32_t node) {
  irs::bstring key;
  tree.ReadKey(node, key);
  return irs::bstring{irs::PathKeyPath(key)};
}

std::string LeafText(const irs::PathTree& tree, const irs::JsonPathLeaf& leaf) {
  const auto value = [&] -> std::string {
    switch (leaf.value.type) {
      case duckdb::JSONValueType::STRING:
        return absl::StrCat("'", leaf.value.GetString(), "'");
      case duckdb::JSONValueType::DOUBLE:
        return absl::StrCat(leaf.value.real);
      case duckdb::JSONValueType::BOOLEAN:
        return leaf.value.boolean ? "true" : "false";
      case duckdb::JSONValueType::JSON_NULL:
        return "null";
      case duckdb::JSONValueType::ARRAY:
        return "[]";
      case duckdb::JSONValueType::OBJECT:
        return "{}";
      default:
        return "?";
    }
  }();
  return absl::StrCat(irs::PathText(PathOf(tree, leaf.node)), "@", leaf.doc,
                      "=", value);
}

struct Walked {
  irs::JsonPaths paths;
  irs::PathTree tree{duckdb::Allocator::DefaultAllocator()};
  duckdb::ArenaAllocator strings{duckdb::Allocator::DefaultAllocator()};
  std::vector<irs::JsonPathLeaf> leaves;

  std::vector<std::string> Walk(irs::doc_id_t doc, std::string_view json) {
    leaves.clear();
    paths.Walk(tree, tree.Root(42), doc, json, strings, leaves);
    std::vector<std::string> texts;
    for (const auto& leaf : leaves) {
      texts.push_back(LeafText(tree, leaf));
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
  EXPECT_EQ((std::string_view{"$.\"a\0b\"", 7}), irs::PathText(zero));
  EXPECT_EQ("$.\"\x01\"", irs::PathText(escape));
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

TEST(JsonPathsTest, QuotesEveryKeyThatIsNoIdentifier) {
  const auto text = [](std::string_view key) {
    return irs::PathText(KeyPath({key}));
  };
  EXPECT_EQ("$.azAZ_09", text("azAZ_09"));
  for (const char c : std::string_view{"/:@[`{-. \t\n"}) {
    const std::string key{'a', c};
    EXPECT_EQ(absl::StrCat("$.\"", key, "\""), text(key));
  }
  EXPECT_EQ("$.\"_a\"", text("_a"));
  EXPECT_EQ("$.\"a\\\\b\"", text("a\\b"));
  EXPECT_EQ("$.\"\n\"", text("\n"));
}

TEST(JsonPathsTest, AShownPathReadsAsTheKeysItIsOf) {
  for (int byte = 0; byte != 256; ++byte) {
    const std::string first{static_cast<char>(byte), 'a'};
    const std::string second{'a', static_cast<char>(byte)};
    const auto text = irs::PathText(KeyPath({first, second}));
    const auto elements =
      duckdb::JSONCommon::ParsePathElements(text.data(), text.size(), false);
    ASSERT_EQ(2, elements.size()) << byte;
    EXPECT_EQ(first, elements[0].key) << byte;
    EXPECT_EQ(second, elements[1].key) << byte;
  }
}

TEST(JsonPathsTest, ShowsATruncatedPathToItsEnd) {
  const auto text = [](std::string_view bytes) {
    return irs::PathText(irs::ViewCast<irs::byte_type>(bytes));
  };
  EXPECT_EQ("$.ab", text("ab"));
  EXPECT_EQ("$.\"a\x01\"", text("a\x01"));
  EXPECT_EQ("$.\"\x01\"", text("\x01"));
}

TEST(JsonPathsTest, WalksObjectsAndArrays) {
  Walked walked;
  EXPECT_EQ((std::vector<std::string>{
              "$.user@7={}",
              "$.user.name@7='ann'",
              "$.user.age@7=3",
              "$.tags@7=[]",
              "$.tags[*]@7='a'",
              "$.tags[*]@7=null",
              "$.tags[*]@7=true",
              "$.k@7=1",
              "$.\"e\\\"sc\"@7='\"q\"'",
              "$.nested@7={}",
              "$.nested.empty@7={}",
              "$.nested.list@7=[]",
            }),
            walked.Walk(7, R"({"user": {"name": "ann", "age": 3},
                               "tags": ["a", null, true],
                               "k": 1, "k": 2,
                               "e\"sc": "\"q\"",
                               "nested": {"empty": {}, "list": []}})"));
}

TEST(JsonPathsTest, KeepsThePathsOfASegment) {
  Walked walked;
  walked.Walk(1, R"({"user": {"name": "ann"}})");
  ASSERT_EQ(2, walked.leaves.size());
  const auto name = walked.leaves.back().node;
  walked.Walk(2, R"({"other": 1, "user": {"name": "bob"}})");
  ASSERT_EQ(3, walked.leaves.size());
  EXPECT_EQ(name, walked.leaves.back().node);
  EXPECT_EQ(2, walked.leaves.back().doc);
  EXPECT_NE(walked.tree.Root(42), walked.tree.Root(43));
  EXPECT_EQ(walked.tree.Root(42), walked.tree.Root(42));
}

TEST(JsonPathsTest, KeepsTheFirstOfEqualKeys) {
  Walked walked;
  EXPECT_EQ(
    (std::vector<std::string>{"$.k@1='first'", "$.o@1={}", "$.o.k@1=1"}),
    walked.Walk(1, R"({"k": "first", "o": {"k": 1, "k": 2},
                               "k": "second"})"));
}

TEST(JsonPathsTest, WalksAnArrayDocument) {
  Walked walked;
  EXPECT_EQ((std::vector<std::string>{"$[*]@3=1", "$[*].deep@3=true"}),
            walked.Walk(3, R"([1, {"deep": true}])"));
}

TEST(JsonPathsTest, SkipsTheWholeValueOfARepeatedKey) {
  Walked walked;
  EXPECT_EQ((std::vector<std::string>{"$.k@1=1", "$.z@1='end'"}),
            walked.Walk(1, R"({"k": 1, "k": {"a": [2, {"k": 3}], "b": 4},
                               "k": [5], "z": "end"})"));
  EXPECT_EQ(
    (std::vector<std::string>{"$.k@2={}", "$.k.a@2=1", "$.z@2=2"}),
    walked.Walk(2, R"({"k": {"a": 1}, "k": {"a": 7, "b": 8}, "z": 2})"));
  EXPECT_EQ((std::vector<std::string>{"$[*].k@3=1", "$[*].k@3=2"}),
            walked.Walk(3, R"([{"k": 1, "k": 9}, {"k": 2}])"));
}

TEST(JsonPathsTest, FindsAPathWhateverTheOrderOfTheKeys) {
  Walked walked;
  walked.Walk(1, R"({"a": 1, "b": {"c": 2, "d": 3}, "e": 4})");
  const auto nodes = walked.tree.Size();
  EXPECT_EQ((std::vector<std::string>{"$.e@2=4", "$.b@2={}", "$.b.d@2=3",
                                      "$.b.c@2=2", "$.a@2=1"}),
            walked.Walk(2, R"({"e": 4, "b": {"d": 3, "c": 2}, "a": 1})"));
  EXPECT_EQ(nodes, walked.tree.Size());
}

TEST(JsonPathsTest, KeepsTheSameKeyUnderTwoParentsApart) {
  Walked walked;
  EXPECT_EQ((std::vector<std::string>{
              "$.id@1=1", "$.user@1={}", "$.user.id@1=2", "$.items@1=[]",
              "$.items[*].id@1=3", "$.ids@1=[]", "$.ids[*]@1=4"}),
            walked.Walk(1, R"({"id": 1, "user": {"id": 2},
                               "items": [{"id": 3}], "ids": [4]})"));
}

TEST(JsonPathsTest, KeepsTheRootsOfASinkApart) {
  Walked walked;
  auto& [paths, tree, strings, leaves] = walked;
  paths.Walk(tree, tree.Root(1), 0, R"({"a": 1})", strings, leaves);
  paths.Walk(tree, tree.Root(2), 0, R"({"a": 1})", strings, leaves);
  ASSERT_EQ(2, leaves.size());
  EXPECT_NE(leaves[0].node, leaves[1].node);
  EXPECT_EQ(PathOf(tree, leaves[0].node), PathOf(tree, leaves[1].node));
}

TEST(JsonPathsTest, KeepsAContainerUnlessItIsTheDocumentOrInAnArray) {
  Walked walked;
  EXPECT_EQ((std::vector<std::string>{
              "$.m@1=[]", "$.m[*][*]@1=1", "$.m[*][*]@1=2", "$.m[*][*]@1=3",
              "$.m[*]@1=4", "$.o@1={}", "$.l@1=[]", "$.s@1=''"}),
            walked.Walk(1, R"({"m": [[1, 2], [], [3], 4, {}], "o": {},
                               "l": [], "s": ""})"));
  EXPECT_TRUE(walked.Walk(2, "{}").empty());
  EXPECT_TRUE(walked.Walk(3, " [ ] ").empty());
  EXPECT_TRUE(walked.Walk(4, "[[], {}]").empty());
}

TEST(JsonPathsTest, KnowsWhichPathsGoThroughAnArray) {
  Walked walked;
  walked.Walk(1, R"({"a": {"b": 1}, "c": [{"d": {"e": 2}}]})");
  ASSERT_EQ(4, walked.leaves.size());
  for (const auto i : {0, 1, 2}) {
    EXPECT_FALSE(walked.tree.ThroughArray(walked.leaves[i].node)) << i;
  }
  EXPECT_TRUE(walked.tree.ThroughArray(walked.leaves[3].node));
  EXPECT_TRUE(irs::HasArrayStep(PathOf(walked.tree, walked.leaves[3].node)));
}

TEST(JsonPathsTest, ReadsWhatTheJsonTypeAccepts) {
  Walked walked;
  EXPECT_EQ((std::vector<std::string>{"$.a@1=[]", "$.a[*]@1=1", "$.b@1=2"}),
            walked.Walk(1, R"({"a": [1,], "b": 2,})"));
  walked.Walk(2, R"({"nan": NaN, "inf": -Infinity, "over": 1e400,
                     "digits": 123456789012345678901234567890,
                     "uint": 18446744073709551615, "neg": -0.0})");
  ASSERT_EQ(6, walked.leaves.size());
  for (const size_t i : {0, 1, 4, 5}) {
    ASSERT_EQ(duckdb::JSONValueType::DOUBLE, walked.leaves[i].value.type) << i;
  }
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  EXPECT_TRUE(std::isnan(walked.leaves[0].value.real));
  EXPECT_EQ(-kInfinity, walked.leaves[1].value.real);
  EXPECT_EQ(18446744073709551615., walked.leaves[4].value.real);
  EXPECT_EQ(0, walked.leaves[5].value.real);
  for (const size_t i : {2, 3}) {
    ASSERT_EQ(duckdb::JSONValueType::RAW, walked.leaves[i].value.type) << i;
  }
  EXPECT_EQ("1e400", walked.leaves[2].value.GetString());
  EXPECT_EQ("123456789012345678901234567890",
            walked.leaves[3].value.GetString());
}

TEST(JsonPathsTest, BorrowsStringsAndCopiesOnlyEscapedOnes) {
  Walked walked;
  const std::string json =
    R"({"plain": "a string longer than twelve bytes", "tab": "a\tb"})";
  walked.Walk(1, json);
  const auto leaves = walked.leaves;
  ASSERT_EQ(2, leaves.size());
  const auto plain = leaves[0].value.GetString();
  EXPECT_EQ(json.data() + json.find("a string"), plain.data());
  walked.Walk(2, R"({"tab": "overwrites\tthe parser's\nown buffer"})");
  EXPECT_EQ("a string longer than twelve bytes", plain);
  EXPECT_EQ("a\tb", leaves[1].value.GetString());
}

TEST(JsonPathsTest, UnescapesKeysAndKeepsTheirBytes) {
  Walked walked;
  EXPECT_EQ((std::vector<std::string>{{"$.\"a\0b\"@1=1", 11},
                                      "$.\"\x01\"@1=2",
                                      "$.\"\"@1=3",
                                      "$.\"\xC3\xA9t\xC3\xA9\"@1=4",
                                      "$.a_long_key_of_many_bytes@1=5"}),
            walked.Walk(1, R"({"a\u0000b": 1, "\u0001": 2, "": 3,
                               "\u00e9t\u00e9": 4,
                               "a_long_key_of_many_bytes": 5})"));
  EXPECT_EQ((std::vector<std::string>{"$.\"\xC3\xA9t\xC3\xA9\"@2=6"}),
            walked.Walk(2, "{\"\xC3\xA9t\xC3\xA9\": 6}"));
}

TEST(JsonPathsTest, WalkersOfOneTreeShareItsPaths) {
  Walked walked;
  walked.Walk(1, R"({"a": {"b": 1}})");
  const auto node = walked.leaves.back().node;
  const auto size = walked.tree.Size();
  irs::JsonPaths other;
  walked.leaves.clear();
  other.Walk(walked.tree, walked.tree.Root(42), 2, R"({"a": {"b": 2}})",
             walked.strings, walked.leaves);
  ASSERT_EQ(2, walked.leaves.size());
  EXPECT_EQ(node, walked.leaves.back().node);
  EXPECT_EQ(size, walked.tree.Size());
}

TEST(JsonPathsTest, RefusesAPathLongerThanTheLimit) {
  const auto nested = [](size_t depth) {
    std::string arrays(depth, '[');
    arrays += '1';
    arrays.append(depth, ']');
    return arrays;
  };
  constexpr auto kDeepest = irs::kMaxPathBytes / sizeof(irs::kPathArrayStep);
  Walked walked;
  ASSERT_EQ(1, walked.Walk(1, nested(kDeepest)).size());
  EXPECT_EQ(irs::kMaxPathBytes,
            PathOf(walked.tree, walked.leaves[0].node).size());
  ASSERT_SQL_ERROR(walked.Walk(2, nested(kDeepest + 1)),
                   ERRCODE_PROGRAM_LIMIT_EXCEEDED);
  ASSERT_SQL_ERROR(walked.Walk(3, nested(100'000)),
                   ERRCODE_PROGRAM_LIMIT_EXCEEDED);

  const std::string longest(irs::kMaxPathBytes - 1, 'k');
  EXPECT_EQ(1, walked.Walk(4, absl::StrCat("{\"", longest, "\": 1}")).size());
  ASSERT_SQL_ERROR(walked.Walk(5, absl::StrCat("{\"", longest, "k\": 1}")),
                   ERRCODE_PROGRAM_LIMIT_EXCEEDED);
  ASSERT_SQL_ERROR(walked.Walk(6, absl::StrCat("{\"", longest, "k\": 1}")),
                   ERRCODE_PROGRAM_LIMIT_EXCEEDED);
  EXPECT_EQ((std::vector<std::string>{"$.a@7=1"}),
            walked.Walk(7, R"({"a": 1})"));
}

TEST(JsonPathsTest, RefusesADocumentItCannotRead) {
  Walked walked;
  EXPECT_THROW(walked.Walk(1, R"({"a": })"), duckdb::InvalidInputException);
  EXPECT_THROW(walked.Walk(2, R"({"a": 1)"), duckdb::InvalidInputException);
  EXPECT_EQ((std::vector<std::string>{"$.a@3=1"}),
            walked.Walk(3, R"({"a": 1})"));
}
