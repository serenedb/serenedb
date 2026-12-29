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

#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/utils/string/util.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::StringUtil;

TEST(StringUtilTest, ValuesFollowByteOrdering) {
  constexpr const char* kWords[]{"HXR", "NUT", "ZZZ"};
  for (const auto* lhs : kWords) {
    for (const auto* rhs : kWords) {
      const int cmp = std::strcmp(lhs, rhs);
      const duckdb::Value a{std::string_view{lhs}};
      const duckdb::Value b{std::string_view{rhs}};
      EXPECT_EQ(a > b, cmp > 0);
      EXPECT_EQ(a >= b, cmp >= 0);
      EXPECT_EQ(a <= b, cmp <= 0);
      EXPECT_EQ(a == b, cmp == 0);
      EXPECT_EQ(a != b, cmp != 0);
    }
  }
}

TEST(StringUtilTest, CommonPrefixCountsBytes) {
  using namespace std::string_view_literals;
  EXPECT_EQ(irs::CommonPrefixLength(""sv, ""sv), 0);
  EXPECT_EQ(irs::CommonPrefixLength("abc"sv, ""sv), 0);
  EXPECT_EQ(irs::CommonPrefixLength("abc"sv, "xyz"sv), 0);
  EXPECT_EQ(irs::CommonPrefixLength("abc"sv, "abc"sv), 3);
  EXPECT_EQ(irs::CommonPrefixLength("abc"sv, "abcdef"sv), 3);
  EXPECT_EQ(irs::CommonPrefixLength("abcdef"sv, "abcxyz"sv), 3);
  EXPECT_EQ(irs::CommonPrefixLength("🦆ab"sv, "🦆ac"sv), 5);
}

TEST(StringUtilTest, NextPrefix) {
  std::string prefix = "abc";
  EXPECT_TRUE(StringUtil::FindNextPrefix(prefix));
  EXPECT_EQ(prefix, "abd");
  prefix = "a\xFF\xFF";
  EXPECT_TRUE(StringUtil::FindNextPrefix(prefix));
  EXPECT_EQ(prefix, "b");
  prefix = "\xFF\xFF";
  EXPECT_FALSE(StringUtil::FindNextPrefix(prefix));
  EXPECT_EQ(prefix, "\xFF\xFF");
  prefix.clear();
  EXPECT_FALSE(StringUtil::FindNextPrefix(prefix));
}

TEST(StringUtilTest, SplitOutsideNestedParentheses) {
  EXPECT_EQ(StringUtil::SplitWithParentheses(""), (std::vector<std::string>{}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("x"),
            (std::vector<std::string>{"x"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("hello"),
            (std::vector<std::string>{"hello"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("hello,world"),
            (std::vector<std::string>{"hello", "world"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(
              "STRUCT(year BIGINT, month BIGINT, day BIGINT)"),
            (std::vector<std::string>{
              "STRUCT(year BIGINT, month BIGINT, day BIGINT)"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("(apple)"),
            (std::vector<std::string>{"(apple)"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("(apple, pear)"),
            (std::vector<std::string>{"(apple, pear)"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("(apple, pear) banana"),
            (std::vector<std::string>{"(apple, pear) banana"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("banana (apple, pear)"),
            (std::vector<std::string>{"banana (apple, pear)"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("banana (apple, pear) banana"),
            (std::vector<std::string>{"banana (apple, pear) banana"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("map::MAP(ANY,ANY),key::ANY"),
            (std::vector<std::string>{"map::MAP(ANY,ANY)", "key::ANY"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(
              "extra,STRUCT(year BIGINT, month BIGINT, day BIGINT)"),
            (std::vector<std::string>{
              "extra", "STRUCT(year BIGINT, month BIGINT, day BIGINT)"}));
  EXPECT_EQ(
    StringUtil::SplitWithParentheses(
      "extra,STRUCT(year BIGINT, month BIGINT, day BIGINT),extra"),
    (std::vector<std::string>{
      "extra", "STRUCT(year BIGINT, month BIGINT, day BIGINT)", "extra"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("aa(bb)cc,dd(ee)ff"),
            (std::vector<std::string>{"aa(bb)cc", "dd(ee)ff"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("aa(bb cc,dd),ee(f,,f)gg"),
            (std::vector<std::string>{"aa(bb cc,dd)", "ee(f,,f)gg"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(","),
            (std::vector<std::string>{""}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(",,"),
            (std::vector<std::string>{"", ""}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("aa,"),
            (std::vector<std::string>{"aa"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(",aa"),
            (std::vector<std::string>{"", "aa"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(",(aa,),"),
            (std::vector<std::string>{"", "(aa,)"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(" "),
            (std::vector<std::string>{" "}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("   "),
            (std::vector<std::string>{"   "}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("   , "),
            (std::vector<std::string>{"   ", " "}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("aa, bb"),
            (std::vector<std::string>{"aa", " bb"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(" aa,(bb, cc) "),
            (std::vector<std::string>{" aa", "(bb, cc) "}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(
              "STRUCT(aa BIGINT, bb STRUCT(cc BIGINT, dd BIGINT, BIGINT))"),
            (std::vector<std::string>{
              "STRUCT(aa BIGINT, bb STRUCT(cc BIGINT, dd BIGINT, BIGINT))"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("(((aa)))"),
            (std::vector<std::string>{"(((aa)))"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("((aa, bb))"),
            (std::vector<std::string>{"((aa, bb))"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses("aa,(bb,(cc,dd)),ee"),
            (std::vector<std::string>{"aa", "(bb,(cc,dd))", "ee"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(" aa,[bb, cc] )", ',', '[', ']'),
            (std::vector<std::string>{" aa", "[bb, cc] )"}));
  EXPECT_EQ(StringUtil::SplitWithParentheses(" aa|(bb| cc),dd", '|'),
            (std::vector<std::string>{" aa", "(bb| cc),dd"}));
  for (const auto* invalid :
       {"(", ")", "aa(bb", "aa)bb", "(aa)bb)", "(aa(bb)"}) {
    EXPECT_THROW(StringUtil::SplitWithParentheses(invalid),
                 duckdb::InvalidInputException)
      << invalid;
  }
}

TEST(StringUtilTest, QuotedItemsPreserveSpacesAndDelimiters) {
  constexpr std::string_view kInput = R"(""," x ","x,y","x""y")";
  duckdb::idx_t pos = 0;
  std::string item;
  for (const auto* expected : {"", " x ", "x,y", "x\"y"}) {
    ASSERT_TRUE(StringUtil::TryParseQuotedString(kInput, pos, item));
    EXPECT_EQ(item, expected);
    if (pos < kInput.size()) {
      EXPECT_EQ(kInput[pos++], ',');
    }
  }
  EXPECT_EQ(pos, kInput.size());
  for (const auto* invalid :
       {"", " ", "x", "abc\"def", "\"", "\"x", "\"x ", "\",", "\"x,"}) {
    pos = 0;
    item = "unchanged";
    EXPECT_FALSE(StringUtil::TryParseQuotedString(invalid, pos, item));
    EXPECT_EQ(pos, 0);
    EXPECT_EQ(item, "unchanged");
  }
}

TEST(StringUtilTest, TrimmingPreservesTrailingUtf8) {
  for (std::string value : {"abcé", "abcé   "}) {
    StringUtil::RTrim(value, " ");
    EXPECT_EQ(value, "abcé");
  }
  for (std::string path : {"/tmp/café", "/tmp/café///"}) {
    StringUtil::RTrim(path, "/");
    EXPECT_EQ(path, "/tmp/café");
  }
}

TEST(StringUtilTest, FileNameAndParentPath) {
  EXPECT_EQ(StringUtil::GetFileName("/usr/bin/"), "bin");
  EXPECT_EQ(StringUtil::GetFileName("foo.txt"), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName("tmp/foo.txt"), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName("tmp\\foo.txt"), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName("/tmp/foo.txt"), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName("\\tmp\\foo.txt"), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName("foo.txt/."), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName("foo.txt/./"), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName("foo.txt/.//"), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName("foo.txt\\."), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName("foo.txt\\.\\"), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName("foo.txt\\.\\\\"), "foo.txt");
  EXPECT_EQ(StringUtil::GetFileName(".."), "..");
  EXPECT_EQ(StringUtil::GetFileName("/"), "");
  EXPECT_EQ(StringUtil::GetFilePath("/usr/local/bin/test.cpp"),
            "/usr/local/bin");
  EXPECT_EQ(StringUtil::GetFilePath("\\usr\\local\\bin\\test.cpp"),
            "\\usr\\local\\bin");
  EXPECT_EQ(StringUtil::GetFilePath("tmp/test.txt"), "tmp");
  EXPECT_EQ(StringUtil::GetFilePath("tmp\\test.txt"), "tmp");
  EXPECT_EQ(StringUtil::GetFilePath("/tmp/test.txt"), "/tmp");
  EXPECT_EQ(StringUtil::GetFilePath("\\tmp\\test.txt"), "\\tmp");
  EXPECT_EQ(StringUtil::GetFilePath("/tmp/test.txt/"), "/tmp");
  EXPECT_EQ(StringUtil::GetFilePath("\\tmp\\test.txt\\"), "\\tmp");
  EXPECT_EQ(StringUtil::GetFilePath("/tmp//test.txt"), "/tmp");
  EXPECT_EQ(StringUtil::GetFilePath("\\tmp\\\\test.txt"), "\\tmp");
}

TEST(StringUtilTest, ParseNestedJsonValues) {
  const auto geo = StringUtil::ParseJSONMap(
    R"geo({"crs":{"$schema":"https://proj.org/schemas/v0.7/projjson.schema.json","type":"GeographicCRS","name":"WGS 84","datum_ensemble":{"name":"World Geodetic System 1984 ensemble","members":[{"name":"World Geodetic System 1984 (Transit)","id":{"authority":"EPSG","code":1166}},{"name":"World Geodetic System 1984 (G730)","id":{"authority":"EPSG","code":1152}},{"name":"World Geodetic System 1984 (G873)","id":{"authority":"EPSG","code":1153}},{"name":"World Geodetic System 1984 (G1150)","id":{"authority":"EPSG","code":1154}},{"name":"World Geodetic System 1984 (G1674)","id":{"authority":"EPSG","code":1155}},{"name":"World Geodetic System 1984 (G1762)","id":{"authority":"EPSG","code":1156}},{"name":"World Geodetic System 1984 (G2139)","id":{"authority":"EPSG","code":1309}},{"name":"World Geodetic System 1984 (G2296)","id":{"authority":"EPSG","code":1383}}],"ellipsoid":{"name":"WGS 84","semi_major_axis":6378137,"inverse_flattening":298.257223563},"accuracy":"2.0","id":{"authority":"EPSG","code":6326}},"coordinate_system":{"subtype":"ellipsoidal","axis":[{"name":"Geodetic latitude","abbreviation":"Lat","direction":"north","unit":"degree"},{"name":"Geodetic longitude","abbreviation":"Lon","direction":"east","unit":"degree"}]},"scope":"Horizontal component of 3D system.","area":"World.","bbox":{"south_latitude":-90,"west_longitude":-180,"north_latitude":90,"east_longitude":180},"id":{"authority":"EPSG","code":4326}},"crs_type":"projjson"})geo");
  EXPECT_EQ(geo.at("crs_type"), "projjson");
  const auto crs = StringUtil::ParseJSONMap(geo.at("crs"));
  EXPECT_EQ(crs.at("name"), "WGS 84");
  const auto values = StringUtil::ParseJSONMap(
    R"({"int":42,"signed_int":-42,"real":1.5,"null_val":null,"arr":[1,2,3],"obj":{"str_val":"val"},"empty_arr":[],"bool_t":true,"bool_f":false})");
  EXPECT_EQ(values.at("int"), "42");
  EXPECT_EQ(values.at("signed_int"), "-42");
  EXPECT_EQ(values.at("real"), "1.500000");
  EXPECT_EQ(values.at("null_val"), "null");
  EXPECT_EQ(values.at("arr"), "[1,2,3]");
  EXPECT_EQ(values.at("obj"), R"({"str_val":"val"})");
  EXPECT_EQ(values.at("empty_arr"), "[]");
  EXPECT_EQ(values.at("bool_t"), "true");
  EXPECT_EQ(values.at("bool_f"), "false");
}

TEST(StringUtilTest, JsonReplacesEachMaximalInvalidUtf8Subpart) {
  auto json_map = StringUtil::ParseJSONMap(
    "{\"message\": \"bad \xE9\x80 bytes \x80\x80\x80 end\", "
    "\"code\": 18446744073709551616}");
  EXPECT_TRUE(
    json_map["message"] ==
    "bad \xEF\xBF\xBD bytes \xEF\xBF\xBD\xEF\xBF\xBD\xEF\xBF\xBD end");
  EXPECT_TRUE(json_map["code"] == "18446744073709551616.000000");

  EXPECT_THROW(StringUtil::ParseJSONMap("{\"message\": \"cut \xE9"),
               duckdb::SerializationException);
  EXPECT_TRUE(
    StringUtil::ParseJSONMap("{\"message\": \"cut \xE9", true).empty());
}

TEST(StringUtilTest, CaseInsensitiveHashPreservesHighBytes) {
  const char high_byte = static_cast<char>(0xC3);
  EXPECT_EQ(StringUtil::CIHash(&high_byte, 1), StringUtil::CIHash("\xC3"));
  EXPECT_EQ(StringUtil::CIHash("Caf\xC3\xA9"),
            StringUtil::CIHash("CAF\xC3\xA9"));
  EXPECT_NE(StringUtil::CIHash("Caf\xC3\xA9"),
            StringUtil::CIHash("Caf\xC3\x89"));
  EXPECT_EQ(StringUtil::CIHash("hello"), StringUtil::CIHash("HeLLo"));
}

}  // namespace
