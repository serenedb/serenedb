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

#include <magic_enum/magic_enum.hpp>
#include <string_view>
#include <utility>
#include <vector>

#include "server/formats/arrow/format.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using duckdb::ArrowFormat;
using duckdb::ArrowFormatKind;

}  // namespace

TEST(ArrowFormatTest, FormatsWithoutParameters) {
  using enum ArrowFormatKind;
  constexpr std::pair<std::string_view, ArrowFormatKind> kFormats[] = {
    {"n", Null},
    {"b", Bool},
    {"c", Int8},
    {"C", UInt8},
    {"s", Int16},
    {"S", UInt16},
    {"i", Int32},
    {"I", UInt32},
    {"l", Int64},
    {"L", UInt64},
    {"e", Half},
    {"f", Float},
    {"g", Double},
    {"z", Binary},
    {"Z", LargeBinary},
    {"vz", BinaryView},
    {"u", Utf8},
    {"U", LargeUtf8},
    {"vu", Utf8View},
    {"+l", List},
    {"+L", LargeList},
    {"+vl", ListView},
    {"+vL", LargeListView},
    {"+s", Struct},
    {"+m", Map},
    {"+r", RunEnd},
  };
  for (const auto& [text, kind] : kFormats) {
    SCOPED_TRACE(text);
    const auto format = ArrowFormat::Parse(text);
    ASSERT_TRUE(format);
    EXPECT_EQ(kind, format->kind);
  }
}

TEST(ArrowFormatTest, IntegersKnowTheirSign) {
  for (const auto kind : magic_enum::enum_values<ArrowFormatKind>()) {
    SCOPED_TRACE(magic_enum::enum_name(kind));
    const auto name = magic_enum::enum_name(kind);
    EXPECT_EQ((name.starts_with("Int") && name != "Interval") ||
                name.starts_with("UInt"),
              duckdb::IsInteger(kind));
    EXPECT_EQ(name.starts_with("UInt"), duckdb::IsUnsigned(kind));
  }
}

TEST(ArrowFormatTest, ParametersAreRead) {
  auto format = ArrowFormat::Parse("d:38,10");
  ASSERT_TRUE(format);
  EXPECT_EQ(ArrowFormatKind::Decimal, format->kind);
  EXPECT_EQ(38, format->size);
  EXPECT_EQ(10, format->scale);
  EXPECT_EQ(128, format->bits);
  format = ArrowFormat::Parse("d:9,2,32");
  ASSERT_TRUE(format);
  EXPECT_EQ(32, format->bits);
  format = ArrowFormat::Parse("w:16");
  ASSERT_TRUE(format);
  EXPECT_EQ(ArrowFormatKind::FixedBinary, format->kind);
  EXPECT_EQ(16, format->size);
  format = ArrowFormat::Parse("+w:3");
  ASSERT_TRUE(format);
  EXPECT_EQ(ArrowFormatKind::FixedList, format->kind);
  EXPECT_EQ(3, format->size);
  format = ArrowFormat::Parse("tsu:Europe/Berlin");
  ASSERT_TRUE(format);
  EXPECT_EQ(ArrowFormatKind::Timestamp, format->kind);
  EXPECT_EQ('u', format->unit);
  EXPECT_EQ("Europe/Berlin", format->zone);
  format = ArrowFormat::Parse("tsn:");
  ASSERT_TRUE(format);
  EXPECT_TRUE(format->zone.empty());
  format = ArrowFormat::Parse("+ud:0,5,127");
  ASSERT_TRUE(format);
  EXPECT_EQ(ArrowFormatKind::DenseUnion, format->kind);
  EXPECT_EQ((std::vector<int8_t>{0, 5, 127}), format->type_ids);
  format = ArrowFormat::Parse("+us:");
  ASSERT_TRUE(format);
  EXPECT_EQ(ArrowFormatKind::SparseUnion, format->kind);
  EXPECT_TRUE(format->type_ids.empty());
}

TEST(ArrowFormatTest, EveryUnitHasItsLetter) {
  const std::pair<std::string_view, ArrowFormatKind> units[] = {
    {"tdD", ArrowFormatKind::Date},     {"tdm", ArrowFormatKind::Date},
    {"tts", ArrowFormatKind::Time},     {"ttn", ArrowFormatKind::Time},
    {"tDs", ArrowFormatKind::Duration}, {"tDu", ArrowFormatKind::Duration},
    {"tiM", ArrowFormatKind::Interval}, {"tiD", ArrowFormatKind::Interval},
    {"tin", ArrowFormatKind::Interval},
  };
  for (const auto& [text, kind] : units) {
    SCOPED_TRACE(text);
    const auto format = ArrowFormat::Parse(text);
    ASSERT_TRUE(format);
    EXPECT_EQ(kind, format->kind);
    EXPECT_EQ(text[2], format->unit);
  }
}

TEST(ArrowFormatTest, MalformedFormatsAreRefused) {
  for (const auto text :
       {"",      "x",        "t",           "tt",    "ttx",     "ttss",
        "tdu",   "tix",      "tsx:",        "d",     "d:",      "d:10",
        "d:10,", "d:10,2,7", "d:10,2,64,1", "d:a,2", "d:10,-2", "w",
        "w:",    "w:x",      "w:16x",       "w:-1",  "+",       "+w",
        "+w:",   "+w:3,",    "+u",          "+ux:",  "+us",     "+us:128",
        "+us:a", "+x",       "vx",          "+v"}) {
    SCOPED_TRACE(text);
    EXPECT_FALSE(ArrowFormat::Parse(text));
  }
}
