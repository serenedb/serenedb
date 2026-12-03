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

#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <initializer_list>
#include <iresearch/analysis/keyword_tokenizer.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/index/segment_writer.hpp>
#include <iresearch/utils/string.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <set>
#include <string>
#include <string_view>

#include "hook_file_system.hpp"
#include "insert_field.hpp"
#include "search/store_version.h"
#include "search_test_utils.h"

namespace sdb::test {
namespace {

constexpr irs::field_id kName = 1;

struct KeywordField {
  irs::field_id Id() const noexcept { return id; }
  irs::IndexFeatures GetIndexFeatures() const noexcept { return features; }
  irs::analysis::Tokenizer& GetTokens() const noexcept { return tokenizer; }
  std::string_view Value() const noexcept { return value; }

  irs::field_id id;
  std::string_view value;
  irs::IndexFeatures features = irs::IndexFeatures::None;
  mutable irs::KeywordTokenizer tokenizer;
};

void CommitNames(const ::tests::IndexDir& dir,
                 std::initializer_list<std::string_view> names) {
  auto session = dir.Session();
  for (const auto name : names) {
    auto doc = session.Insert();
    ASSERT_TRUE(
      ::tests::InsertField(doc, KeywordField{.id = kName, .value = name}));
    auto& column =
      doc.Columns()->OpenColumn(kName, duckdb::LogicalType::VARCHAR);
    duckdb::Vector value{duckdb::LogicalType::VARCHAR, 1};
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(value)[0] =
      duckdb::StringVector::AddString(value, name.data(), name.size());
    duckdb::FlatVector::ValidityMutable(value).SetAllValid(1);
    column.Append(doc.DocId() - irs::doc_limits::min(), value, 1);
  }
  dir.Commit(session);
}

TEST(StoreVersionStatsTest, TermRangesSpanSegments) {
  constexpr irs::field_id kBoth = 7;
  constexpr irs::field_id kFirst = 8;
  constexpr irs::field_id kAbsent = 9;
  constexpr auto kFeatures = irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
  ::tests::IndexDir dir{EngineDb(), MemoryRoot("term_ranges")};
  const auto add = [&](irs::SegmentSession& session, std::string_view both,
                       std::string_view first) {
    auto doc = session.Insert();
    ASSERT_TRUE(::tests::InsertField(
      doc, KeywordField{.id = kBoth, .value = both, .features = kFeatures}));
    if (!first.empty()) {
      ASSERT_TRUE(::tests::InsertField(
        doc,
        KeywordField{.id = kFirst, .value = first, .features = kFeatures}));
    }
  };
  {
    auto session = dir.Session();
    add(session, "m", "x");
    add(session, "b", "");
    dir.Commit(session);
  }
  {
    auto session = dir.Session();
    add(session, "a", "");
    add(session, "c", "");
    dir.Commit(session);
  }

  const auto reader = dir.Read();
  ASSERT_EQ(2, reader.size());
  const auto version = VersionOf(reader);
  const auto* both = version->TermRange(kBoth, irs::StringLayout::kStrings);
  ASSERT_TRUE(both);
  EXPECT_EQ(irs::ViewCast<char>(both->min), "a");
  EXPECT_EQ(irs::ViewCast<char>(both->max), "m");
  EXPECT_EQ(both->docs, 4);
  const auto* first = version->TermRange(kFirst, irs::StringLayout::kStrings);
  ASSERT_TRUE(first);
  EXPECT_EQ(irs::ViewCast<char>(first->min), "x");
  EXPECT_EQ(irs::ViewCast<char>(first->max), "x");
  EXPECT_EQ(first->docs, 1);
  EXPECT_FALSE(version->TermRange(kAbsent, irs::StringLayout::kStrings));
  EXPECT_FALSE(version->TermRange(kBoth, irs::StringLayout::kNulls));
}

TEST(StoreVersionStatsTest, LoadsStatsOnFirstUse) {
  ::tests::IndexDir dir{EngineDb(), MemoryRoot("stats_on_first_use")};
  CommitNames(dir, {"B", "D"});
  CommitNames(dir, {"A", "A"});
  ASSERT_EQ(2, dir.Read().size());

  ::tests::OpenedFiles fs{dir.Fs()};
  const auto reader = dir.Over(fs).Reopen().Read();
  std::set<std::string> segments;
  std::set<std::string> columns;
  std::set<std::string> indexes;
  for (const auto& segment : reader) {
    segments.merge(::tests::FilesOf(segment, irs::kSegFile));
    columns.merge(::tests::FilesOf(segment, irs::kColFile));
    indexes.merge(::tests::FilesOf(
      segment, static_cast<uint8_t>(segment.Base().Files().kinds &
                                    ~(irs::kColFile | irs::kSegFile))));
  }
  EXPECT_EQ(segments, fs.Take());
  const auto version = VersionOf(reader);
  EXPECT_EQ(4, version->Docs());
  EXPECT_EQ(std::set<std::string>{}, fs.Take());

  ASSERT_NE(nullptr, version->ColumnStats(kName));
  EXPECT_EQ(columns, fs.Take());

  const auto* terms = version->TermRange(kName, irs::StringLayout::kStrings);
  ASSERT_NE(nullptr, terms);
  EXPECT_EQ(irs::ViewCast<char>(terms->min), "A");
  EXPECT_EQ(irs::ViewCast<char>(terms->max), "D");
  EXPECT_EQ(4, terms->docs);
  EXPECT_EQ(indexes, fs.Take());
}

TEST(StoreVersionStatsTest, BuildsNoStatsFromUnopenedSegments) {
  ::tests::IndexDir dir{EngineDb(), MemoryRoot("stats_unopened")};
  CommitNames(dir, {"B", "D"});
  CommitNames(dir, {"A", "A"});

  ::tests::OpenedFiles fs{dir.Fs()};
  const auto reader = dir.Over(fs).Reopen().Read();
  ASSERT_EQ(2, reader.size());
  const auto segments = reader.Written();

  const auto base = VersionOf(segments.first(1));
  ASSERT_NE(nullptr, base->ColumnStats(kName));
  ASSERT_NE(nullptr, base->TermRange(kName, irs::StringLayout::kStrings));
  fs.Take();

  const auto next = VersionOf(segments, base.get());
  EXPECT_EQ(std::set<std::string>{}, fs.Take());
  const auto* terms = next->TermRange(kName, irs::StringLayout::kStrings);
  ASSERT_NE(nullptr, terms);
  EXPECT_EQ(irs::ViewCast<char>(terms->min), "A");
  EXPECT_EQ(4, terms->docs);

  segments[1].segment->Columns();
  segments[1].segment->Index();
  fs.Take();
  const auto opened = VersionOf(segments, base.get());
  EXPECT_EQ(std::set<std::string>{}, fs.Take());
  const auto* updated = opened->TermRange(kName, irs::StringLayout::kStrings);
  ASSERT_NE(nullptr, updated);
  EXPECT_EQ(irs::ViewCast<char>(updated->min), "A");
  EXPECT_EQ(irs::ViewCast<char>(updated->max), "D");
  EXPECT_EQ(4, updated->docs);
  EXPECT_EQ(std::set<std::string>{}, fs.Take());
}

}  // namespace
}  // namespace sdb::test
