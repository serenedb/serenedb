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

#include <cstdint>
#include <initializer_list>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/tokenizers/keyword.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/writer.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/string/string.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/storage/store_version.hpp"
#include "tests/iresearch/hook_file_system.hpp"
#include "tests/iresearch/insert_field.hpp"
#include "tests/server/storage/test_utils.hpp"

namespace sdb::test {
namespace {

TEST(StoreVersionPatches, PruningRetainsNewerChangesAndOldSnapshots) {
  search::PatchHistory history;
  const auto add = [&](uint32_t doc) {
    irs::DocumentMaskBuilder rows;
    rows.Add(doc);
    history.Add(
      doc, std::make_shared<const irs::DocumentMask>(std::move(rows).Finish()));
  };
  for (uint32_t i = 1; i <= 13; ++i) {
    add(i);
  }
  const auto earlier = history;
  const auto verify = [](const search::PatchHistory& patches, uint32_t first,
                         uint32_t last) {
    EXPECT_FALSE(patches.Settled(first - 1));
    EXPECT_TRUE(patches.Settled(first));
    patches.VisitAfter(0, [&](const search::PatchedRows& patch) {
      EXPECT_EQ(patch.tick, last);
      EXPECT_TRUE(patch.Rows()->Contains(last));
      --last;
      return true;
    });
    EXPECT_EQ(last, first - 1);
  };
  history.ForgetSettled(3);
  verify(history, 4, 13);
  for (uint32_t i = 14; i <= 32; ++i) {
    add(i);
    history.ForgetSettled(i - 10);
    verify(history, i - 9, i);
  }
  history.ForgetSettled(32);
  EXPECT_FALSE(history.Settled(32));
  verify(earlier, 1, 13);
}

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

void CommitNames(const tests::IndexDir& dir,
                 std::initializer_list<std::string_view> names) {
  auto session = dir.Session();
  for (const auto name : names) {
    auto doc = session.Insert();
    ASSERT_TRUE(
      tests::InsertField(doc, KeywordField{.id = kName, .value = name}));
    auto& column =
      doc.Columns()->OpenColumn(kName, duckdb::LogicalType::VARCHAR);
    duckdb::Vector value{duckdb::LogicalType::VARCHAR, 1};
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(value)[0] =
      duckdb::StringVector::AddString(value, name.data(), name.size());
    duckdb::FlatVector::ValidityMutable(value).SetAllValid(1);
    column.Append(doc.DocId(), value, 1);
  }
  dir.Commit(session);
}

TEST(StoreVersionStatsTest, TermRangesSpanSegments) {
  constexpr irs::field_id kBoth = 7;
  constexpr irs::field_id kFirst = 8;
  constexpr irs::field_id kAbsent = 9;
  constexpr auto kFeatures = irs::IndexFeatures::Freq | irs::IndexFeatures::Pos;
  tests::IndexDir dir{MemoryRoot("term_ranges")};
  const auto add = [&](irs::SegmentSession& session, std::string_view both,
                       std::string_view first) {
    auto doc = session.Insert();
    ASSERT_TRUE(tests::InsertField(
      doc, KeywordField{.id = kBoth, .value = both, .features = kFeatures}));
    if (!first.empty()) {
      ASSERT_TRUE(tests::InsertField(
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
  tests::IndexDir dir{MemoryRoot("stats_on_first_use")};
  CommitNames(dir, {"B", "D"});
  CommitNames(dir, {"A", "A"});
  ASSERT_EQ(2, dir.Read().size());

  tests::OpenedFiles fs{dir.Fs()};
  const auto reader = dir.Over(fs).Reopen().Read();
  std::set<std::string> files;
  for (const auto& segment : reader) {
    files.merge(tests::FilesOf(segment, segment.Base().Files().kinds));
  }
  EXPECT_EQ(std::set<std::string>{}, fs.Take());
  const auto version = VersionOf(reader);
  EXPECT_EQ(4, version->Docs());
  EXPECT_EQ(std::set<std::string>{}, fs.Take());

  ASSERT_NE(nullptr, version->ColumnStats(kName));
  EXPECT_EQ(files, fs.Take());

  const auto* terms = version->TermRange(kName, irs::StringLayout::kStrings);
  ASSERT_NE(nullptr, terms);
  EXPECT_EQ(irs::ViewCast<char>(terms->min), "A");
  EXPECT_EQ(irs::ViewCast<char>(terms->max), "D");
  EXPECT_EQ(4, terms->docs);
  EXPECT_EQ(std::set<std::string>{}, fs.Take());
}

TEST(StoreVersionStatsTest, BuildsNoStatsFromUnopenedSegments) {
  tests::IndexDir dir{MemoryRoot("stats_unopened")};
  CommitNames(dir, {"B", "D"});
  CommitNames(dir, {"A", "A"});

  tests::OpenedFiles fs{dir.Fs()};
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

  segments[1].segment->Reader();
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

TEST(StoreVersionStatsTest, KeepsTermRangesWhenOnlyRowsAreDeleted) {
  tests::IndexDir dir{MemoryRoot("stats_deleted_rows")};
  CommitNames(dir, {"B", "D"});
  CommitNames(dir, {"A", "C"});
  CommitNames(dir, {"E"});
  const auto reader = dir.Read();
  const auto written = reader.Written();
  std::vector<irs::WrittenSegment> segments{written.begin(), written.end()};
  ASSERT_EQ(3, segments.size());
  const auto check = [](const search::StoreVersion& version,
                        std::string_view min, std::string_view max,
                        uint64_t docs) {
    const auto* terms = version.TermRange(kName, irs::StringLayout::kStrings);
    ASSERT_NE(nullptr, terms);
    EXPECT_EQ(irs::ViewCast<char>(terms->min), min);
    EXPECT_EQ(irs::ViewCast<char>(terms->max), max);
    EXPECT_EQ(docs, terms->docs);
  };

  const auto base = VersionOf(std::span{segments}.first(2));
  check(*base, "A", "D", 4);

  irs::DocumentMaskBuilder mask;
  mask.Add(irs::doc_limits::kMin);
  segments[1].deleted =
    std::make_shared<const irs::DocumentMask>(std::move(mask).Finish());
  const auto deleted = VersionOf(std::span{segments}.first(2), base.get());
  EXPECT_EQ(3, deleted->LiveDocs());
  check(*deleted, "A", "D", 4);
  EXPECT_EQ(base->TermRange(kName, irs::StringLayout::kStrings),
            deleted->TermRange(kName, irs::StringLayout::kStrings));

  check(*VersionOf(segments, deleted.get()), "A", "E", 5);
  check(*VersionOf(std::span{segments}.first(1), deleted.get()), "B", "D", 2);
  check(*deleted, "A", "D", 4);
}

}  // namespace
}  // namespace sdb::test
