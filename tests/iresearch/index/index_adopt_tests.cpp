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

#include <absl/algorithm/container.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment_session.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "index/doc_generator.hpp"
#include "index/index_tests.hpp"
#include "index_dir.hpp"
#include "tests_shared.hpp"

namespace {

class IndexAdoptTest : public TestBase {
 protected:
  void SetUp() override {
    TestBase::SetUp();
    _path = test_dir() / "adopt";
    std::filesystem::create_directories(_path);
    _dir.emplace(irs::DuckDBEngine::Instance().instance(), _path.string());
  }

  void TearDown() override {
    _dir.reset();
    TestBase::TearDown();
    std::filesystem::remove_all(_path);
  }

  irs::SegmentSession Session(uint32_t segment_docs_max = 0) const {
    tests::IndexOptions options;
    if (segment_docs_max != 0) {
      options.limits.docs = segment_docs_max;
    }
    return _dir->Session(options);
  }

  static constexpr irs::field_id kNameFieldId = tests::FieldIdFor("name");

  // field.id has to be set: StringField's ctor leaves it invalid and the writer
  // indexes by field id, so a removal by name would match nothing.
  static bool InsertDoc(irs::SegmentSession& trx, std::string_view value) {
    tests::StringField field{"name", value};
    field.id = kNameFieldId;
    return tests::InsertFields(trx.Insert(), &field, &field + 1);
  }

  bool Exists(std::string_view name) const { return _dir->Has(name); }

  static std::vector<std::string> FilesOf(
    std::span<const irs::WrittenSegment> flushed) {
    std::vector<std::string> out;
    for (const auto& written : flushed) {
      for (const auto& name :
           irs::SegmentFileNames(written.segment->Files(), TestAccount())) {
        out.emplace_back(name.AsView());
      }
    }
    return out;
  }

  std::vector<uint64_t> CommittedIds() const {
    std::vector<uint64_t> out;
    for (const auto& segment : _dir->Read()) {
      out.push_back(segment.Id());
    }
    std::ranges::sort(out);
    return out;
  }

  std::filesystem::path _path;
  std::optional<tests::IndexDir> _dir;
};

TEST_F(IndexAdoptTest, FlushReportsEveryFlushedSegment) {
  auto trx = Session(/*segment_docs_max=*/1);
  for (size_t i = 0; i < 3; ++i) {
    ASSERT_TRUE(InsertDoc(trx, "value" + std::to_string(i)));
  }

  const auto flushed = trx.Flush(true);
  // 3 docs at 1 doc per segment: two auto-flushes during Insert, plus the tail.
  ASSERT_EQ(3, flushed.size());
  size_t docs = 0;
  for (const auto& [segment, deleted] : flushed) {
    EXPECT_NE(0, segment->Id());
    EXPECT_NE(0, segment->Files().kinds);
    docs += segment->Docs();
    for (const auto& file :
         irs::SegmentFileNames(segment->Files(), TestAccount())) {
      EXPECT_TRUE(Exists(file.AsView()))
        << file.AsView() << " reported but absent";
    }
  }
  EXPECT_EQ(3, docs);
  trx.Abort();
}

// Eligibility, not promptness: reclaiming is the host's background cleanup, but
// a file still holding a ref is invisible to it.
TEST_F(IndexAdoptTest, AbortLeavesFlushedFilesUnreferenced) {
  std::vector<std::string> files;
  {
    auto trx = Session();
    ASSERT_TRUE(InsertDoc(trx, "rolled back"));
    files = FilesOf(trx.Flush(true));
    trx.Abort();
  }
  ASSERT_FALSE(files.empty());

  _dir->RemoveReleased();
  for (const auto& file : files) {
    EXPECT_FALSE(Exists(file)) << file << " is still pinned after Abort";
  }
}

// --- segment homogeneity ---------------------------------------------------

namespace {

// Two of these compare equal by content and differ only by address, which is
// the whole point of the test below.
class FixedFieldOptions final : public irs::IndexFieldOptions {
 public:
  irs::ColumnOptions GetColumnOptions(irs::field_id) const final { return {}; }
  irs::field_id GetNormColumnId(irs::field_id) const final {
    return irs::field_limits::invalid();
  }
};

}  // namespace

// A segment must never hold documents written under two different field
// configs. The search-table index backfill decides *which segments still lack a
// term field* by asking each segment what fields it carries
// (SegmentView::FieldIds), and that answer is only sound if a segment is
// homogeneous: a half-indexed segment would report the field present while
// missing postings for the documents written before the config changed, which
// is a silently partial index.
//
// What enforces it is the options gate in SegmentSession::Insert, via
// CompatibleFieldOptions -> IndexFieldOptions::EqualOptions, whose default is
// pointer identity. So a freshly allocated config forces a cut, even in the
// middle of one transaction.
//
// IF THIS TEST FAILS, you have most likely given EqualOptions content-based
// semantics. That is defensible on its own terms: IndexFieldOptions models only
// *encodings* -- compression, IVF, hyperloglog, norms -- and says nothing about
// which fields are term-indexed, so two configs that differ only in their term
// fields legitimately compare equal. The fix is NOT to relax this test. Give
// sdb::search::MergedFieldOptions a monotonic config generation and override
// EqualOptions to compare that, so "equal options" keeps implying "same config"
// for the property the backfill depends on.
TEST_F(IndexAdoptTest, ADifferentFieldConfigCutsANewSegment) {
  const auto first = std::make_shared<const FixedFieldOptions>();
  const auto second = std::make_shared<const FixedFieldOptions>();

  auto trx = Session();
  trx.SetFieldOptions(first);
  ASSERT_TRUE(InsertDoc(trx, "under_first"));
  trx.SetFieldOptions(second);
  ASSERT_TRUE(InsertDoc(trx, "under_second"));
  _dir->Commit(trx);

  EXPECT_EQ(2, CommittedIds().size())
    << "docs written under two configs shared one segment, so a segment's "
       "field list no longer describes every doc in it";
  EXPECT_EQ(2, _dir->Read().LiveDocs());
}

// The companion: the discriminator really is the config, not merely "two
// inserts". Reusing one config keeps them in a single segment, so the cut above
// is attributable to the options change.
TEST_F(IndexAdoptTest, TheSameFieldConfigKeepsOneSegment) {
  const auto options = std::make_shared<const FixedFieldOptions>();

  auto trx = Session();
  trx.SetFieldOptions(options);
  ASSERT_TRUE(InsertDoc(trx, "one"));
  trx.SetFieldOptions(options);
  ASSERT_TRUE(InsertDoc(trx, "two"));
  _dir->Commit(trx);

  EXPECT_EQ(1, CommittedIds().size());
  EXPECT_EQ(2, _dir->Read().LiveDocs());
}

// --- segment id as a config boundary ---------------------------------------

namespace {

// Distinguishable from FixedFieldOptions only by address, as there.
class SecondFieldOptions final : public irs::IndexFieldOptions {
 public:
  irs::ColumnOptions GetColumnOptions(irs::field_id) const final { return {}; }
  irs::field_id GetNormColumnId(irs::field_id) const final {
    return irs::field_limits::invalid();
  }
};

}  // namespace

// PROTOTYPE for search-table index-build detection.
//
// The build needs to know which segments were written before its new field
// config, and a segment's field list cannot answer that: merges union field
// sets, and a segment can lack a field merely because none of its documents had
// a value. The segment id counter can, because it is allocated when a segment
// is *acquired* rather than when it becomes visible.
//
// The case that matters is a transaction straddling the publish: it holds an
// uncommitted segment written under the old config -- invisible to every reader
// -- and then cuts a second one under the new config. This pins that the two
// land either side of the boundary read at publish time, so the old one is
// classifiable as stale before anyone can observe it.
TEST_F(IndexAdoptTest, SegmentIdSeparatesConfigsAcrossAStraddlingWrite) {
  static constexpr irs::field_id kExtraFieldId = tests::FieldIdFor("extra");
  const auto before_config = std::make_shared<const FixedFieldOptions>();
  const auto after_config = std::make_shared<const SecondFieldOptions>();

  auto trx = Session();
  trx.SetFieldOptions(before_config);
  ASSERT_TRUE(InsertDoc(trx, "under_old_config"));

  // The publish point. The segment above is already allocated but uncommitted,
  // so it is below the boundary while being invisible to any reader.
  const auto boundary = _dir->SegmentIds().load();
  ASSERT_GT(boundary, 0);
  ASSERT_EQ(0, _dir->Read().LiveDocs())
    << "the straddler's first segment must still be invisible here";

  trx.SetFieldOptions(after_config);
  {
    tests::StringField name{"name", "under_new_config"};
    name.id = kNameFieldId;
    tests::StringField extra{"extra", "term"};
    extra.id = kExtraFieldId;
    auto doc = trx.Insert();
    ASSERT_TRUE(tests::InsertFields(doc, &name, &name + 1));
    ASSERT_TRUE(tests::InsertFields(doc, &extra, &extra + 1));
  }
  _dir->Commit(trx);

  auto reader = _dir->Read();
  ASSERT_EQ(2, reader.size()) << "the config change must have cut a segment";
  ASSERT_EQ(2, reader.LiveDocs());

  size_t stale = 0;
  size_t fresh = 0;
  for (const auto& segment : reader) {
    const auto id = segment.Id();
    const bool has_extra = segment.Field(kExtraFieldId) != nullptr;
    if (id <= boundary) {
      ++stale;
      EXPECT_FALSE(has_extra)
        << "a segment at or below the boundary carried the new config's field";
    } else {
      ++fresh;
      EXPECT_TRUE(has_extra)
        << "a segment above the boundary is missing the new config's field";
    }
  }
  EXPECT_EQ(1, stale);
  EXPECT_EQ(1, fresh);
}

// The other half of the boundary's contract, and the reason a build has to keep
// compaction off the segments below it: a merge's output takes a FRESH id
// (FileName(NextSegmentId())), so merging stale segments produces one that
// classifies as fresh while carrying documents that were never indexed for the
// new field. Detection alone cannot recover from that -- hence a floor, not
// just a per-segment reservation.
TEST_F(IndexAdoptTest, MergingStaleSegmentsProducesAFreshId) {
  for (const auto* value : {"a", "b"}) {
    auto trx = Session();
    ASSERT_TRUE(InsertDoc(trx, value));
    _dir->Commit(trx);
  }

  const auto boundary = _dir->SegmentIds().load();
  for (const auto& segment : _dir->Read()) {
    ASSERT_LE(segment.Id(), boundary);
  }

  static const auto kFullMerge = irs::index_utils::MakePolicy(
    irs::index_utils::CompactionCount{std::numeric_limits<size_t>::max()});
  _dir->Merge(kFullMerge);

  auto reader = _dir->Read();
  ASSERT_EQ(1, reader.size());
  EXPECT_GT(reader[0].Id(), boundary)
    << "if a merge kept an input's id, stale segments could be consolidated "
       "during a build and still classify correctly";
}

}  // namespace
