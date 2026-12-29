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
#include <absl/functional/function_ref.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/index/docs_mask/doc_removal.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/index/index_test.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

constexpr uint32_t kSegments = 8;

struct IndexOfSegments {
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  tests::Reader reader = [this] {
    auto writer = dir.Session();
    for (uint32_t segment = 0; segment != kSegments; ++segment) {
      tests::StringField field{"name", "doc"};
      field.id = tests::FieldIdFor("name");
      auto& trx = writer;
      EXPECT_TRUE(tests::InsertFields(trx.Insert(), &field, &field + 1));
      dir.Commit(writer);
    }
    return dir.Read();
  }();
};

std::unique_ptr<IndexOfSegments> gSegments;

const tests::Reader& Segments() { return gSegments->reader; }

class SegmentsTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    gSegments = std::make_unique<IndexOfSegments>();
  }
  static void TearDownTestSuite() { gSegments.reset(); }
};

class DocRemovalTest : public SegmentsTest {};
class DocRemovalBuilderTest : public SegmentsTest {};

uint64_t IdOf(uint32_t index) { return Segments()[index].Id(); }

std::vector<uint64_t> IdsOf(std::initializer_list<uint32_t> indexes) {
  std::vector<uint64_t> ids;
  for (const auto index : indexes) {
    ids.emplace_back(IdOf(index));
  }
  return ids;
}

std::vector<uint64_t> SegmentsOf(
  const std::shared_ptr<const irs::DocRemoval>& removal) {
  std::vector<uint64_t> segments;
  for (const auto& group : removal->groups) {
    segments.emplace_back(group.segment);
  }
  return segments;
}

struct Row {
  uint32_t segment;
  irs::doc_id_t doc;
};

std::shared_ptr<const irs::DocRemoval> Build(std::span<const Row> rows) {
  irs::DocRemovalBuilder builder;
  for (const auto& row : rows) {
    builder.Add(row.segment, row.doc);
  }
  return std::move(builder).Finish(Segments());
}

std::vector<irs::doc_id_t> DocsOf(const irs::DocumentMask* docs) {
  std::vector<irs::doc_id_t> out;
  if (docs) {
    out.resize(docs->Count());
    irs::DocumentMask::Cursor cursor{*docs};
    EXPECT_EQ(out.size(), cursor.Read(out));
  }
  return out;
}

std::shared_ptr<const irs::DocumentMask> MaskOf(
  std::initializer_list<irs::doc_id_t> docs) {
  irs::DocumentMaskBuilder builder;
  for (const auto doc : docs) {
    builder.Add(doc);
  }
  return std::make_shared<const irs::DocumentMask>(std::move(builder).Finish());
}

bool MapInto(std::span<const irs::DocMap> maps, const irs::DocumentMask& docs,
             irs::DocumentMaskBuilder& out) {
  return irs::MapDocs(
    maps, docs,
    [&](const irs::DocMap&) -> irs::DocumentMaskBuilder& { return out; });
}

std::vector<irs::doc_id_t> MappedDocs(std::span<const irs::DocMap> maps,
                                      const irs::DocumentMask& docs) {
  irs::DocumentMaskBuilder out;
  MapInto(maps, docs, out);
  const auto mapped = std::move(out).Finish();
  return DocsOf(&mapped);
}

std::vector<irs::doc_id_t> MappedDocs(const irs::DocMap& map,
                                      const irs::DocumentMask& docs) {
  return MappedDocs({&map, 1}, docs);
}

std::vector<irs::MappedRow> MappedRows(std::span<const irs::DocMap> maps,
                                       std::span<const uint64_t> rows) {
  std::vector<irs::MappedRow> out;
  irs::MapRows(maps, rows,
               [&](const irs::DocMap&, std::span<const irs::MappedRow> mapped) {
                 out.insert(out.end(), mapped.begin(), mapped.end());
               });
  return out;
}

irs::doc_id_t MappedAlone(const std::vector<irs::doc_id_t>& masked,
                          const irs::DocMap& map, irs::doc_id_t doc) {
  const auto below = std::lower_bound(masked.begin(), masked.end(), doc);
  if (below != masked.end() && *below == doc) {
    return irs::doc_limits::kInvalid;
  }
  const uint32_t rank =
    doc - static_cast<irs::doc_id_t>(below - masked.begin());
  if (rank < map.rank_begin || rank >= map.rank_end) {
    return irs::doc_limits::kInvalid;
  }
  return map.base + (rank - map.rank_begin);
}

irs::doc_id_t Mapped(const irs::DocMap& map, irs::doc_id_t doc) {
  const auto docs = MappedDocs(map, *MaskOf({doc}));
  return docs.empty() ? irs::doc_limits::kInvalid : docs.front();
}

irs::DocMap Window(uint32_t rank_begin, uint32_t rank_end, uint32_t base) {
  return {.rank_begin = rank_begin, .rank_end = rank_end, .base = base};
}

}  // namespace

TEST(ParseSegmentIdTest, InvertsFileName) {
  for (const uint64_t id :
       {uint64_t{0}, uint64_t{1}, uint64_t{42}, uint64_t{1} << 32,
        uint64_t{1} << 63, std::numeric_limits<uint64_t>::max()}) {
    uint64_t parsed = 0;
    EXPECT_TRUE(irs::ParseSegmentId(irs::FileName(id), parsed)) << id;
    EXPECT_EQ(id, parsed);
  }
}

TEST(ParseSegmentIdTest, ParsesSegmentNamesAndTheirFiles) {
  for (const auto& [name, id] :
       std::initializer_list<std::pair<const char*, uint64_t>>{
         {"0000000000000000", 0},
         {"0000000000000005", 5},
         {"0000000000000005.col", 5},
         {"000000000000000a.idx", 10},
         {"00000000075bcd15", 123456789},
         {"ffffffffffffffff", std::numeric_limits<uint64_t>::max()}}) {
    uint64_t parsed = 0;
    EXPECT_TRUE(irs::ParseSegmentId(name, parsed)) << name;
    EXPECT_EQ(id, parsed) << name;
  }
}

TEST(ParseSegmentIdTest, RejectsOtherNames) {
  for (const auto* name :
       {"", "_", "5", "_5", "000000000000005", "00000000000000005",
        "000000000000000g", "-000000000000005", "+000000000000005",
        "0000000000000005col", "segments_3"}) {
    uint64_t parsed = 0;
    EXPECT_FALSE(irs::ParseSegmentId(name, parsed)) << name;
  }
}

TEST(ParseFileKindTest, InvertsFileName) {
  for (size_t i = 0; i != irs::kFileKinds; ++i) {
    const auto kind = static_cast<uint8_t>(1U << i);
    const auto name = irs::FileName(irs::FileName(5), kind);
    EXPECT_EQ(kind, irs::ParseFileKind(name)) << name;
  }
  for (const auto* name :
       {"", "col", "0000000000000005", "0000000000000005.",
        "0000000000000005.colx", "0000000000000005.col.tmp"}) {
    EXPECT_FALSE(irs::ParseFileKind(name)) << name;
  }
}

TEST(FileKindsTest, CollectsTheKindsOfEachFileId) {
  irs::SegmentFiles first;
  first.Add(irs::kSegFile, 5, 1, {});
  first.Add(irs::kColFile, 5, 1, {});
  irs::SegmentFiles second;
  second.Add(irs::kSegFile, 9, 1, {});
  second.Add(irs::kColFile, 5, 1, {});
  second.Add(irs::kIdxFile, 9, 1, {});

  irs::FileKinds kinds;
  irs::AddFileKinds(second, kinds);
  EXPECT_EQ(kinds, (irs::FileKinds{{5, irs::kColFile},
                                   {9, irs::kSegFile | irs::kIdxFile}}));
  irs::AddFileKinds(first, kinds);
  EXPECT_EQ(kinds, (irs::FileKinds{{5, irs::kSegFile | irs::kColFile},
                                   {9, irs::kSegFile | irs::kIdxFile}}));
}

TEST(ChangedFilesTest, CountsTheLargerOfTheAddedAndTheDroppedFiles) {
  irs::SegmentFiles replaced;
  replaced.Add(irs::kSegFile, 5, 1, {});
  replaced.Add(irs::kColFile, 5, 10, {});
  replaced.Add(irs::kIdxFile, 5, 100, {});
  irs::SegmentFiles rewritten;
  rewritten.Add(irs::kSegFile, 9, 1000, {});
  rewritten.Add(irs::kColFile, 5, 10, {});
  rewritten.Add(irs::kIdxFile, 9, 10000, {});
  rewritten.Add(irs::kDocFile, 5, 100000, {});

  irs::ChangedFiles added;
  added.Add(rewritten);
  EXPECT_EQ(added.Bytes(), 111010);

  irs::ChangedFiles changed;
  EXPECT_EQ(changed.Bytes(), 0);
  changed.Drop(replaced);
  EXPECT_EQ(changed.Bytes(), 111);
  changed.Add(rewritten);
  EXPECT_EQ(changed.Bytes(), 111000);

  irs::ChangedFiles shrunk;
  shrunk.Drop(rewritten);
  EXPECT_EQ(shrunk.Bytes(), 111010);
  shrunk.Add(replaced);
  EXPECT_EQ(shrunk.Bytes(), 111000);
}

TEST_F(DocRemovalTest, BuildGroupsTheDocsOfEachSegment) {
  const std::vector<Row> rows{{5, 9}, {2, 3}, {5, 1}, {2, 3}, {5, 4}};
  const auto removal = Build(rows);
  EXPECT_EQ(IdsOf({2, 5}), SegmentsOf(removal));
  ASSERT_EQ(2, removal->groups.size());
  EXPECT_EQ((std::vector<irs::doc_id_t>{3}), DocsOf(&removal->groups[0].docs));
  EXPECT_EQ((std::vector<irs::doc_id_t>{1, 4, 9}),
            DocsOf(&removal->groups[1].docs));
}

TEST_F(DocRemovalTest, BuildOfNothingIsEmpty) {
  const auto removal = Build({});
  EXPECT_TRUE(removal->groups.empty());
}

TEST_F(DocRemovalTest, BuildOfOneSegmentSortsItsDocs) {
  std::vector<Row> rows;
  for (irs::doc_id_t doc = 1000; doc > 0; --doc) {
    rows.push_back({7, doc});
  }
  const auto removal = Build(rows);
  ASSERT_EQ(IdsOf({7}), SegmentsOf(removal));
  const auto docs = DocsOf(&removal->groups[0].docs);
  ASSERT_EQ(rows.size(), docs.size());
  for (size_t i = 0; i < docs.size(); ++i) {
    EXPECT_EQ(static_cast<irs::doc_id_t>(i + 1), docs[i]) << i;
  }
}

TEST_F(DocRemovalTest, BuildSeparatesInterleavedSegments) {
  std::vector<Row> rows;
  for (irs::doc_id_t doc = 1; doc <= 300; ++doc) {
    rows.push_back({doc % 3 == 0 ? 6u : doc % 3 == 1 ? 2u : 4u, doc});
  }
  const auto removal = Build(rows);
  ASSERT_EQ(IdsOf({2, 4, 6}), SegmentsOf(removal));
  for (size_t group = 0; group < 3; ++group) {
    const auto docs = DocsOf(&removal->groups[group].docs);
    ASSERT_EQ(100, docs.size()) << group;
    for (size_t i = 0; i < docs.size(); ++i) {
      EXPECT_EQ(static_cast<irs::doc_id_t>(3 * i + group + 1), docs[i])
        << group << " " << i;
    }
  }
}

TEST_F(DocRemovalTest, BuildMatchesAModelOnRandomRows) {
  std::mt19937_64 rng{7};
  for (int round = 0; round < 50; ++round) {
    std::vector<Row> rows(rng() % 5000);
    std::map<uint32_t, std::set<irs::doc_id_t>> model;
    for (auto& row : rows) {
      row.segment = static_cast<uint32_t>(rng() % kSegments);
      row.doc = static_cast<irs::doc_id_t>(1 + rng() % 100000);
      model[row.segment].insert(row.doc);
    }
    const auto removal = Build(rows);
    ASSERT_EQ(model.size(), removal->groups.size());
    size_t group = 0;
    for (const auto& [segment, expected] : model) {
      ASSERT_EQ(IdOf(segment), removal->groups[group].segment);
      ASSERT_EQ(std::vector<irs::doc_id_t>(expected.begin(), expected.end()),
                DocsOf(&removal->groups[group].docs));
      ++group;
    }
  }
}

TEST_F(DocRemovalBuilderTest, MergesDocsAndRangesIntoTheirSegments) {
  irs::DocRemovalBuilder builder;
  EXPECT_TRUE(builder.Empty());
  builder.Add(4, 7);
  builder.AddRange(4, 7, 10);
  builder.Add(2, 3);
  builder.Add(4, 2);
  EXPECT_FALSE(builder.Empty());
  const auto removal = std::move(builder).Finish(Segments());
  EXPECT_EQ(IdsOf({2, 4}), SegmentsOf(removal));
  EXPECT_EQ((std::vector<irs::doc_id_t>{3}), DocsOf(&removal->groups[0].docs));
  EXPECT_EQ((std::vector<irs::doc_id_t>{2, 7, 8, 9}),
            DocsOf(&removal->groups[1].docs));
}

TEST_F(DocRemovalBuilderTest, FinishLeavesItEmpty) {
  irs::DocRemovalBuilder builder;
  builder.Add(3, 1);
  const auto first = std::move(builder).Finish(Segments());
  ASSERT_EQ(1, first->groups.size());
  EXPECT_TRUE(builder.Empty());
  builder.Add(5, 2);
  const auto second = std::move(builder).Finish(Segments());
  EXPECT_EQ(IdsOf({5}), SegmentsOf(second));
  EXPECT_EQ((std::vector<irs::doc_id_t>{2}), DocsOf(&second->groups[0].docs));
}

TEST_F(DocRemovalBuilderTest, SegmentsLeftWithoutDocsAreDropped) {
  irs::DocRemovalBuilder builder;
  builder.AddRange(4, 5, 5);
  builder.Add(6, 3);
  const auto removal = std::move(builder).Finish(Segments());
  EXPECT_EQ(IdsOf({6}), SegmentsOf(removal));
  EXPECT_EQ((std::vector<irs::doc_id_t>{3}), DocsOf(&removal->groups[0].docs));
}

TEST_F(DocRemovalBuilderTest, ARunOfRowsTakesAFewBytes) {
  irs::DocRemovalBuilder builder;
  for (irs::doc_id_t doc = 1; doc <= 1000000; ++doc) {
    builder.Add(3, doc);
  }
  const auto removal = std::move(builder).Finish(Segments());
  ASSERT_EQ(1000000, removal->groups[0].docs.Count());
  EXPECT_GT(1024, removal->groups[0].docs.FrozenSize());
}

TEST_F(DocRemovalBuilderTest, ScatteredDocsStayCompact) {
  irs::DocRemovalBuilder builder;
  for (irs::doc_id_t doc = 1; doc < 1000000; doc += 1000) {
    builder.Add(3, doc);
  }
  const auto removal = std::move(builder).Finish(Segments());
  ASSERT_EQ(1000, removal->groups[0].docs.Count());
  EXPECT_GT(4096, removal->groups[0].docs.FrozenSize());
}

TEST_F(DocRemovalBuilderTest, UnionMatchesOneBuilderOnRandomParts) {
  std::mt19937 rng{42};
  std::uniform_int_distribution<irs::doc_id_t> doc{1, 300000};
  std::uniform_int_distribution<uint32_t> segment{0, 2};
  constexpr uint32_t kIndexes[] = {1, 3, 5};
  std::vector<irs::DocRemovalBuilder> parts(8);
  irs::DocRemovalBuilder model;
  for (size_t p = 0; p != parts.size(); ++p) {
    for (int i = 0; i != 2000; ++i) {
      const auto index = kIndexes[segment(rng)];
      const auto first = doc(rng);
      if (i % 7 == 0) {
        const auto last = std::min<irs::doc_id_t>(first + 300, 300000);
        parts[p].AddRange(index, first, last);
        model.AddRange(index, first, last);
      } else {
        parts[p].Add(index, first);
        model.Add(index, first);
      }
    }
  }
  parts[3].Add(6, 9);
  model.Add(6, 9);
  auto united = irs::DocRemovalBuilder::Union(
    parts, [](size_t count, absl::FunctionRef<void(size_t)> body) {
      for (auto i = count; i-- != 0;) {
        body(i);
      }
    });
  EXPECT_TRUE(absl::c_all_of(parts, [](const auto& p) { return p.Empty(); }));
  const auto got = std::move(united).Finish(Segments());
  const auto want = std::move(model).Finish(Segments());
  ASSERT_EQ(SegmentsOf(want), SegmentsOf(got));
  for (size_t g = 0; g != want->groups.size(); ++g) {
    EXPECT_EQ(DocsOf(&want->groups[g].docs), DocsOf(&got->groups[g].docs));
  }
}

TEST(MapDocsTest, AWindowWithoutAMaskShiftsTheDocToItsBase) {
  const auto map = Window(0, 10, 31);
  EXPECT_EQ(31, Mapped(map, 0));
  EXPECT_EQ(35, Mapped(map, 4));
  EXPECT_EQ(40, Mapped(map, 9));
  EXPECT_FALSE(irs::doc_limits::valid(Mapped(map, 10)));
}

TEST(MapDocsTest, MaskedDocsAreGoneAndTheRestCloseUp) {
  const irs::DocMap map{
    .mask = MaskOf({1, 2, 5}), .rank_begin = 0, .rank_end = 5, .base = 0};
  EXPECT_EQ(0, Mapped(map, 0));
  EXPECT_FALSE(irs::doc_limits::valid(Mapped(map, 1)));
  EXPECT_FALSE(irs::doc_limits::valid(Mapped(map, 2)));
  EXPECT_EQ(1, Mapped(map, 3));
  EXPECT_EQ(2, Mapped(map, 4));
  EXPECT_FALSE(irs::doc_limits::valid(Mapped(map, 5)));
  EXPECT_EQ(3, Mapped(map, 6));
  EXPECT_EQ(4, Mapped(map, 7));
  EXPECT_FALSE(irs::doc_limits::valid(Mapped(map, 8)));
}

TEST(MapDocsTest, AWindowTakesOnlyItsRanks) {
  const irs::DocMap map{
    .mask = MaskOf({0}), .rank_begin = 3, .rank_end = 6, .base = 0};
  EXPECT_FALSE(irs::doc_limits::valid(Mapped(map, 3)));
  EXPECT_EQ(0, Mapped(map, 4));
  EXPECT_EQ(2, Mapped(map, 6));
  EXPECT_FALSE(irs::doc_limits::valid(Mapped(map, 7)));
}

TEST(MapDocsTest, TellsWhetherADocMapped) {
  const auto map = Window(0, 10, 31);
  irs::DocumentMaskBuilder out;
  EXPECT_FALSE(MapInto({&map, 1}, *MaskOf({11}), out));
  EXPECT_TRUE(MapInto({&map, 1}, *MaskOf({1, 11}), out));
  EXPECT_TRUE(MapInto({&map, 1}, *MaskOf({1}), out));
  EXPECT_EQ(1, out.Count());
}

TEST(MapDocsTest, ManyDocsMapLikeOneAtATime) {
  std::mt19937 gen{29};
  for (int round = 0; round < 30; ++round) {
    const bool unmasked = round % 5 == 0;
    std::vector<irs::doc_id_t> masked;
    irs::DocumentMaskBuilder builder;
    const auto every = 2 + gen() % 40;
    for (irs::doc_id_t doc = 1; !unmasked && doc < 300000; ++doc) {
      if (gen() % every == 0) {
        builder.Add(doc);
        masked.push_back(doc);
      }
    }
    const uint32_t begin = gen() % 50000;
    const irs::DocMap map{
      .mask = unmasked ? nullptr
                       : std::make_shared<const irs::DocumentMask>(
                           std::move(builder).Finish()),
      .rank_begin = begin,
      .rank_end = static_cast<uint32_t>(begin + gen() % 250000),
      .base = static_cast<uint32_t>(1 + gen() % 100000)};
    irs::DocumentMaskBuilder docs;
    std::vector<irs::doc_id_t> expected;
    for (irs::doc_id_t doc = 1; doc < 400000; doc += 1 + gen() % 9) {
      docs.Add(doc);
      if (const auto mapped = MappedAlone(masked, map, doc);
          irs::doc_limits::valid(mapped)) {
        expected.push_back(mapped);
      }
    }
    ASSERT_EQ(expected, MappedDocs(map, std::move(docs).Finish())) << round;
  }
}

TEST(MapDocsTest, RunsMapLikeOneAtATime) {
  std::mt19937 gen{31};
  for (int round = 0; round < 40; ++round) {
    std::vector<irs::doc_id_t> masked;
    irs::DocumentMaskBuilder mask;
    for (irs::doc_id_t doc = 1 + gen() % 50; round % 4 != 0 && doc < 300000;) {
      const irs::doc_id_t run = 1 + gen() % (round % 2 == 0 ? 2 : 900);
      for (auto masked_doc = doc; masked_doc < doc + run; ++masked_doc) {
        mask.Add(masked_doc);
        masked.push_back(masked_doc);
      }
      doc += run + 1 + gen() % 2000;
    }
    const uint32_t begin = gen() % 40000;
    const irs::DocMap map{
      .mask = masked.empty() ? nullptr
                             : std::make_shared<const irs::DocumentMask>(
                                 std::move(mask).Finish()),
      .rank_begin = begin,
      .rank_end = static_cast<uint32_t>(begin + gen() % 300000),
      .base = static_cast<uint32_t>(1 + gen() % 100000)};
    irs::DocumentMaskBuilder docs;
    std::vector<irs::doc_id_t> expected;
    for (irs::doc_id_t doc = 1 + gen() % 9; doc < 400000;) {
      const irs::doc_id_t run = 1 + gen() % (round % 3 == 0 ? 4 : 5000);
      docs.AddRange(doc, doc + run);
      for (auto removed = doc; removed < doc + run; ++removed) {
        if (const auto mapped = MappedAlone(masked, map, removed);
            irs::doc_limits::valid(mapped)) {
          expected.push_back(mapped);
        }
      }
      doc += run + gen() % 400;
    }
    ASSERT_EQ(expected, MappedDocs(map, std::move(docs).Finish())) << round;
  }
}

TEST(MapRowsTest, SortedRowsMapLikeOneAtATime) {
  std::mt19937 gen{37};
  for (int round = 0; round < 30; ++round) {
    std::vector<irs::doc_id_t> masked;
    irs::DocumentMaskBuilder mask;
    for (irs::doc_id_t doc = 1 + gen() % 50; round % 4 != 0 && doc < 300000;) {
      const irs::doc_id_t run = 1 + gen() % (round % 2 == 0 ? 2 : 900);
      for (auto masked_doc = doc; masked_doc < doc + run; ++masked_doc) {
        mask.Add(masked_doc);
        masked.push_back(masked_doc);
      }
      doc += run + 1 + gen() % 2000;
    }
    const uint32_t begin = gen() % 40000;
    const irs::DocMap map{
      .mask = masked.empty() ? nullptr
                             : std::make_shared<const irs::DocumentMask>(
                                 std::move(mask).Finish()),
      .rank_begin = begin,
      .rank_end = static_cast<uint32_t>(begin + gen() % 300000),
      .base = static_cast<uint32_t>(1 + gen() % 100000)};
    std::vector<uint64_t> rows;
    std::vector<irs::MappedRow> expected;
    for (uint64_t row = gen() % 9; row < 400000; row += 1 + gen() % 50) {
      if (const auto mapped = MappedAlone(masked, map, row);
          irs::doc_limits::valid(mapped)) {
        expected.push_back(
          {.index = rows.size(), .row = static_cast<uint32_t>(mapped)});
      }
      rows.push_back(row);
    }
    const auto actual = MappedRows({&map, 1}, rows);
    ASSERT_EQ(expected.size(), actual.size()) << round;
    for (size_t i = 0; i != expected.size(); ++i) {
      ASSERT_EQ(expected[i].index, actual[i].index) << round << " " << i;
      ASSERT_EQ(expected[i].row, actual[i].row) << round << " " << i;
    }
  }
}

namespace {

constexpr uint64_t kParityRun = sizeof(irs::DocMap) / sizeof(irs::doc_id_t);

irs::doc_id_t ReversedBlocks(uint32_t rank, uint32_t run, uint32_t ranks) {
  const auto block = rank / run;
  const auto blocks = ranks / run;
  return (blocks - 1 - block) * run + rank % run;
}

std::vector<irs::DocMap> RunsOf(std::span<const irs::doc_id_t> targets,
                                std::shared_ptr<const irs::DocumentMask> mask) {
  std::vector<irs::DocMap> maps;
  irs::AppendDocMaps({.source = 7,
                      .target = 9,
                      .mask = std::move(mask),
                      .rank_end = static_cast<uint32_t>(targets.size())},
                     targets, maps);
  return maps;
}

std::vector<irs::DocMap> RangesOf(
  std::span<const irs::doc_id_t> targets,
  const std::shared_ptr<const irs::DocumentMask>& mask) {
  std::vector<irs::DocMap> maps;
  for (uint32_t rank = 0; rank != targets.size(); ++rank) {
    const uint32_t target = targets[rank];
    if (maps.empty() ||
        maps.back().base + (rank - maps.back().rank_begin) != target) {
      maps.push_back({.source = 7,
                      .target = 9,
                      .mask = mask,
                      .rank_begin = rank,
                      .base = target});
    }
    maps.back().rank_end = rank + 1;
  }
  return maps;
}

std::vector<irs::MappedRow> ByRow(std::vector<irs::MappedRow> rows) {
  absl::c_sort(rows, [](const irs::MappedRow& lhs, const irs::MappedRow& rhs) {
    return std::pair{lhs.row, lhs.index} < std::pair{rhs.row, rhs.index};
  });
  return rows;
}

}  // namespace

TEST(AppendDocMapsTest, RunsAsLongAsTheirTableStayRanges) {
  constexpr uint32_t kRun = kParityRun;
  constexpr uint32_t kRanks = 100 * kRun;
  std::vector<irs::doc_id_t> targets(kRanks);
  for (uint32_t rank = 0; rank != kRanks; ++rank) {
    targets[rank] = ReversedBlocks(rank, kRun, kRanks);
  }
  const auto maps = RunsOf(targets, nullptr);
  ASSERT_EQ(100, maps.size());
  EXPECT_TRUE(absl::c_none_of(
    maps, [](const irs::DocMap& map) { return map.targets != nullptr; }));
}

TEST(AppendDocMapsTest, ShorterRunsBecomeOneTable) {
  constexpr uint32_t kRun = kParityRun - 1;
  constexpr uint32_t kRanks = 100 * kRun;
  std::vector<irs::doc_id_t> targets(kRanks);
  for (uint32_t rank = 0; rank != kRanks; ++rank) {
    targets[rank] = ReversedBlocks(rank, kRun, kRanks);
  }
  const auto maps = RunsOf(targets, MaskOf({3}));
  ASSERT_EQ(1, maps.size());
  const auto& table = maps.front();
  EXPECT_EQ(7, table.source);
  EXPECT_EQ(9, table.target);
  EXPECT_EQ(0, table.rank_begin);
  EXPECT_EQ(kRanks, table.rank_end);
  ASSERT_NE(nullptr, table.mask);
  ASSERT_NE(nullptr, table.targets);
  for (uint32_t rank = 0; rank != kRanks; ++rank) {
    ASSERT_EQ(targets[rank], irs::TargetOf(table, rank)) << rank;
  }
}

TEST(AppendDocMapsTest, ATableMapsLikeTheRunsItReplaced) {
  std::mt19937 gen{41};
  for (int round = 0; round < 20; ++round) {
    const uint32_t ranks = 1000 + gen() % 20000;
    std::vector<irs::doc_id_t> targets(ranks);
    absl::c_iota(targets, irs::doc_limits::kMin);
    const auto run = 1 + gen() % 6;
    for (size_t first = 0; first < targets.size(); first += run) {
      const auto other = gen() % targets.size() / run * run;
      for (size_t k = 0;
           k != run && first + k < targets.size() && other + k < targets.size();
           ++k) {
        std::swap(targets[first + k], targets[other + k]);
      }
    }
    irs::DocumentMaskBuilder mask;
    for (uint32_t doc = 0; round % 3 != 0 && doc < 2 * ranks; ++doc) {
      if (gen() % 9 == 0) {
        mask.Add(doc);
      }
    }
    const auto shared =
      mask.Empty()
        ? nullptr
        : std::make_shared<const irs::DocumentMask>(std::move(mask).Finish());
    const auto ranges = RangesOf(targets, shared);
    const auto table = RunsOf(targets, shared);
    ASSERT_EQ(1, table.size()) << round;
    ASSERT_NE(nullptr, table.front().targets) << round;

    irs::DocumentMaskBuilder docs;
    std::vector<uint64_t> rows;
    for (uint32_t doc = 0; doc < 2 * ranks; doc += 1 + gen() % 7) {
      docs.Add(doc);
      rows.push_back(doc);
    }
    const auto removed = std::move(docs).Finish();
    ASSERT_EQ(MappedDocs(ranges, removed), MappedDocs(table, removed)) << round;
    const auto by_ranges = ByRow(MappedRows(ranges, rows));
    const auto by_table = MappedRows(table, rows);
    ASSERT_EQ(by_ranges.size(), by_table.size()) << round;
    for (size_t i = 0; i != by_table.size(); ++i) {
      ASSERT_EQ(by_ranges[i].row, by_table[i].row) << round << " " << i;
      ASSERT_EQ(by_ranges[i].index, by_table[i].index) << round << " " << i;
    }
  }
}

TEST(AppendDocMapsTest, RangesKeepTheirRuns) {
  const std::vector<irs::doc_id_t> targets{5, 6, 7, 2, 3, 40, 41, 42, 43};
  std::vector<irs::doc_id_t> long_runs;
  for (const auto base : {irs::doc_id_t{1000}, irs::doc_id_t{1}}) {
    for (uint64_t k = 0; k != 4 * kParityRun; ++k) {
      long_runs.push_back(static_cast<irs::doc_id_t>(base + k));
    }
  }
  const auto maps = RunsOf(long_runs, nullptr);
  ASSERT_EQ(2, maps.size());
  EXPECT_EQ(0, maps[0].rank_begin);
  EXPECT_EQ(4 * kParityRun, maps[0].rank_end);
  EXPECT_EQ(1000, maps[0].base);
  EXPECT_EQ(4 * kParityRun, maps[1].rank_begin);
  EXPECT_EQ(8 * kParityRun, maps[1].rank_end);
  EXPECT_EQ(1, maps[1].base);
  const auto table = RunsOf(targets, nullptr);
  ASSERT_EQ(1, table.size());
  EXPECT_EQ(targets, *table.front().targets);
}

TEST(AppendDocMapsTest, AWindowWithoutDocsStaysWhole) {
  std::vector<irs::DocMap> maps;
  irs::AppendDocMaps(
    {.source = 1, .target = 2, .rank_begin = 10, .rank_end = 20, .base = 31},
    {}, maps);
  ASSERT_EQ(1, maps.size());
  EXPECT_EQ(10, maps[0].rank_begin);
  EXPECT_EQ(20, maps[0].rank_end);
  EXPECT_EQ(31, maps[0].base);
  EXPECT_EQ(nullptr, maps[0].targets);
}

TEST(AppendDocMapsTest, AWindowFollowsItsDocs) {
  const auto mask = MaskOf({2});
  std::vector<irs::DocMap> maps;
  constexpr uint32_t kRows = kParityRun;
  std::vector<irs::doc_id_t> in_order(kRows);
  absl::c_iota(in_order, 4);
  irs::AppendDocMaps({.source = 1,
                      .target = 2,
                      .mask = mask,
                      .rank_begin = 3,
                      .rank_end = 3 + kRows},
                     in_order, maps);
  ASSERT_EQ(1, maps.size());
  EXPECT_EQ(3, maps[0].rank_begin);
  EXPECT_EQ(3 + kRows, maps[0].rank_end);
  EXPECT_EQ(4, maps[0].base);
  EXPECT_EQ(nullptr, maps[0].targets);

  const std::vector<irs::doc_id_t> short_run{7, 8, 9, 10};
  irs::AppendDocMaps({.source = 1,
                      .target = 3,
                      .mask = mask,
                      .rank_begin = 3 + kRows,
                      .rank_end = 7 + kRows},
                     short_run, maps);
  ASSERT_EQ(2, maps.size());
  ASSERT_NE(nullptr, maps[1].targets);
  maps.pop_back();

  const std::vector<irs::doc_id_t> sorted{9, 2, 7, 4};
  irs::AppendDocMaps(
    {.source = 1, .target = 3, .mask = mask, .rank_begin = 7, .rank_end = 11},
    sorted, maps);
  ASSERT_EQ(2, maps.size());
  EXPECT_EQ(3, maps[1].target);
  EXPECT_EQ(mask, maps[1].mask);
  ASSERT_NE(nullptr, maps[1].targets);
  for (size_t k = 0; k != sorted.size(); ++k) {
    EXPECT_EQ(sorted[k], irs::TargetOf(maps[1], 7 + k));
  }
}

TEST(AppendDocMapsTest, DeletedDocsAreNotRanks) {
  constexpr auto kEof = irs::doc_limits::kEOF;
  std::vector<irs::doc_id_t> id_map;
  std::vector<irs::doc_id_t> live;
  for (const auto base : {irs::doc_id_t{500}, irs::doc_id_t{1}}) {
    for (uint64_t k = 0; k != 4 * kParityRun; ++k) {
      if (k % 3 == 0) {
        id_map.push_back(kEof);
      }
      live.push_back(static_cast<irs::doc_id_t>(base + k));
      id_map.push_back(live.back());
    }
  }
  std::vector<irs::DocMap> maps;
  irs::AppendDocMaps(
    {.source = 1, .target = 2, .rank_end = static_cast<uint32_t>(live.size())},
    id_map, maps);
  ASSERT_EQ(2, maps.size());
  EXPECT_EQ(4 * kParityRun, maps[0].rank_end);
  EXPECT_EQ(500, maps[0].base);
  EXPECT_EQ(4 * kParityRun, maps[1].rank_begin);
  EXPECT_EQ(1, maps[1].base);
  for (size_t rank = 0; rank != live.size(); ++rank) {
    ASSERT_EQ(live[rank], irs::TargetOf(maps[rank / (4 * kParityRun)], rank))
      << rank;
  }

  maps.clear();
  irs::AppendDocMaps({.source = 1, .target = 2, .rank_begin = 3, .rank_end = 7},
                     std::vector<irs::doc_id_t>{kEof, 9, kEof, 2, 7, kEof, 4},
                     maps);
  ASSERT_EQ(1, maps.size());
  ASSERT_NE(nullptr, maps[0].targets);
  EXPECT_EQ((std::vector<irs::doc_id_t>{9, 2, 7, 4}), *maps[0].targets);
  EXPECT_EQ(maps[0].targets->size(), maps[0].targets->capacity());
  EXPECT_EQ(3, maps[0].rank_begin);
  EXPECT_EQ(7, maps[0].rank_end);
}

TEST(MapDocsTest, EachMapOfASourceReachesItsTarget) {
  const auto mask = MaskOf({3});
  const std::vector<irs::DocMap> maps{
    {.source = 3,
     .target = 10,
     .mask = mask,
     .rank_begin = 0,
     .rank_end = 3,
     .base = 101},
    {.source = 3,
     .target = 20,
     .mask = mask,
     .rank_begin = 3,
     .rank_end = 5,
     .base = 201},
    {.source = 3,
     .target = 10,
     .mask = mask,
     .rank_begin = 5,
     .rank_end = 8,
     .base = 104},
  };
  std::map<uint64_t, irs::DocumentMaskBuilder> out;
  EXPECT_TRUE(
    irs::MapDocs(maps, *MaskOf({0, 3, 4, 5, 6, 8}),
                 [&](const irs::DocMap& map) -> irs::DocumentMaskBuilder& {
                   return out[map.target];
                 }));
  ASSERT_EQ(2, out.size());
  const auto ten = std::move(out[10]).Finish();
  const auto twenty = std::move(out[20]).Finish();
  EXPECT_EQ((std::vector<irs::doc_id_t>{101, 104, 106}), DocsOf(&ten));
  EXPECT_EQ((std::vector<irs::doc_id_t>{201, 202}), DocsOf(&twenty));
}

TEST(MapRowsTest, EachMapOfASourceGetsItsRowsInRowOrder) {
  auto targets = std::make_shared<std::vector<irs::doc_id_t>>(
    std::vector<irs::doc_id_t>{6, 2, 4, 0});
  const std::vector<irs::DocMap> maps{
    {.source = 3, .target = 10, .rank_begin = 0, .rank_end = 2, .base = 50},
    {.source = 3,
     .target = 20,
     .rank_begin = 2,
     .rank_end = 6,
     .targets = std::move(targets)},
  };
  const std::vector<uint64_t> rows{0, 1, 2, 3, 4, 5, 6};
  std::vector<std::pair<uint64_t, std::vector<uint64_t>>> got;
  irs::MapRows(
    maps, rows,
    [&](const irs::DocMap& map, std::span<const irs::MappedRow> mapped) {
      auto& entry = got.emplace_back(map.target, std::vector<uint64_t>{});
      for (const auto& row : mapped) {
        entry.second.push_back(row.row * 10 + row.index);
      }
    });
  ASSERT_EQ(2, got.size());
  EXPECT_EQ(10, got[0].first);
  EXPECT_EQ((std::vector<uint64_t>{500, 511}), got[0].second);
  EXPECT_EQ(20, got[1].first);
  EXPECT_EQ((std::vector<uint64_t>{5, 23, 44, 62}), got[1].second);
}

TEST(MapsOfTest, ASourcesMapsComeTogether) {
  const std::vector<irs::DocMap> maps{
    {.source = 1, .rank_end = 2},
    {.source = 2, .rank_end = 1},
    {.source = 2, .rank_begin = 1, .rank_end = 3},
    {.source = 5, .rank_end = 4},
  };
  EXPECT_EQ(2, irs::MapsOf(maps, 2).size());
  EXPECT_EQ(maps.data() + 1, irs::MapsOf(maps, 2).data());
  EXPECT_EQ(1, irs::MapsOf(maps, 5).size());
  EXPECT_TRUE(irs::MapsOf(maps, 4).empty());
  std::vector<std::pair<uint64_t, size_t>> groups;
  irs::ForEachSourceMaps(maps, [&](std::span<const irs::DocMap> group) {
    groups.emplace_back(group.front().source, group.size());
  });
  EXPECT_EQ((std::vector<std::pair<uint64_t, size_t>>{{1, 1}, {2, 2}, {5, 1}}),
            groups);
}
