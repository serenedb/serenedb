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
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/formats/column/codecs/text/string_layout.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/internal/gather_arms.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/index/document_mask.hpp>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/merge/merge_item.hpp>
#include <iresearch/index/merge/merge_plan.hpp>
#include <iresearch/index/merge/merge_work.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/storage/statistics/distinct_statistics.hpp>
#include <iresearch/storage/statistics/geometry_stats.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <iterator>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/doc_generator.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "index/merge/support/segment_dump.hpp"
#include "index/merge/support/segment_gen.hpp"
#include "insert_field.hpp"
#include "tests_shared.hpp"

namespace {

using namespace tests::merge;
using irs::MergeUnitKind;

constexpr uint32_t kSmallRowGroup = 32;
constexpr uint32_t kInputRowGroup = 512;
constexpr irs::field_id kBigintColumn = kFirstColumn;
constexpr irs::field_id kTextColumn = kFirstColumn + 2;
constexpr irs::field_id kListColumn = kFirstColumn + 5;
constexpr irs::field_id kStructColumn = kFirstColumn + 6;

irs::ColumnOptions PlainColumns(irs::field_id) { return {}; }

irs::ColumnOptions UncompressedText(irs::field_id id) {
  return {.compression = id == kTextColumn
                           ? duckdb::CompressionType::COMPRESSION_UNCOMPRESSED
                           : duckdb::CompressionType::COMPRESSION_AUTO};
}

std::vector<size_t> UnitsOf(std::span<const irs::MergeUnit> units,
                            MergeUnitKind kind, irs::field_id id) {
  std::vector<size_t> out;
  for (size_t unit = 0; unit != units.size(); ++unit) {
    if (units[unit].kind == kind && units[unit].id == id) {
      out.push_back(unit);
    }
  }
  return out;
}

class MergePlanTest : public ::testing::Test {
 protected:
  void SetUp() final {
    _writer =
      OpenWriter(_dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE, PlainColumns));
    Generator gen{91};
    size_t next_id = 0;
    for (const double delete_ratio : {0.0, 0.25, 0.0}) {
      SegmentShape shape;
      shape.docs = 250;
      shape.delete_ratio = delete_ratio;
      shape.null_ratio = 0.1;
      shape.columns = {0, 1, 2, 3, 4, 5, 6};
      WriteSegment(*_writer, gen, shape, next_id);
    }
    _reader = _writer->GetSnapshot();
    _inputs = Segments(_reader);
    ASSERT_EQ(3, _inputs.size());
    for (const auto* input : _inputs) {
      _doc_map.emplace_back(input);
    }
  }

  irs::MergePlan MakePlan(const tests::IndexDir& out,
                          const irs::IndexFieldOptions* options = nullptr,
                          const irs::MergeProgress& progress = {}) {
    _planned = PlanMerge(
      out, {.field_options = options != nullptr ? options : &_field_options});
    return irs::MergePlan{out.Directory(), *_planned.tracker, _doc_map,
                          _planned.options, progress};
  }

  void ResetMerge() {
    _planned = {};
    _doc_map.clear();
    for (const auto* input : _inputs) {
      _doc_map.emplace_back(input);
    }
  }

  SegmentPtr Merged(const tests::IndexDir& out, irs::MergePlan& plan) {
    return OpenMerged(out, _planned, plan);
  }

  std::string MergedDifference(const tests::IndexDir& out,
                               irs::MergePlan& plan) {
    const auto merged = Merged(out, plan);
    if (merged == nullptr) {
      return "merged segment did not open";
    }
    return FirstDifference(ExpectedMerge(_inputs), Dump(*merged));
  }

  tests::IndexDir _dir = MemoryDir();
  std::unique_ptr<Writer> _writer;
  tests::Reader _reader;
  std::vector<const irs::SegmentView*> _inputs;
  irs::FunctionFieldOptions _field_options{
    PlainColumns,
    irs::tests::MakeNormColumnIdProvider(),
    DEFAULT_ROW_GROUP_SIZE,
    {}};
  irs::FunctionFieldOptions _small_row_groups{
    PlainColumns, irs::tests::MakeNormColumnIdProvider(), kSmallRowGroup, {}};
  irs::FunctionFieldOptions _uncompressed_text{
    UncompressedText,
    irs::tests::MakeNormColumnIdProvider(),
    kSmallRowGroup,
    {}};
  irs::MergeDocMap _doc_map;
  PlannedMerge _planned;
};

TEST_F(MergePlanTest, UnitsComeInDependencyOrder) {
  const auto out = MemoryDir();
  auto plan = MakePlan(out);
  ASSERT_TRUE(PreparePlan(plan, 1));
  std::vector<MergeUnitKind> kinds;
  std::vector<irs::field_id> norms;
  for (const auto& unit : plan.Units()) {
    kinds.push_back(unit.kind);
    if (unit.kind == MergeUnitKind::Norms) {
      norms.push_back(unit.id);
    }
  }
  EXPECT_TRUE(std::ranges::is_sorted(kinds));
  EXPECT_FALSE(norms.empty());
  EXPECT_TRUE(std::ranges::is_sorted(norms));
  EXPECT_EQ(7, std::ranges::count(kinds, MergeUnitKind::Column));
  EXPECT_EQ(1, std::ranges::count(kinds, MergeUnitKind::ColumnsCommit));
  EXPECT_EQ(0, std::ranges::count(kinds, MergeUnitKind::Ann));
  EXPECT_EQ(1, std::ranges::count(kinds, MergeUnitKind::Postings));
  EXPECT_EQ(1, std::ranges::count(kinds, MergeUnitKind::Index));
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, plan));
}

TEST_F(MergePlanTest, OnlyDeletedDocsGiveNoSegment) {
  std::vector<std::shared_ptr<const irs::SegmentView>> deleted;
  _doc_map.clear();
  for (size_t i = 0; i < 2; ++i) {
    deleted.push_back(AllDeleted(_reader[i]));
    ASSERT_EQ(0, deleted.back()->LiveDocs());
    _doc_map.emplace_back(deleted.back().get());
  }
  const auto out = MemoryDir();
  auto plan = MakePlan(out);
  ASSERT_TRUE(PreparePlan(plan, 1));
  EXPECT_EQ(0, plan.Docs());
  EXPECT_TRUE(ExecutePlan(plan));
  EXPECT_GT(plan.Profile().Nanos(irs::MergeStep::Postings), 0);
  EXPECT_GT(plan.Profile().Nanos(irs::MergeStep::Commit), 0);
}

TEST_F(MergePlanTest, AMergeOfOnlyDeletedDocsFinishesWithoutFiles) {
  std::vector<std::shared_ptr<const irs::SegmentView>> deleted;
  _doc_map.clear();
  for (size_t i = 0; i < 2; ++i) {
    deleted.push_back(AllDeleted(_reader[i]));
    _doc_map.emplace_back(deleted.back().get());
  }
  const auto out = MemoryDir();
  const MergeSession session{1};
  const auto merged = irs::MergeSegments(
    session.Context(), out.Directory(), irs::NextSegmentId(out.SegmentIds()),
    _doc_map, {.field_options = &_field_options});
  ASSERT_TRUE(merged);
  EXPECT_FALSE(merged->segment);
  EXPECT_TRUE(out.Files().empty());
}

using OversizedSegment = tests::EmptySegment;

TEST_F(MergePlanTest, MergeUpToTheDocIdLimitIsPlanned) {
  constexpr uint32_t kMaxDocs = irs::doc_limits::kMaxDocs;
  const OversizedSegment most{kMaxDocs - 1};
  const OversizedSegment one{1};
  _doc_map.clear();
  _doc_map.emplace_back(&most);
  _doc_map.emplace_back(&one);
  const auto out = MemoryDir();
  auto plan = MakePlan(out);
  ASSERT_TRUE(PreparePlan(plan, 1));
  EXPECT_EQ(kMaxDocs, plan.Docs());
  EXPECT_FALSE(plan.Units().empty());
}

TEST_F(MergePlanTest, DocIdsAreMappedAtMostAStepOfDocsAtATime) {
  const MaskedSegment first{2 * irs::kMergeStepRows + 100, 7};
  const OversizedSegment whole{1000};
  const MaskedSegment last{3005, 3};
  const irs::SegmentView* const segments[] = {&first, &whole, &last};
  _doc_map.clear();
  for (const auto* segment : segments) {
    _doc_map.emplace_back(segment);
  }
  const auto mapped = [&] {
    uint64_t docs = 0;
    for (const auto& input : _doc_map) {
      docs += absl::c_count_if(input.remap.id_map, [](irs::doc_id_t doc) {
        return !irs::doc_limits::eof(doc);
      });
    }
    return docs;
  };
  uint64_t before = 0;
  uint64_t widest = 0;
  size_t mapping_steps = 0;
  const auto out = MemoryDir();
  auto plan = MakePlan(out, nullptr, [&] {
    const auto now = mapped();
    widest = std::max(widest, now - before);
    mapping_steps += now != before ? 1 : 0;
    before = now;
    return true;
  });
  ASSERT_TRUE(PreparePlan(plan, 1));
  const auto masked = first.LiveDocs() + last.LiveDocs();
  EXPECT_EQ(masked, mapped());
  EXPECT_LE(widest, irs::kMergeStepRows);
  EXPECT_LT(2, mapping_steps);
  EXPECT_EQ(first.LiveDocs() + 1000 + last.LiveDocs(), plan.Docs());
  irs::doc_id_t next = irs::doc_limits::kMin;
  for (size_t i = 0; i != std::size(segments); ++i) {
    SCOPED_TRACE(i);
    const auto& remap = _doc_map[i].remap;
    EXPECT_EQ(next, remap.base_id);
    if (segments[i] == &whole) {
      EXPECT_TRUE(remap.id_map.empty());
      next += 1000;
      continue;
    }
    const auto* mask = segments[i]->Deleted();
    ASSERT_EQ(segments[i]->Docs(), remap.id_map.size());
    for (uint32_t doc = 0; doc != segments[i]->Docs(); ++doc) {
      if (mask->Contains(doc)) {
        ASSERT_TRUE(irs::doc_limits::eof(remap.id_map[doc])) << doc;
      } else {
        ASSERT_EQ(next++, remap.id_map[doc]) << doc;
      }
    }
  }

  ResetMerge();
  _doc_map.clear();
  for (const auto* segment : segments) {
    _doc_map.emplace_back(segment);
  }
  size_t calls = 0;
  const auto stopped_out = MemoryDir();
  auto stopped = MakePlan(stopped_out, nullptr, [&] { return ++calls < 2; });
  EXPECT_FALSE(PreparePlan(stopped, 1));
  EXPECT_EQ(2, calls);
}

TEST_F(MergePlanTest, AStopIsFinalForEveryUnit) {
  bool stop = false;
  const auto out = MemoryDir();
  auto plan =
    MakePlan(out, nullptr, [&] { return !std::exchange(stop, false); });
  ASSERT_TRUE(PreparePlan(plan, 1));
  const auto units = plan.Units();
  std::vector<size_t> columns;
  for (size_t unit = 0; unit != units.size(); ++unit) {
    if (units[unit].kind == MergeUnitKind::Column) {
      columns.push_back(unit);
    }
  }
  ASSERT_LT(1, columns.size());
  stop = true;
  EXPECT_FALSE(RunUnit(plan, columns[0]));
  EXPECT_FALSE(stop);
  EXPECT_FALSE(RunUnit(plan, columns[1]));
}

TEST_F(MergePlanTest, MergePastTheDocIdLimitIsRefused) {
  const OversizedSegment most{irs::doc_limits::kMaxDocs};
  const OversizedSegment one{1};
  _doc_map.clear();
  _doc_map.emplace_back(&most);
  _doc_map.emplace_back(&one);
  const auto out = MemoryDir();
  auto plan = MakePlan(out);
  EXPECT_THROW(std::ignore = PreparePlan(plan, 1), irs::SqlException);
  EXPECT_TRUE(plan.Units().empty());
}

TEST_F(MergePlanTest, NormAndColumnUnitsMergeInAnyOrder) {
  for (const uint64_t seed : {1, 2, 3, 4}) {
    SCOPED_TRACE(seed);
    ResetMerge();
    const auto out = MemoryDir();
    auto plan = MakePlan(out);
    ASSERT_TRUE(PreparePlan(plan, 1));
    const auto units = plan.Units();
    const auto columns_commit = std::ranges::find(
      units, MergeUnitKind::ColumnsCommit, &irs::MergeUnit::kind);
    ASSERT_NE(units.end(), columns_commit);
    std::vector<size_t> order(units.size());
    std::iota(order.begin(), order.end(), 0);
    std::mt19937_64 rng{seed};
    std::shuffle(order.begin(),
                 order.begin() + (columns_commit - units.begin()), rng);
    for (const auto unit : order) {
      ASSERT_TRUE(RunUnit(plan, unit)) << "unit " << unit;
    }
    EXPECT_EQ("", MergedDifference(out, plan));
  }
}

TEST_F(MergePlanTest, ColumnsKeepThePlanOrderWhateverOrderTheyMergeIn) {
  const auto out = MemoryDir();
  auto plan = MakePlan(out);
  ASSERT_TRUE(PreparePlan(plan, 1));
  const auto units = plan.Units();
  std::vector<irs::field_id> planned;
  for (const auto& unit : units) {
    if (unit.kind == MergeUnitKind::Column) {
      planned.push_back(unit.id);
    }
  }
  ASSERT_LT(1, planned.size());
  const auto columns_commit = std::ranges::find(
    units, MergeUnitKind::ColumnsCommit, &irs::MergeUnit::kind);
  ASSERT_NE(units.end(), columns_commit);
  std::vector<size_t> order(units.size());
  std::iota(order.begin(), order.end(), 0);
  std::reverse(order.begin(), order.begin() + (columns_commit - units.begin()));
  for (const auto unit : order) {
    ASSERT_TRUE(RunUnit(plan, unit)) << "unit " << unit;
  }
  const auto merged = Merged(out, plan);
  ASSERT_NE(nullptr, merged);
  std::vector<irs::field_id> written;
  for (const auto& column : merged->Columns()) {
    written.push_back(column->Id());
  }
  EXPECT_EQ(planned, written);
}

TEST_F(MergePlanTest, OneThreadKeepsEveryColumnWhole) {
  const auto out = MemoryDir();
  auto plan = MakePlan(out, &_small_row_groups);
  ASSERT_TRUE(PreparePlan(plan, 1));
  const auto units = plan.Units();
  EXPECT_EQ(
    7, std::ranges::count(units, MergeUnitKind::Column, &irs::MergeUnit::kind));
}

TEST_F(MergePlanTest, BigColumnsSplitIntoRowRanges) {
  const auto out = MemoryDir();
  auto plan = MakePlan(out, &_small_row_groups);
  ASSERT_TRUE(PreparePlan(plan, 64));
  const auto units = plan.Units();
  const auto numbers = UnitsOf(units, MergeUnitKind::Column, kBigintColumn);
  ASSERT_LT(1, numbers.size());
  for (const auto id :
       {kTextColumn, kBigintColumn, kListColumn, kStructColumn}) {
    auto parts = UnitsOf(units, MergeUnitKind::Column, id);
    ASSERT_LT(1, parts.size());
    absl::c_copy(UnitsOf(units, MergeUnitKind::ColumnCopy, id),
                 std::back_inserter(parts));
    absl::c_sort(parts, [&](size_t lhs, size_t rhs) {
      return units[lhs].part < units[rhs].part;
    });
    for (uint32_t part = 0; part != parts.size(); ++part) {
      EXPECT_EQ(part, units[parts[part]].part);
    }
  }
  irs::MergeWork work{units, plan.Ivf(), 64};
  std::vector<bool> started(units.size(), false);
  while (const auto unit = work.Pick(AnyUnitFits)) {
    work.Start(*unit);
    started[*unit] = true;
  }
  for (size_t unit = 0; unit != units.size(); ++unit) {
    const auto kind = units[unit].kind;
    EXPECT_EQ(kind == MergeUnitKind::Column ||
                kind == MergeUnitKind::ColumnCopy ||
                (kind == MergeUnitKind::Norms && unit == 0),
              started[unit])
      << unit;
  }
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, plan));
}

TEST_F(MergePlanTest, SplitUnitsMergeInAnyOrder) {
  for (const size_t threads : {2, 4, 64}) {
    for (const uint64_t seed : {1, 2}) {
      SCOPED_TRACE(absl::StrCat(threads, " threads, seed ", seed));
      ResetMerge();
      const auto out = MemoryDir();
      auto plan = MakePlan(out, &_small_row_groups);
      ASSERT_TRUE(PreparePlan(plan, threads));
      const ShuffledUnits shuffle;
      ASSERT_TRUE(ExecutePlan(plan));
      EXPECT_EQ("", MergedDifference(out, plan));
    }
  }
}

TEST_F(MergePlanTest, SplitTextWithoutATrainedCodecMerges) {
  const auto out = MemoryDir();
  auto plan = MakePlan(out, &_uncompressed_text);
  ASSERT_TRUE(PreparePlan(plan, 64));
  const auto units = plan.Units();
  ASSERT_LT(1, UnitsOf(units, MergeUnitKind::Column, kTextColumn).size());
  const ShuffledUnits shuffle;
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, plan));
}

TEST_F(MergePlanTest, CancelledSplitUnitsStopTheMerge) {
  for (size_t fail_at = 1;; ++fail_at) {
    SCOPED_TRACE(fail_at);
    ResetMerge();
    const auto out = MemoryDir();
    std::atomic<size_t> calls{0};
    auto plan =
      MakePlan(out, &_small_row_groups, [&] { return ++calls < fail_at; });
    if (!PreparePlan(plan, 64)) {
      continue;
    }
    ASSERT_FALSE(ExecutePlan(plan));
    if (plan.Profile().Nanos(irs::MergeStep::ColumnsCommit) != 0) {
      break;
    }
  }
}

constexpr std::string_view kAlphabet = "abcdefghijklmnopqrstuvwxyz0123456789";

std::string RandomId(std::mt19937_64& rng, size_t size) {
  std::string id;
  for (size_t i = 0; i != size; ++i) {
    id.push_back(kAlphabet[rng() % kAlphabet.size()]);
  }
  return id;
}

// One of 200 long templates, the row and a random tail: a trained dictionary
// beats the first frame on these once a segment holds about a megabyte of
// them, which 8192 rows reach; short repeated words never need one.
std::string TemplatedLine(size_t row) {
  static const auto kTemplates = [] {
    std::vector<std::string> out;
    std::mt19937_64 rng{42};
    for (size_t t = 0; t != 200; ++t) {
      out.push_back(RandomId(rng, 100));
    }
    return out;
  }();
  std::mt19937_64 rng{row};
  return absl::StrCat(
    kTemplates[(row * 0x9E3779B97F4A7C15ULL >> 40) % kTemplates.size()], row,
    "-", RandomId(rng, 24));
}

irs::ColumnOptionsProvider Lz4Column(irs::field_id column) {
  return [column](irs::field_id id) {
    return irs::ColumnOptions{
      .compression = id == column ? duckdb::CompressionType::COMPRESSION_LZ4
                                  : duckdb::CompressionType::COMPRESSION_AUTO};
  };
}

std::vector<std::string> DictionariesByBlock(const irs::SegmentReader& cs,
                                             const irs::ColumnReader& col) {
  std::vector<std::string> out;
  irs::ReadContext ctx{cs};
  for (size_t block = 0; block != col.DataBlocks().size(); ++block) {
    auto seg = col.OpenSegment(block, ctx);
    auto info = seg->function.get_segment_info(*seg);
    out.push_back(info["dictionary"]);
  }
  return out;
}

std::vector<std::string> DictionariesByBlock(const irs::SegmentView& segment,
                                             irs::field_id id) {
  const auto& cs = segment.Base().Reader();
  const auto* col = cs.Column(id);
  if (col == nullptr) {
    return {};
  }
  return DictionariesByBlock(cs, *col);
}

class ColumnSplitTest : public ::testing::Test {
 protected:
  void SetUp() final { FlushRowGroups(DEFAULT_ROW_GROUP_SIZE); }

  void FlushRowGroups(uint32_t row_group_size) {
    _writer = OpenWriter(_dir, WriterOptions(row_group_size, PlainColumns));
  }

  template<typename Fill>
  void AddSegment(size_t docs, Fill&& fill) {
    auto batch = _writer->Session();
    for (size_t i = 0; i != docs; ++i) {
      auto doc = batch.Insert();
      tests::StringField id{"id", absl::StrCat("doc-", _next++)};
      id.id = kIdField;
      tests::InsertField(doc, id);
      fill(doc, _next - 1);
    }
    _writer->Commit(batch);
  }

  SegmentPtr Merge(const tests::IndexDir& out, uint32_t row_group,
                   size_t threads,
                   std::span<const irs::MergeUnit>* units = nullptr) {
    TakeSnapshot();
    return MergeInputs(out, row_group, threads, units);
  }

  void TakeSnapshot() {
    _reader = _writer->GetSnapshot();
    _inputs = Segments(_reader);
  }

  SegmentPtr MergeSegments(const tests::IndexDir& out,
                           std::vector<const irs::SegmentView*> inputs,
                           uint32_t row_group, size_t threads = 1,
                           std::span<const irs::MergeUnit>* units = nullptr) {
    _inputs = std::move(inputs);
    return MergeInputs(out, row_group, threads, units);
  }

  std::span<const irs::MergeUnit> PrepareInputs(const tests::IndexDir& out,
                                                uint32_t row_group,
                                                size_t threads) {
    _doc_map.clear();
    for (const auto* input : _inputs) {
      _doc_map.emplace_back(input);
    }
    _options = std::make_unique<irs::FunctionFieldOptions>(
      _merge_columns, irs::tests::MakeNormColumnIdProvider(), row_group,
      _merge_anns);
    _planned = PlanMerge(
      out, {.field_options = _with_options ? _options.get() : nullptr});
    _plan =
      std::make_unique<irs::MergePlan>(out.Directory(), *_planned.tracker,
                                       _doc_map, _planned.options, _progress);
    EXPECT_TRUE(PreparePlan(*_plan, threads));
    return _plan->Units();
  }

  SegmentPtr MergeInputs(const tests::IndexDir& out, uint32_t row_group,
                         size_t threads,
                         std::span<const irs::MergeUnit>* units) {
    const auto planned = PrepareInputs(out, row_group, threads);
    if (units != nullptr) {
      *units = planned;
    }
    const ShuffledUnits shuffle{!_serial};
    EXPECT_TRUE(ExecutePlan(*_plan));
    return OpenMerged(out, _planned, *_plan);
  }

  void ExpectEveryPartTrains(size_t docs_per_segment, bool deletes,
                             uint64_t row_group) {
    constexpr irs::field_id kText = kFirstColumn;
    for (size_t s = 0; s != 2; ++s) {
      AddSegment(docs_per_segment, [&](auto& doc, size_t row) {
        WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
                   duckdb::Value{TemplatedLine(row)});
      });
    }
    std::vector<std::string> removed;
    for (size_t row = 0; deletes && row < 2 * docs_per_segment; row += 10) {
      removed.emplace_back(absl::StrCat("doc-", row));
    }
    RemoveTerms(*_writer, kIdField, removed);
    _merge_columns = Lz4Column(kText);
    const auto out = MemoryDir();
    std::span<const irs::MergeUnit> units;
    const auto merged = Merge(out, static_cast<uint32_t>(row_group), 4, &units);
    ASSERT_NE(nullptr, merged);
    EXPECT_TRUE(UnitsOf(units, MergeUnitKind::ColumnCopy, kText).empty());
    const auto parts = UnitsOf(units, MergeUnitKind::Column, kText).size();
    ASSERT_LT(1, parts);
    EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
    const auto* col = merged->Column(kText);
    ASSERT_NE(nullptr, col);
    const auto dictionaries = DictionariesByBlock(*merged, kText);
    ASSERT_EQ(col->DataBlocks().size(), dictionaries.size());
    const auto row_groups = (col->RowCount() + row_group - 1) / row_group;
    const auto last_part = (parts - 1) * row_groups / parts * row_group;
    bool first = false;
    bool last = false;
    for (size_t block = 0; block != dictionaries.size(); ++block) {
      const bool trained = dictionaries[block] == "local";
      first |= trained && col->DataBlockFirstRow(block) < row_group;
      last |= trained && col->DataBlockFirstRow(block) >= last_part;
    }
    EXPECT_TRUE(first) << ::testing::PrintToString(dictionaries);
    EXPECT_TRUE(last) << ::testing::PrintToString(dictionaries);
  }

  tests::IndexDir _dir = MemoryDir();
  std::unique_ptr<Writer> _writer;
  size_t _next = 0;
  tests::Reader _reader;
  std::vector<const irs::SegmentView*> _inputs;
  irs::MergeDocMap _doc_map;
  PlannedMerge _planned;
  std::unique_ptr<irs::FunctionFieldOptions> _options;
  std::unique_ptr<irs::MergePlan> _plan;
  irs::ColumnOptionsProvider _merge_columns = PlainColumns;
  irs::AnnFieldsByColumn _merge_anns;
  irs::MergeProgress _progress;
  bool _with_options = true;
  bool _serial = false;
};

TEST_F(ColumnSplitTest, SplitTextPartsTrainTheirOwnSegments) {
  ExpectEveryPartTrains(30000, true, 8192);
}

TEST_F(ColumnSplitTest, SplitTextUnderAForcedNumericCodecStillTrains) {
  auto con = irs::Runtime::Get().CreateConnection();
  ASSERT_FALSE(con->Query("SET force_compression = 'bitpacking'")->HasError());
  absl::Cleanup reset = [&] { con->Query("SET force_compression = 'auto'"); };
  ExpectEveryPartTrains(30000, true, 8192);
}

TEST_F(ColumnSplitTest, RangesPadInputsWithoutTheColumn) {
  constexpr irs::field_id kNumber = kFirstColumn;
  constexpr irs::field_id kText = kFirstColumn + 1;
  const auto number = [](auto& doc, size_t row) {
    WriteValue(doc, kNumber, duckdb::LogicalType::BIGINT,
               duckdb::Value::BIGINT(static_cast<int64_t>(row * 7)));
  };
  const auto text = [](auto& doc, size_t row) {
    WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
               duckdb::Value{absl::StrCat("value-", row)});
  };
  AddSegment(300, [&](auto& doc, size_t row) {
    number(doc, row);
    text(doc, row);
  });
  AddSegment(300, [](auto&, size_t) {});
  AddSegment(300, text);
  AddSegment(300, number);
  AddSegment(300, [&](auto& doc, size_t row) {
    number(doc, row);
    text(doc, row);
  });
  TakeSnapshot();
  const WithoutColumnStore storeless{*_inputs[4]};
  _inputs[4] = &storeless;
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged = MergeInputs(out, kInputRowGroup, 16, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, kNumber).size());
  EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, kText).size());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
}

constexpr irs::field_id kVector = kFirstColumn;
constexpr irs::field_id kVectorNumber = kFirstColumn + 1;

void FillVectorRow(irs::SegmentWriter::Batch& doc, size_t row) {
  const auto x = static_cast<float>(row);
  WriteValue(doc, kVector,
             duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, 4),
             duckdb::Value::ARRAY(
               duckdb::LogicalType::FLOAT,
               {duckdb::Value::FLOAT(x), duckdb::Value::FLOAT(x + 1),
                duckdb::Value::FLOAT(x * 2), duckdb::Value::FLOAT(-x)}));
  WriteValue(doc, kVectorNumber, duckdb::LogicalType::BIGINT,
             duckdb::Value::BIGINT(static_cast<int64_t>(row * row)));
}

TEST_F(ColumnSplitTest, ATermLongerThanTwoStepsMergesWhole) {
  constexpr irs::field_id kWord = kFirstColumn;
  constexpr size_t kDocs = irs::kMergeStepRows + 1000;
  const auto word = [](auto& doc, size_t) {
    tests::StringField same{"word", "same"};
    same.id = kWord;
    tests::InsertField(doc, same);
  };
  AddSegment(kDocs, word);
  AddSegment(kDocs, word);
  const auto out = MemoryDir();
  const auto merged = Merge(out, kInputRowGroup, 1);
  ASSERT_NE(nullptr, merged);
  const auto* terms = merged->Field(kWord);
  ASSERT_NE(nullptr, terms);
  EXPECT_EQ(2 * kDocs, terms->docs_count());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
}

TEST_F(ColumnSplitTest, ArrayColumnsSplitIntoRowRanges) {
  for (size_t s = 0; s != 2; ++s) {
    AddSegment(300, FillVectorRow);
  }
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged = Merge(out, kInputRowGroup, 16, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, kVector).size());
  EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, kVectorNumber).size());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
}

TEST_F(ColumnSplitTest, VectorIndexColumnsSplitAndIndexTheMergedColumn) {
  for (size_t s = 0; s != 2; ++s) {
    AddSegment(300, FillVectorRow);
  }
  _merge_columns = [](irs::field_id id) {
    irs::ColumnOptions options;
    if (id == kVector) {
      options.ann_info = irs::AnnInfo{
        .kind = irs::AnnKind::Ivf,
        .index_id = kVector,
        .column_id = kVector,
        .d = 4,
        .metric = irs::VectorMetric::L2Sqr,
        .sample_factor = 0.5f,
        .posting_size = 64,
      };
    }
    return options;
  };
  _merge_anns[kVector].push_back(kVector);
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged = Merge(out, kInputRowGroup, 16, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, kVector).size());
  EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, kVectorNumber).size());
  EXPECT_NE(nullptr, merged->Centroids(kVector));
}

std::string ValueText(const duckdb::Value& value) {
  return value.IsNull() ? std::string{"NULL"} : value.ToString();
}

std::vector<std::string> ScannedValues(const irs::SegmentReader& cs,
                                       const irs::ColumnReader& col) {
  std::vector<std::string> out;
  irs::ReadContext ctx{cs};
  auto state = col.InitScan(ctx);
  for (uint64_t row = 0; row < col.RowCount();) {
    const auto take =
      std::min<uint64_t>(col.RowCount() - row, STANDARD_VECTOR_SIZE);
    duckdb::Vector vec{col.Type(), STANDARD_VECTOR_SIZE};
    col.Scan(state, vec, take);
    for (uint64_t k = 0; k != take; ++k) {
      out.push_back(ValueText(vec.GetValue(k)));
    }
    row += take;
  }
  return out;
}

void ExpectGathersMatchScans(const irs::SegmentView& segment,
                             irs::field_id id) {
  const auto* cs = &segment.Base().Reader();
  const auto* col = cs->Column(id);
  ASSERT_NE(nullptr, col);
  const auto scanned = ScannedValues(*cs, *col);
  for (const uint64_t stride : {3, 37}) {
    SCOPED_TRACE(stride);
    std::vector<uint64_t> picked;
    for (uint64_t row = 1; row < col->RowCount(); row += stride) {
      picked.push_back(row);
    }
    irs::ReadContext ctx{*cs};
    auto state = col->InitScan(ctx);
    for (size_t i = 0; i < picked.size();) {
      const auto take =
        std::min<size_t>(picked.size() - i, STANDARD_VECTOR_SIZE);
      duckdb::Vector out{col->Type(), STANDARD_VECTOR_SIZE};
      irs::column_internal::GatherRows(
        *col, state, std::span<const uint64_t>{&picked[i], take}, out, 0,
        /*whole_output=*/true);
      for (size_t k = 0; k != take; ++k) {
        ASSERT_EQ(scanned[picked[i + k]], ValueText(out.GetValue(k)))
          << "row " << picked[i + k];
      }
      i += take;
    }
  }
}

class NestedTextSplitTest : public ColumnSplitTest {
 protected:
  static constexpr irs::field_id kMap = kFirstColumn;

  void ExpectEveryLeafPartTrains(size_t docs_per_segment, bool deletes,
                                 uint32_t row_group) {
    const auto text = duckdb::LogicalType::VARCHAR;
    const auto map_type = duckdb::LogicalType::MAP(text, text);
    for (size_t s = 0; s != 2; ++s) {
      AddSegment(docs_per_segment, [&](auto& doc, size_t row) {
        WriteValue(doc, kMap, map_type,
                   duckdb::Value::MAP(text, text, {duckdb::Value{"message"}},
                                      {duckdb::Value{TemplatedLine(row)}}));
      });
    }
    std::vector<std::string> removed;
    for (size_t row = 0; deletes && row < 2 * docs_per_segment; row += 10) {
      removed.emplace_back(absl::StrCat("doc-", row));
    }
    RemoveTerms(*_writer, kIdField, removed);
    _merge_columns = Lz4Column(kMap);
    const auto out = MemoryDir();
    std::span<const irs::MergeUnit> units;
    const auto merged = Merge(out, row_group, 4, &units);
    ASSERT_NE(nullptr, merged);
    ASSERT_LT(1, UnitsOf(units, MergeUnitKind::Column, kMap).size());
    EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
    const auto* col = merged->Column(kMap);
    ASSERT_NE(nullptr, col);
    ASSERT_NE(nullptr, col->Child());
    const auto& values = col->Child()->StructField(1);
    const auto blocks = DictionariesByBlock(merged->Base().Reader(), values);
    ASSERT_LT(3, blocks.size());
    const auto quarter = blocks.size() / 4;
    EXPECT_TRUE(std::any_of(blocks.begin(), blocks.begin() + quarter,
                            [](const auto& d) { return d == "local"; }))
      << ::testing::PrintToString(blocks);
    EXPECT_TRUE(std::any_of(blocks.end() - quarter, blocks.end(),
                            [](const auto& d) { return d == "local"; }))
      << ::testing::PrintToString(blocks);
    ExpectGathersMatchScans(*merged, kMap);
  }
};

TEST_F(NestedTextSplitTest, LeavesTrainInEveryPart) {
  ExpectEveryLeafPartTrains(30000, true, 8192);
}

TEST_F(ColumnSplitTest, NestedColumnsSplitIntoRowRanges) {
  constexpr irs::field_id kMap = kFirstColumn;
  constexpr irs::field_id kNested = kFirstColumn + 1;
  constexpr irs::field_id kRecord = kFirstColumn + 2;
  constexpr irs::field_id kDistinct = kFirstColumn + 3;
  constexpr irs::field_id kRecords = kFirstColumn + 4;
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto ints = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
  const auto map_type = duckdb::LogicalType::MAP(text, text);
  const auto nested_type = duckdb::LogicalType::LIST(ints);
  const auto record_type =
    duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::INTEGER},
                                 {"tags", duckdb::LogicalType::LIST(text)}});
  const auto distinct_type =
    duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);
  const auto records_type = duckdb::LogicalType::LIST(record_type);
  const auto fill = [&](auto& doc, size_t row) {
    if (row % 11 != 4) {
      std::vector<duckdb::Value> keys;
      std::vector<duckdb::Value> values;
      for (size_t k = 0; k != row % 4; ++k) {
        keys.emplace_back(absl::StrCat("key", k));
        values.emplace_back(absl::StrCat("service-", row % 7, "-", k));
      }
      WriteValue(
        doc, kMap, map_type,
        duckdb::Value::MAP(text, text, std::move(keys), std::move(values)));
    }
    std::vector<duckdb::Value> outer;
    for (size_t i = 0; i != row % 3; ++i) {
      std::vector<duckdb::Value> inner;
      for (size_t j = 0; j != (row + i) % 4; ++j) {
        inner.push_back(duckdb::Value::INTEGER(
          static_cast<int32_t>((row * 31 + i * 7 + j) % 1000)));
      }
      outer.push_back(row % 13 == i
                        ? duckdb::Value{ints}
                        : duckdb::Value::LIST(duckdb::LogicalType::INTEGER,
                                              std::move(inner)));
    }
    WriteValue(doc, kNested, nested_type,
               duckdb::Value::LIST(ints, std::move(outer)));
    std::vector<duckdb::Value> tags;
    for (size_t t = 0; t != row % 3; ++t) {
      tags.emplace_back(absl::StrCat("tag", (row + t) % 5));
    }
    WriteValue(doc, kRecord, record_type,
               duckdb::Value::STRUCT(
                 {{"a", duckdb::Value::INTEGER(static_cast<int32_t>(row % 9))},
                  {"tags", duckdb::Value::LIST(text, std::move(tags))}}));
    WriteValue(doc, kDistinct, distinct_type,
               duckdb::Value::LIST(
                 duckdb::LogicalType::BIGINT,
                 {duckdb::Value::BIGINT(static_cast<int64_t>(row)),
                  duckdb::Value::BIGINT(static_cast<int64_t>(row * 3))}));
    if (row % 17 == 5) {
      return;
    }
    std::vector<duckdb::Value> records;
    for (size_t i = 0; i != row % 4; ++i) {
      const auto n = row + i;
      if (n % 19 == 0) {
        records.emplace_back(record_type);
        continue;
      }
      std::vector<duckdb::Value> items;
      for (size_t t = 0; t != n % 3; ++t) {
        items.emplace_back(absl::StrCat("item", (n * 5 + t) % 11));
      }
      records.push_back(duckdb::Value::STRUCT(
        {{"a", duckdb::Value::INTEGER(static_cast<int32_t>(n % 700))},
         {"tags", n % 23 == 0 ? duckdb::Value{duckdb::LogicalType::LIST(text)}
                              : duckdb::Value::LIST(text, std::move(items))}}));
    }
    WriteValue(doc, kRecords, records_type,
               duckdb::Value::LIST(record_type, std::move(records)));
  };
  for (size_t s = 0; s != 3; ++s) {
    AddSegment(3000, fill);
  }
  std::vector<std::string> removed;
  for (size_t row = 0; row < 9000; row += 13) {
    removed.emplace_back(absl::StrCat("doc-", row));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged = Merge(out, 256, 16, &units);
  ASSERT_NE(nullptr, merged);
  for (const auto id : {kMap, kNested, kRecord, kDistinct, kRecords}) {
    SCOPED_TRACE(id);
    EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, id).size());
  }
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
  for (const auto id : {kMap, kNested, kRecord, kDistinct, kRecords}) {
    SCOPED_TRACE(id);
    ExpectGathersMatchScans(*merged, id);
  }
}

TEST_F(ColumnSplitTest, ColumnsHoldingVariantsStayWhole) {
  constexpr irs::field_id kText = kFirstColumn;
  constexpr irs::field_id kVariant = kFirstColumn + 1;
  constexpr irs::field_id kVariants = kFirstColumn + 2;
  constexpr irs::field_id kBoxed = kFirstColumn + 3;
  constexpr size_t kSegmentRows = 3000;
  const auto variant = duckdb::LogicalType::VARIANT();
  const auto variants_type = duckdb::LogicalType::LIST(variant);
  const auto boxed_type = duckdb::LogicalType::STRUCT(
    {{"n", duckdb::LogicalType::INTEGER}, {"any", variant}});
  const auto any = [&](size_t row) {
    if (row % 7 == 2) {
      return duckdb::Value{variant};
    }
    const auto value =
      row % kSegmentRows < kSegmentRows / 2
        ? duckdb::Value::INTEGER(static_cast<int32_t>(row % 1000))
        : duckdb::Value{absl::StrCat("any-", row % 300)};
    return value.DefaultCastAs(variant);
  };
  for (size_t s = 0; s != 3; ++s) {
    AddSegment(kSegmentRows, [&](auto& doc, size_t row) {
      WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
                 duckdb::Value{TemplatedLine(row)});
      WriteValue(doc, kVariant, variant, any(row));
      std::vector<duckdb::Value> values;
      for (size_t i = 0; i != row % 4; ++i) {
        values.push_back(any(row + i));
      }
      WriteValue(doc, kVariants, variants_type,
                 row % 13 == 6
                   ? duckdb::Value{variants_type}
                   : duckdb::Value::LIST(variant, std::move(values)));
      WriteValue(
        doc, kBoxed, boxed_type,
        duckdb::Value::STRUCT(
          {{"n", duckdb::Value::INTEGER(static_cast<int32_t>(row % 9))},
           {"any", any(row + 1)}}));
    });
  }
  std::vector<std::string> removed;
  for (size_t row = 0; row < 3 * kSegmentRows; row += 13) {
    removed.emplace_back(absl::StrCat("doc-", row));
  }
  RemoveTerms(*_writer, kIdField, removed);
  auto con = irs::Runtime::Get().CreateConnection();
  const absl::Cleanup restore = [&] {
    con->Query("RESET GLOBAL variant_minimum_shredding_size");
  };
  for (const int64_t min_rows : {-1, 0}) {
    SCOPED_TRACE(min_rows);
    const auto set = con->Query(
      absl::StrCat("SET GLOBAL variant_minimum_shredding_size = ", min_rows));
    ASSERT_FALSE(set->HasError()) << set->GetError();
    const auto out = MemoryDir();
    std::span<const irs::MergeUnit> units;
    const auto merged = Merge(out, 256, 16, &units);
    ASSERT_NE(nullptr, merged);
    EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, kText).size());
    for (const auto id : {kVariant, kVariants, kBoxed}) {
      SCOPED_TRACE(id);
      EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::Column, id).size());
      EXPECT_TRUE(UnitsOf(units, MergeUnitKind::ColumnCopy, id).empty());
    }
    EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
    for (const auto id : {kVariant, kVariants, kBoxed}) {
      SCOPED_TRACE(id);
      ExpectGathersMatchScans(*merged, id);
    }
  }
}

void SetGeometryShredding(int64_t min_rows) {
  auto con = irs::Runtime::Get().CreateConnection();
  const auto set = con->Query(
    absl::StrCat("SET GLOBAL geometry_minimum_shredding_size = ", min_rows));
  ASSERT_FALSE(set->HasError()) << set->GetError();
}

void ResetGeometryShredding() {
  irs::Runtime::Get().CreateConnection()->Query(
    "RESET GLOBAL geometry_minimum_shredding_size");
}

duckdb::Value GeometryValue(std::string wkt) {
  return duckdb::Value{std::move(wkt)}.DefaultCastAs(
    duckdb::LogicalType::GEOMETRY());
}

struct GeometryRowGroups {
  size_t binary = 0;
  size_t shredded = 0;
};

GeometryRowGroups RowGroupsOf(const irs::ColumnReader& col) {
  GeometryRowGroups out;
  col.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    out.binary += sub.index == 1;
    out.shredded += sub.index == 2;
  });
  return out;
}

TEST_F(ColumnSplitTest, GeometryColumnsKeepTheRowGroupsOfEveryPart) {
  constexpr irs::field_id kShape = kFirstColumn;
  constexpr irs::field_id kShapes = kFirstColumn + 1;
  constexpr irs::field_id kPlace = kFirstColumn + 2;
  constexpr irs::field_id kPair = kFirstColumn + 3;
  constexpr size_t kSegmentRows = 3000;
  constexpr size_t kRowsWithShapes = 2400;
  const auto geometry = duckdb::LogicalType::GEOMETRY();
  const auto shapes_type = duckdb::LogicalType::LIST(geometry);
  const auto pair_type = duckdb::LogicalType::ARRAY(geometry, 2);
  const auto place_type = duckdb::LogicalType::STRUCT(
    {{"n", duckdb::LogicalType::INTEGER}, {"at", geometry}});
  const auto shape = [&](size_t row) {
    if (row % 7 == 2) {
      return duckdb::Value{geometry};
    }
    const bool mixed = row % kSegmentRows < kSegmentRows / 2;
    return GeometryValue(mixed && row % 2 == 0
                           ? absl::StrCat("LINESTRING (0 0, ", row, " 1)")
                           : absl::StrCat("POINT (", row, " ", row % 90, ")"));
  };
  for (size_t s = 0; s != 3; ++s) {
    AddSegment(kSegmentRows, [&](auto& doc, size_t row) {
      WriteValue(doc, kShape, geometry, shape(row));
      std::vector<duckdb::Value> shapes;
      const bool holds_shapes = row % kSegmentRows < kRowsWithShapes;
      for (size_t i = 0; holds_shapes && i != row % 4; ++i) {
        shapes.push_back(shape(row + i));
      }
      WriteValue(doc, kShapes, shapes_type,
                 row % 13 == 6
                   ? duckdb::Value{shapes_type}
                   : duckdb::Value::LIST(geometry, std::move(shapes)));
      WriteValue(
        doc, kPlace, place_type,
        duckdb::Value::STRUCT(
          {{"n", duckdb::Value::INTEGER(static_cast<int32_t>(row % 9))},
           {"at", shape(row)}}));
      WriteValue(doc, kPair, pair_type,
                 duckdb::Value::ARRAY(
                   geometry, {shape(row), shape(row + 9 * kSegmentRows)}));
    });
  }
  std::vector<std::string> removed;
  for (size_t row = 0; row < 3 * kSegmentRows; row += 13) {
    removed.emplace_back(absl::StrCat("doc-", row));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const absl::Cleanup restore = [] { ResetGeometryShredding(); };
  for (const int64_t min_rows : {-1, 0}) {
    SCOPED_TRACE(min_rows);
    SetGeometryShredding(min_rows);
    const auto out = MemoryDir();
    std::span<const irs::MergeUnit> units;
    const auto merged = Merge(out, 256, 16, &units);
    ASSERT_NE(nullptr, merged);
    EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
    for (const auto id : {kShape, kShapes, kPlace, kPair}) {
      SCOPED_TRACE(id);
      EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, id).size());
      ExpectGathersMatchScans(*merged, id);
    }
    for (const auto* col :
         {merged->Column(kShape), merged->Column(kShapes)->Child(),
          &merged->Column(kPlace)->StructField(1),
          merged->Column(kPair)->Child()}) {
      const auto row_groups = RowGroupsOf(*col);
      EXPECT_EQ(min_rows == 0, row_groups.binary > 1);
      EXPECT_EQ(min_rows == 0, row_groups.shredded > 1);
    }
  }
}

void ExpectBoxesMatchShapes(const irs::SegmentView& segment, irs::field_id id) {
  const auto& cs = segment.Base().Reader();
  const auto& col = *cs.Column(id);
  irs::ReadContext ctx{cs};
  auto state = col.InitScan(ctx);
  col.ForEachZone(0, col.RowCount(), [&](const auto& zone) {
    auto expected = duckdb::BaseStatistics::CreateEmpty(col.Type());
    for (auto row = zone.begin; row != zone.end;) {
      const auto take =
        std::min<uint64_t>(zone.end - row, STANDARD_VECTOR_SIZE);
      duckdb::Vector shapes{col.Type(), STANDARD_VECTOR_SIZE};
      col.Scan(state, shapes, take);
      for (uint64_t k = 0; k != take; ++k) {
        const auto shape = shapes.GetValue(k);
        if (shape.IsNull()) {
          expected.SetHasNull();
          continue;
        }
        expected.SetHasNoNull();
        duckdb::GeometryStats::Update(
          expected, duckdb::string_t{duckdb::StringValue::Get(shape)});
      }
      row += take;
    }
    EXPECT_EQ(expected.ToStruct().ToString(),
              zone.statistics->ToStruct().ToString())
      << "rows " << zone.begin << " to " << zone.end;
  });
}

TEST_F(ColumnSplitTest, GeometryMergesKeepShapesOfEveryType) {
  constexpr size_t kLongSegment = 2000;
  constexpr size_t kShortSegment = 450;
  constexpr int64_t kMinRows = 400;
  const auto geometry = duckdb::LogicalType::GEOMETRY();
  struct Column {
    std::string_view name;
    std::string_view axes;
    std::string_view open;
    size_t vertices;
    std::string_view close;
  };
  constexpr std::array kColumns = {
    Column{"POINT", "", "(", 1, ")"},
    Column{"POINT ZM", " 5 6", "(", 1, ")"},
    Column{"LINESTRING Z", " 7", "(", 3, ")"},
    Column{"POLYGON M", " 8", "((", 4, "))"},
    Column{"MULTIPOINT", "", "(", 2, ")"},
    Column{"MULTILINESTRING ZM", " 1 2", "((0 0 1 2, 1 1 1 2), (", 2, "))"},
    Column{"MULTIPOLYGON", "", "(((", 4, ")))"},
  };
  constexpr irs::field_id kChanging = kFirstColumn + kColumns.size();
  const auto shape = [&](const Column& column, size_t row) {
    auto wkt = absl::StrCat(column.name, " ", column.open);
    for (size_t v = 0; v != column.vertices; ++v) {
      const auto x = row + (v + 1 == column.vertices ? 0 : v);
      absl::StrAppend(&wkt, v == 0 ? "" : ", ", x, " ", x % 90, column.axes);
    }
    return GeometryValue(absl::StrCat(wkt, column.close));
  };
  SetGeometryShredding(kMinRows);
  const absl::Cleanup restore = [] { ResetGeometryShredding(); };
  FlushRowGroups(700);
  std::vector<std::string> removed;
  for (const auto rows : {kLongSegment, kShortSegment, kLongSegment}) {
    const auto first = _next;
    AddSegment(rows, [&](auto& doc, size_t row) {
      for (size_t c = 0; c != kColumns.size(); ++c) {
        if (row % 11 != c) {
          WriteValue(doc, kFirstColumn + c, geometry, shape(kColumns[c], row));
        }
      }
      WriteValue(doc, kChanging, geometry,
                 shape(kColumns[(row - first) / 900 % 3 * 2], row));
    });
    for (auto row = first; rows == kLongSegment && row < _next; row += 13) {
      removed.emplace_back(absl::StrCat("doc-", row));
    }
  }
  RemoveTerms(*_writer, kIdField, removed);
  for (const size_t threads : {1, 16}) {
    SCOPED_TRACE(threads);
    const auto out = MemoryDir();
    const auto merged = Merge(out, 512, threads);
    ASSERT_NE(nullptr, merged);
    EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
    for (auto id = kFirstColumn; id <= kChanging; ++id) {
      SCOPED_TRACE(id);
      const auto row_groups = RowGroupsOf(*merged->Column(id));
      EXPECT_LT(0, row_groups.shredded);
      if (threads == 1) {
        EXPECT_EQ(id == kChanging, row_groups.binary > 1);
      }
      ExpectBoxesMatchShapes(*merged, id);
      ExpectGathersMatchScans(*merged, id);
    }
  }
}

using Block = std::tuple<uint64_t, uint64_t, duckdb::CompressionType>;

std::vector<Block> BlocksOf(const irs::SegmentView& segment, irs::field_id id) {
  std::vector<Block> out;
  for (const auto& block : segment.Column(id)->DataBlocks()) {
    out.emplace_back(block.tuple_count, block.byte_size, block.codec->type);
  }
  return out;
}

bool HoldsBlocksOf(const irs::SegmentView& merged,
                   const irs::SegmentView& input, irs::field_id id) {
  const auto blocks = BlocksOf(merged, id);
  const auto copied = BlocksOf(input, id);
  return !copied.empty() && absl::c_search(blocks, copied) != blocks.end();
}

class ColumnCopyTest : public ColumnSplitTest {
 protected:
  static constexpr uint32_t kRowGroup = 256;
  static constexpr size_t kEligibleRows = 10 * kRowGroup;
  static constexpr irs::field_id kNumber = kFirstColumn;
  static constexpr irs::field_id kReal = kFirstColumn + 1;
  static constexpr irs::field_id kText = kFirstColumn + 2;
  static constexpr irs::field_id kFlag = kFirstColumn + 3;
  static constexpr irs::field_id kList = kFirstColumn + 4;
  static constexpr irs::field_id kConstant = kFirstColumn + 5;

  static double RandomReal(size_t row) {
    std::mt19937_64 rng{row};
    return static_cast<double>(rng() % 1000000007) / 977.0;
  }

  static void FillRow(irs::SegmentWriter::Batch& doc, size_t row) {
    WriteValue(doc, kNumber, duckdb::LogicalType::BIGINT,
               duckdb::Value::BIGINT(static_cast<int64_t>(row * 3)));
    WriteValue(doc, kReal, duckdb::LogicalType::DOUBLE,
               duckdb::Value::DOUBLE(RandomReal(row)));
    WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
               duckdb::Value{absl::StrCat("value-", row % 700)});
    WriteValue(doc, kFlag, duckdb::LogicalType::BOOLEAN,
               duckdb::Value::BOOLEAN(row % 3 == 0));
    WriteValue(doc, kConstant, duckdb::LogicalType::INTEGER,
               duckdb::Value::INTEGER(7));
  }

  static void FillRowWithNulls(irs::SegmentWriter::Batch& doc, size_t row) {
    if (row % 7 != 3) {
      WriteValue(doc, kNumber, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT(static_cast<int64_t>(row * 3)));
    }
    WriteValue(doc, kReal, duckdb::LogicalType::DOUBLE,
               duckdb::Value::DOUBLE(RandomReal(row)));
    WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
               duckdb::Value{absl::StrCat("value-", row % 700)});
    WriteValue(doc, kFlag, duckdb::LogicalType::BOOLEAN,
               duckdb::Value::BOOLEAN(row % 3 == 0));
    WriteValue(doc, kList,
               duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER),
               duckdb::Value::LIST(
                 duckdb::LogicalType::INTEGER,
                 {duckdb::Value::INTEGER(static_cast<int32_t>(row % 5))}));
  }

  template<typename Fill>
  SegmentPtr MergeWritten(const tests::IndexDir& dir, Fill&& fill) {
    for (size_t s = 0; s != 5; ++s) {
      AddSegment(600, fill);
    }
    TakeSnapshot();
    return MergeSegments(dir, {_inputs.end() - 5, _inputs.end()}, kRowGroup);
  }

  SegmentPtr MergeWritten(const tests::IndexDir& dir) {
    return MergeWritten(dir, FillRow);
  }

  std::vector<const irs::SegmentView*> Fresh(size_t count) {
    TakeSnapshot();
    return {_inputs.end() - static_cast<ptrdiff_t>(count), _inputs.end()};
  }

  static constexpr uint32_t kTrainedRowGroup = 16384;
  static constexpr uint32_t kTrainingRowGroup = 8192;

  SegmentPtr TrainedSegment(const tests::IndexDir& dir, size_t rows = 60000) {
    AddSegment(rows, [](auto& doc, size_t row) {
      WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
                 duckdb::Value{TemplatedLine(row)});
    });
    _merge_columns = Lz4Column(kText);
    auto merged = MergeSegments(dir, Fresh(1), kTrainedRowGroup);
    const auto dictionaries = DictionariesByBlock(*merged, kText);
    EXPECT_TRUE(absl::c_linear_search(dictionaries, "local"))
      << ::testing::PrintToString(dictionaries);
    return merged;
  }
};

TEST_F(ColumnCopyTest, MergeWrittenInputsCopyTheirBlocks) {
  const auto dir_a = MemoryDir();
  const auto dir_b = MemoryDir();
  const auto out = MemoryDir();
  const auto a = MergeWritten(dir_a);
  const auto b = MergeWritten(dir_b);
  std::span<const irs::MergeUnit> units;
  const auto merged =
    MergeSegments(out, {a.get(), b.get()}, kRowGroup, 1, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
  for (const auto id : {kNumber, kReal, kText, kFlag, kConstant}) {
    SCOPED_TRACE(id);
    EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::ColumnCopy, id).size());
    EXPECT_TRUE(UnitsOf(units, MergeUnitKind::Column, id).empty());
    auto expected = BlocksOf(*a, id);
    std::ranges::copy(BlocksOf(*b, id), std::back_inserter(expected));
    EXPECT_EQ(expected, BlocksOf(*merged, id));
  }
}

TEST_F(ColumnCopyTest, CopiedColumnsKeepTheirNulls) {
  const auto dir_a = MemoryDir();
  const auto dir_b = MemoryDir();
  const auto out = MemoryDir();
  const auto a = MergeWritten(dir_a);
  const auto b = MergeWritten(dir_b, FillRowWithNulls);
  ASSERT_TRUE(b->Column(kNumber)->HasValidity());
  std::span<const irs::MergeUnit> units;
  const auto merged =
    MergeSegments(out, {a.get(), b.get()}, kRowGroup, 1, &units);
  ASSERT_NE(nullptr, merged);
  for (const auto id : {kNumber, kText}) {
    EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::ColumnCopy, id).size()) << id;
  }
  EXPECT_TRUE(UnitsOf(units, MergeUnitKind::ColumnCopy, kList).empty());
  EXPECT_TRUE(merged->Column(kNumber)->HasValidity());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
}

TEST_F(ColumnCopyTest, CopiesSitBesideSplitEncodedRanges) {
  FlushRowGroups(kRowGroup);
  const auto dir_a = MemoryDir();
  const auto dir_b = MemoryDir();
  const auto out = MemoryDir();
  const auto a = MergeWritten(dir_a);
  const auto b = MergeWritten(dir_b);
  std::vector<std::string> removed;
  for (size_t s = 0; s != 3; ++s) {
    AddSegment(900, FillRow);
    removed.emplace_back(absl::StrCat("doc-", _next - 1));
  }
  RemoveTerms(*_writer, kIdField, removed);
  auto inputs = Fresh(3);
  inputs.insert(inputs.begin(), a.get());
  inputs.push_back(b.get());
  std::span<const irs::MergeUnit> units;
  const auto merged = MergeSegments(out, inputs, kRowGroup, 16, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ(5, UnitsOf(units, MergeUnitKind::ColumnCopy, kReal).size());
  EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, kReal).size());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
}

TEST_F(ColumnCopyTest, CopiesKeepTheirRowGroupsBetweenReencodedInputs) {
  const auto dir_a = MemoryDir();
  const auto out = MemoryDir();
  const auto a = MergeWritten(dir_a, FillRowWithNulls);
  const auto kept = a->Base().Reader().RowGroupStarts();
  ASSERT_FALSE(kept.empty());
  constexpr uint64_t kSmall = 100;
  AddSegment(kSmall, FillRowWithNulls);
  AddSegment(kSmall, FillRowWithNulls);
  auto inputs = Fresh(2);
  inputs.insert(inputs.begin() + 1, a.get());
  std::span<const irs::MergeUnit> units;
  const auto merged = MergeSegments(out, inputs, kRowGroup, 16, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::ColumnCopy, kReal).size());
  EXPECT_LT(1, UnitsOf(units, MergeUnitKind::Column, kList).size());
  std::vector<uint64_t> expected{0};
  for (const auto start : kept) {
    expected.push_back(kSmall + start);
  }
  expected.push_back(kSmall + a->LiveDocs());
  const auto starts = merged->Base().Reader().RowGroupStarts();
  EXPECT_EQ(expected, std::vector<uint64_t>(starts.begin(), starts.end()));
  EXPECT_EQ("", RowGroupMisfit(*merged, kRowGroup));
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
}

constexpr uint64_t kCopyCostDivisor = 10;
constexpr double kEncodeCostPerRow = 0.3;
constexpr uint64_t kRangesPerThread = 4;

uint64_t EncodeCost(uint64_t bytes, uint64_t rows) {
  return bytes +
         static_cast<uint64_t>(static_cast<double>(rows) * kEncodeCostPerRow);
}

TEST_F(ColumnCopyTest, StretchesBetweenCopiesCostTheirOwnInputs) {
  constexpr size_t kThreads = 4;
  const auto dense = [](auto& doc, size_t row) {
    std::mt19937_64 rng{row};
    WriteValue(doc, kNumber, duckdb::LogicalType::BIGINT,
               duckdb::Value::BIGINT(static_cast<int64_t>(rng())));
  };
  FlushRowGroups(kRowGroup);
  AddSegment(kEligibleRows, dense);
  AddSegment(kEligibleRows, dense);
  std::vector<std::string> removed;
  for (size_t row = _next - kEligibleRows; row < _next; row += 9) {
    removed.emplace_back(absl::StrCat("doc-", row));
  }
  RemoveTerms(*_writer, kIdField, removed);
  AddSegment(kEligibleRows, dense);
  AddSegment(4 * kRowGroup, [](auto& doc, size_t row) {
    if (row % 16 == 0) {
      WriteValue(doc, kNumber, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT(static_cast<int64_t>(row)));
    }
  });
  const auto inputs = Fresh(4);
  std::vector<uint64_t> rows;
  std::vector<uint64_t> bytes;
  for (const auto* input : inputs) {
    const auto* cs = &input->Base().Reader();
    ASSERT_EQ(1, cs->Columns().size());
    rows.push_back(input->LiveDocs());
    bytes.push_back(irs::StoredBytes(*cs->Column(kNumber)));
  }
  const uint64_t dense_cost = EncodeCost(bytes[1], rows[1]);
  const uint64_t target =
    (bytes[0] / kCopyCostDivisor + dense_cost + bytes[2] / kCopyCostDivisor +
     bytes[3] / kCopyCostDivisor) /
    (kRangesPerThread * kThreads);
  std::vector<MergeUnitKind> kinds;
  std::vector<uint64_t> costs;
  const auto copy = [&](uint64_t input_bytes) {
    kinds.push_back(MergeUnitKind::ColumnCopy);
    costs.push_back(input_bytes / kCopyCostDivisor);
  };
  const auto stretch = [&](uint64_t cost, uint64_t stretch_rows) {
    const uint64_t row_groups = (stretch_rows + kRowGroup - 1) / kRowGroup;
    const uint64_t parts =
      cost <= target ? 1 : std::min((cost + target - 1) / target, row_groups);
    kinds.insert(kinds.end(), parts, MergeUnitKind::Column);
    costs.insert(costs.end(), parts, cost / parts);
    return parts;
  };
  copy(bytes[0]);
  const auto dense_parts = stretch(dense_cost, rows[1]);
  copy(bytes[2]);
  copy(bytes[3]);
  ASSERT_LT(1, dense_parts);
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged = MergeSegments(out, inputs, kRowGroup, kThreads, &units);
  ASSERT_NE(nullptr, merged);
  std::vector<MergeUnitKind> planned_kinds;
  std::vector<uint64_t> planned_costs;
  for (const auto& unit : units) {
    if (unit.kind != MergeUnitKind::Column &&
        unit.kind != MergeUnitKind::ColumnCopy) {
      continue;
    }
    EXPECT_EQ(kNumber, unit.id);
    EXPECT_EQ(planned_kinds.size(), unit.part);
    planned_kinds.push_back(unit.kind);
    planned_costs.push_back(unit.cost);
  }
  EXPECT_EQ(kinds, planned_kinds);
  EXPECT_EQ(costs, planned_costs);
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
}

TEST_F(ColumnCopyTest, CheapNeighbouringRangesShareAPart) {
  constexpr size_t kThreads = 4;
  const auto dense = [](auto& doc, size_t row) {
    std::mt19937_64 rng{row};
    WriteValue(doc, kNumber, duckdb::LogicalType::BIGINT,
               duckdb::Value::BIGINT(static_cast<int64_t>(rng())));
  };
  const auto sparse = [](auto& doc, size_t row) {
    if (row % 16 == 0) {
      WriteValue(doc, kNumber, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT(static_cast<int64_t>(row)));
    }
  };
  FlushRowGroups(kRowGroup);
  AddSegment(kEligibleRows, dense);
  AddSegment(kEligibleRows, dense);
  std::vector<std::string> removed;
  for (size_t row = _next - kEligibleRows; row < _next; row += 9) {
    removed.emplace_back(absl::StrCat("doc-", row));
  }
  RemoveTerms(*_writer, kIdField, removed);
  AddSegment(4 * kRowGroup, sparse);
  AddSegment(4 * kRowGroup, sparse);
  const auto inputs = Fresh(4);
  std::vector<uint64_t> rows;
  std::vector<uint64_t> bytes;
  for (const auto* input : inputs) {
    const auto* cs = &input->Base().Reader();
    ASSERT_EQ(1, cs->Columns().size());
    rows.push_back(input->LiveDocs());
    bytes.push_back(irs::StoredBytes(*cs->Column(kNumber)));
  }
  const uint64_t dense_cost = EncodeCost(bytes[1], rows[1]);
  const uint64_t target =
    (bytes[0] / kCopyCostDivisor + dense_cost + bytes[2] / kCopyCostDivisor +
     bytes[3] / kCopyCostDivisor) /
    (kRangesPerThread * kThreads);
  struct Range {
    MergeUnitKind kind;
    uint64_t cost;
  };
  std::vector<Range> ranges{
    {MergeUnitKind::ColumnCopy, bytes[0] / kCopyCostDivisor}};
  const uint64_t row_groups = (rows[1] + kRowGroup - 1) / kRowGroup;
  const uint64_t pieces =
    dense_cost <= target
      ? 1
      : std::min((dense_cost + target - 1) / target, row_groups);
  ranges.insert(ranges.end(), pieces,
                {MergeUnitKind::Column, dense_cost / pieces});
  ranges.push_back({MergeUnitKind::ColumnCopy, bytes[2] / kCopyCostDivisor});
  ranges.push_back({MergeUnitKind::ColumnCopy, bytes[3] / kCopyCostDivisor});
  std::vector<MergeUnitKind> kinds;
  std::vector<uint64_t> costs;
  for (const auto& [kind, cost] : ranges) {
    if (kinds.empty() || costs.back() + cost > target) {
      kinds.push_back(kind);
      costs.push_back(cost);
      continue;
    }
    costs.back() += cost;
    if (kind == MergeUnitKind::Column) {
      kinds.back() = kind;
    }
  }
  ASSERT_LT(kinds.size(), ranges.size());
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged = MergeSegments(out, inputs, kRowGroup, kThreads, &units);
  ASSERT_NE(nullptr, merged);
  std::vector<MergeUnitKind> planned_kinds;
  std::vector<uint64_t> planned_costs;
  for (const auto& unit : units) {
    if (unit.kind != MergeUnitKind::Column &&
        unit.kind != MergeUnitKind::ColumnCopy) {
      continue;
    }
    EXPECT_EQ(kNumber, unit.id);
    EXPECT_EQ(planned_kinds.size(), unit.part);
    planned_kinds.push_back(unit.kind);
    planned_costs.push_back(unit.cost);
  }
  EXPECT_EQ(kinds, planned_kinds);
  EXPECT_EQ(costs, planned_costs);
  for (const auto input : {0, 2, 3}) {
    EXPECT_TRUE(HoldsBlocksOf(*merged, *inputs[input], kNumber)) << input;
  }
  EXPECT_EQ("", RowGroupMisfit(*merged, kRowGroup));
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
}

TEST_F(ColumnCopyTest, ReencodedTextCopiesTrainTheirSegments) {
  FlushRowGroups(kTrainingRowGroup);
  for (size_t s = 0; s != 2; ++s) {
    AddSegment(70000, [](auto& doc, size_t row) {
      WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
                 duckdb::Value{TemplatedLine(row)});
    });
  }
  _merge_columns = Lz4Column(kText);
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged = Merge(out, kTrainingRowGroup, 1, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::ColumnCopy, kText).size());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
  const auto dictionaries = DictionariesByBlock(*merged, kText);
  EXPECT_TRUE(absl::c_linear_search(dictionaries, "local"))
    << ::testing::PrintToString(dictionaries);
}

TEST_F(ColumnCopyTest, InputsThatCannotBeCopiedAreReencoded) {
  FlushRowGroups(kRowGroup);
  const auto dir_a = MemoryDir();
  const auto out = MemoryDir();
  const auto a = MergeWritten(dir_a);
  AddSegment(kEligibleRows, FillRow);
  std::vector<std::string> removed;
  for (size_t row = _next - kEligibleRows; row < _next; row += 9) {
    removed.emplace_back(absl::StrCat("doc-", row));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const size_t last = _next + kEligibleRows - 1;
  AddSegment(kEligibleRows, [last](auto& doc, size_t row) {
    if (row != last) {
      FillRow(doc, row);
    }
  });
  AddSegment(kRowGroup - 1, FillRow);
  AddSegment(kEligibleRows, [](auto& doc, size_t row) {
    WriteValue(doc, kNumber, duckdb::LogicalType::BIGINT,
               duckdb::Value::BIGINT(static_cast<int64_t>(row)));
  });
  AddSegment(kEligibleRows, FillRow);
  auto inputs = Fresh(5);
  const WithoutColumnStore storeless{*inputs[4]};
  inputs[4] = &storeless;
  inputs.insert(inputs.begin(), a.get());
  std::span<const irs::MergeUnit> units;
  const auto merged = MergeSegments(out, inputs, kRowGroup, 1, &units);
  ASSERT_NE(nullptr, merged);
  for (const auto id : {kText, kNumber}) {
    SCOPED_TRACE(id);
    EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::Column, id).size());
    EXPECT_TRUE(UnitsOf(units, MergeUnitKind::ColumnCopy, id).empty());
    EXPECT_TRUE(HoldsBlocksOf(*merged, *inputs[0], id));
    EXPECT_TRUE(HoldsBlocksOf(*merged, *inputs[2], id));
  }
  EXPECT_TRUE(HoldsBlocksOf(*merged, *inputs[4], kNumber));
  EXPECT_EQ("", RowGroupMisfit(*merged, kRowGroup));
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
}

TEST_F(ColumnCopyTest, NestedSketchedAndOptionlessColumnsAreNotCopied) {
  const auto dir_a = MemoryDir();
  const auto a = MergeWritten(dir_a, FillRowWithNulls);
  _merge_columns = [](irs::field_id id) {
    return irs::ColumnOptions{.distinct = id == kNumber
                                            ? irs::DistinctStats::Exact
                                            : irs::DistinctStats::None};
  };
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged = MergeSegments(out, {a.get()}, kRowGroup, 1, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_TRUE(UnitsOf(units, MergeUnitKind::ColumnCopy, kNumber).empty());
  EXPECT_TRUE(UnitsOf(units, MergeUnitKind::ColumnCopy, kList).empty());
  EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::ColumnCopy, kReal).size());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
  _with_options = false;
  const auto bare = MemoryDir();
  ASSERT_NE(nullptr, MergeSegments(bare, {a.get()}, kRowGroup, 1, &units));
  EXPECT_EQ(0, std::ranges::count(units, MergeUnitKind::ColumnCopy,
                                  &irs::MergeUnit::kind));
}

void AddBlocks(const irs::ColumnReader& col, std::vector<Block>& out) {
  for (const auto& block : col.DataBlocks()) {
    out.emplace_back(block.tuple_count, block.byte_size, block.codec->type);
  }
  col.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    AddBlocks(sub.column, out);
  });
}

TEST_F(ColumnCopyTest, GeometryRowGroupsAreCopiedWhateverTheSettingIs) {
  constexpr irs::field_id kPoint = kFirstColumn;
  constexpr irs::field_id kRepeated = kFirstColumn + 1;
  constexpr irs::field_id kRuns = kFirstColumn + 2;
  constexpr irs::field_id kPair = kFirstColumn + 3;
  const auto geometry = duckdb::LogicalType::GEOMETRY();
  const auto pair_type = duckdb::LogicalType::ARRAY(geometry, 2);
  const auto fill = [&](auto& doc, size_t row) {
    const auto point =
      GeometryValue(absl::StrCat("POINT (", row, " ", row % 90, ")"));
    WriteValue(doc, kPoint, geometry, point);
    WriteValue(doc, kRepeated, geometry,
               GeometryValue(absl::StrCat("POINT (", row % 50, " 1)")));
    WriteValue(doc, kRuns, geometry,
               row % 600 < 300 ? point
                               : GeometryValue(absl::StrCat("LINESTRING (0 0, ",
                                                            row, " 1)")));
    WriteValue(doc, kPair, pair_type,
               duckdb::Value::ARRAY(geometry, {point, point}));
  };
  const absl::Cleanup restore = [] { ResetGeometryShredding(); };
  for (const int64_t written : {-1, 0}) {
    SCOPED_TRACE(written);
    SetGeometryShredding(written);
    const auto dir_a = MemoryDir();
    const auto dir_b = MemoryDir();
    const auto a = MergeWritten(dir_a, fill);
    const auto b = MergeWritten(dir_b, fill);
    EXPECT_EQ(written == 0, RowGroupsOf(*a->Column(kPoint)).shredded != 0);
    for (const int64_t merged_with : {-1, 0}) {
      SCOPED_TRACE(merged_with);
      SetGeometryShredding(merged_with);
      const auto out = MemoryDir();
      std::span<const irs::MergeUnit> units;
      const auto merged =
        MergeSegments(out, {a.get(), b.get()}, kRowGroup, 1, &units);
      ASSERT_NE(nullptr, merged);
      EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
      for (const auto id : {kPoint, kRepeated, kRuns, kPair}) {
        SCOPED_TRACE(id);
        EXPECT_FALSE(UnitsOf(units, MergeUnitKind::ColumnCopy, id).empty());
        EXPECT_TRUE(UnitsOf(units, MergeUnitKind::Column, id).empty());
        std::vector<Block> expected;
        AddBlocks(*a->Column(id), expected);
        AddBlocks(*b->Column(id), expected);
        std::vector<Block> actual;
        AddBlocks(*merged->Column(id), actual);
        EXPECT_EQ(expected, actual);
      }
    }
  }
}

TEST_F(ColumnCopyTest, FinishedGeometryRowGroupsAreCopied) {
  constexpr irs::field_id kPoint = kFirstColumn;
  constexpr irs::field_id kLine = kFirstColumn + 1;
  constexpr irs::field_id kChanging = kFirstColumn + 2;
  const auto geometry = duckdb::LogicalType::GEOMETRY();
  const auto fill = [&](auto& doc, size_t row) {
    const auto point =
      GeometryValue(absl::StrCat("POINT (", row, " ", row % 90, ")"));
    const auto line = GeometryValue(
      absl::StrCat("LINESTRING (0 0, ", row, " 1, ", row % 90, " 2)"));
    if (row % 5 != 1) {
      WriteValue(doc, kPoint, geometry, point);
    }
    WriteValue(doc, kLine, geometry, line);
    WriteValue(doc, kChanging, geometry,
               row / 400 % 2 == 0 || row % 2 == 0 ? point : line);
  };
  SetGeometryShredding(0);
  const absl::Cleanup restore = [] { ResetGeometryShredding(); };
  const auto dir_a = MemoryDir();
  const auto dir_b = MemoryDir();
  const auto a = MergeWritten(dir_a, fill);
  const auto b = MergeWritten(dir_b, fill);
  for (const size_t threads : {1, 16}) {
    SCOPED_TRACE(threads);
    const auto out = MemoryDir();
    std::span<const irs::MergeUnit> units;
    const auto merged =
      MergeSegments(out, {a.get(), b.get()}, kRowGroup, threads, &units);
    ASSERT_NE(nullptr, merged);
    EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
    for (const auto id : {kPoint, kLine, kChanging}) {
      SCOPED_TRACE(id);
      EXPECT_FALSE(UnitsOf(units, MergeUnitKind::ColumnCopy, id).empty());
      EXPECT_TRUE(UnitsOf(units, MergeUnitKind::Column, id).empty());
      std::vector<Block> expected;
      AddBlocks(*a->Column(id), expected);
      AddBlocks(*b->Column(id), expected);
      std::vector<Block> actual;
      AddBlocks(*merged->Column(id), actual);
      EXPECT_EQ(expected, actual);
      EXPECT_LT(1, RowGroupsOf(*merged->Column(id)).shredded);
      ExpectBoxesMatchShapes(*merged, id);
      ExpectGathersMatchScans(*merged, id);
    }
    EXPECT_LT(1, RowGroupsOf(*merged->Column(kChanging)).binary);
  }
}

class SketchedCopyTest : public ColumnCopyTest {
 protected:
  static irs::ColumnOptionsProvider NumberOptions(
    duckdb::CompressionType compression, irs::DistinctStats distinct) {
    return [=](irs::field_id id) {
      return id == kNumber ? irs::ColumnOptions{.compression = compression,
                                                .distinct = distinct}
                           : irs::ColumnOptions{};
    };
  }

  void ExpectCleanInputsCopied(irs::DistinctStats mode) {
    constexpr auto kAuto = duckdb::CompressionType::COMPRESSION_AUTO;
    constexpr auto kRaw = duckdb::CompressionType::COMPRESSION_UNCOMPRESSED;
    _writer =
      OpenWriter(_dir, WriterOptions(kRowGroup, NumberOptions(kAuto, mode)));
    const auto clean_dir = MemoryDir();
    _merge_columns = NumberOptions(kRaw, mode);
    const auto clean = MergeWritten(clean_dir);
    const auto bare_dir = MemoryDir();
    _merge_columns = NumberOptions(kRaw, irs::DistinctStats::None);
    const auto bare = MergeWritten(bare_dir);
    ASSERT_NE(nullptr, clean->Column(kNumber)->Distinct());
    ASSERT_EQ(nullptr, bare->Column(kNumber)->Distinct());
    AddSegment(900, FillRow);
    const std::vector<std::string> removed{absl::StrCat("doc-", _next - 1)};
    RemoveTerms(*_writer, kIdField, removed);
    AddSegment(100, FillRow);
    const auto fresh = Fresh(2);
    ASSERT_TRUE(fresh[0]->HasDeletes());
    ASSERT_NE(nullptr, fresh[0]->Column(kNumber)->Distinct());
    ASSERT_NE(nullptr, fresh[1]->Column(kNumber)->Distinct());
    _merge_columns = NumberOptions(kAuto, mode);
    for (const size_t threads : {1, 8}) {
      SCOPED_TRACE(threads);
      const auto out = MemoryDir();
      std::span<const irs::MergeUnit> units;
      const auto merged =
        MergeSegments(out, {clean.get(), fresh[0], bare.get(), fresh[1]},
                      kRowGroup, threads, &units);
      ASSERT_NE(nullptr, merged);
      EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::Column, kNumber).size());
      EXPECT_TRUE(UnitsOf(units, MergeUnitKind::ColumnCopy, kNumber).empty());
      EXPECT_TRUE(HoldsBlocksOf(*merged, *clean, kNumber));
      uint64_t raw_rows = 0;
      for (const auto& [rows, bytes, codec] : BlocksOf(*merged, kNumber)) {
        raw_rows += codec == kRaw ? rows : 0;
      }
      EXPECT_EQ(clean->Docs(), raw_rows);
      const auto* distinct = merged->Column(kNumber)->Distinct();
      ASSERT_NE(nullptr, distinct);
      EXPECT_EQ(merged->Docs(), distinct->total_count.load());
      auto actual = Dump(*merged);
      if (mode == irs::DistinctStats::Exact) {
        EXPECT_EQ(merged->Docs(), distinct->sample_count.load());
      } else {
        EXPECT_GT(merged->Docs(), distinct->sample_count.load());
        for (auto& column : actual.columns) {
          column.sketch_matches_values = true;
        }
      }
      EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), actual));
    }
    const auto out = MemoryDir();
    std::span<const irs::MergeUnit> units;
    const auto copied = MergeSegments(out, {clean.get()}, kRowGroup, 1, &units);
    ASSERT_NE(nullptr, copied);
    EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::ColumnCopy, kNumber).size());
    EXPECT_EQ(BlocksOf(*clean, kNumber), BlocksOf(*copied, kNumber));
    ASSERT_NE(nullptr, copied->Column(kNumber)->Distinct());
    EXPECT_EQ(clean->Column(kNumber)->Distinct()->GetCount(),
              copied->Column(kNumber)->Distinct()->GetCount());
  }
};

TEST_F(SketchedCopyTest, ExactCountsCopyTheInputsTheyReuse) {
  ExpectCleanInputsCopied(irs::DistinctStats::Exact);
}

TEST_F(SketchedCopyTest, SampledCountsCopyTheInputsTheyReuse) {
  ExpectCleanInputsCopied(irs::DistinctStats::Sampled);
}

TEST_F(ColumnCopyTest, SkippedValidityCopiesOnlyColumnsWithoutNulls) {
  const auto dir_a = MemoryDir();
  const auto dir_b = MemoryDir();
  const auto a = MergeWritten(dir_a);
  const auto b = MergeWritten(dir_b, FillRowWithNulls);
  _merge_columns = [](irs::field_id id) {
    return irs::ColumnOptions{.skip_validity = id == kNumber};
  };
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged = MergeSegments(out, {a.get()}, kRowGroup, 1, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::ColumnCopy, kNumber).size());
  EXPECT_FALSE(merged->Column(kNumber)->HasValidity());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
  const auto nulls = MemoryDir();
  ASSERT_NE(nullptr, MergeSegments(nulls, {b.get()}, kRowGroup, 1, &units));
  EXPECT_TRUE(UnitsOf(units, MergeUnitKind::ColumnCopy, kNumber).empty());
  EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::ColumnCopy, kReal).size());
}

TEST_F(ColumnCopyTest, BlocksThatPointOutsideThemselvesAreReencoded) {
  for (size_t s = 0; s != 2; ++s) {
    AddSegment(kEligibleRows, [](auto& doc, size_t row) {
      auto& cw = doc.Columns()->OpenColumn(
        kText, duckdb::LogicalType::VARCHAR,
        {.compression = duckdb::CompressionType::COMPRESSION_UNCOMPRESSED,
         .codec_params = irs::ColCodecParams{.tier = irs::WriteTier::Flush}});
      duckdb::Vector v{duckdb::LogicalType::VARCHAR, 1};
      v.SetValue(0, duckdb::Value{std::string(row % 5 == 0 ? 5000 : 10, 'q')});
      cw.Append(static_cast<uint32_t>(doc.DocId()), v, 1);
    });
  }
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged = Merge(out, kRowGroup, 1, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_TRUE(UnitsOf(units, MergeUnitKind::ColumnCopy, kText).empty());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
}

TEST_F(ColumnCopyTest, ABlockCopyStopsWithTheMerge) {
  const auto dir_a = MemoryDir();
  const auto dir_b = MemoryDir();
  const auto a = MergeWritten(dir_a);
  const auto b = MergeWritten(dir_b);
  bool stopping = false;
  size_t calls = 0;
  _progress = [&] { return !stopping || calls++ == 0; };
  _inputs = {a.get(), b.get()};
  const auto out = MemoryDir();
  const auto copies =
    UnitsOf(PrepareInputs(out, kRowGroup, 1), MergeUnitKind::ColumnCopy, kReal);
  ASSERT_FALSE(copies.empty());
  stopping = true;
  EXPECT_FALSE(RunUnit(*_plan, copies.front()));
  EXPECT_LT(1, calls);
}

TEST_F(ColumnCopyTest, AnAbortedPlanStopsItsUnits) {
  const auto dir_a = MemoryDir();
  const auto dir_b = MemoryDir();
  const auto a = MergeWritten(dir_a);
  const auto b = MergeWritten(dir_b);
  _inputs = {a.get(), b.get()};
  const auto out = MemoryDir();
  const auto units = PrepareInputs(out, kRowGroup, 1);
  ASSERT_FALSE(units.empty());
  _plan->Abort();
  for (size_t unit = 0; unit != units.size(); ++unit) {
    EXPECT_FALSE(RunUnit(*_plan, unit)) << unit;
  }
}

TEST_F(ColumnCopyTest, CopiedTextKeepsItsTrainedDictionaries) {
  const auto dir_a = MemoryDir();
  const auto dir_b = MemoryDir();
  const auto a = TrainedSegment(dir_a);
  const auto b = TrainedSegment(dir_b);
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged =
    MergeSegments(out, {a.get(), b.get()}, kTrainedRowGroup, 1, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::ColumnCopy, kText).size());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
  auto expected = BlocksOf(*a, kText);
  std::ranges::copy(BlocksOf(*b, kText), std::back_inserter(expected));
  EXPECT_EQ(expected, BlocksOf(*merged, kText));
  EXPECT_TRUE(
    absl::c_linear_search(DictionariesByBlock(*merged, kText), "local"));
}

TEST_F(ColumnCopyTest, CopiedBlocksWithAndWithoutADictionaryStayAsTheyAre) {
  const auto dir_a = MemoryDir();
  const auto dir_b = MemoryDir();
  const auto a = TrainedSegment(dir_a, 70000);
  AddSegment(35000, [](auto& doc, size_t row) {
    WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
               duckdb::Value{TemplatedLine(row)});
  });
  AddSegment(35000, [](auto& doc, size_t row) {
    WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
               duckdb::Value{absl::StrCat("value-", row % 700)});
  });
  const auto b = MergeSegments(dir_b, Fresh(2), kTrainedRowGroup);
  const auto mixed = DictionariesByBlock(*b, kText);
  ASSERT_TRUE(absl::c_linear_search(mixed, "local"))
    << ::testing::PrintToString(mixed);
  ASSERT_TRUE(absl::c_any_of(
    mixed, [](const std::string& dictionary) { return dictionary != "local"; }))
    << ::testing::PrintToString(mixed);
  const auto out = MemoryDir();
  std::span<const irs::MergeUnit> units;
  const auto merged =
    MergeSegments(out, {a.get(), b.get()}, kTrainedRowGroup, 1, &units);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ(1, UnitsOf(units, MergeUnitKind::ColumnCopy, kText).size());
  EXPECT_EQ("", FirstDifference(ExpectedMerge(_inputs), Dump(*merged)));
  auto expected = DictionariesByBlock(*a, kText);
  absl::c_copy(mixed, std::back_inserter(expected));
  EXPECT_EQ(expected, DictionariesByBlock(*merged, kText));
}

}  // namespace
