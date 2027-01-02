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
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/merge/item.hpp"
#include "iresearch/index/merge/key_merge.hpp"
#include "iresearch/index/merge/order.hpp"
#include "iresearch/index/merge/plan.hpp"
#include "iresearch/index/merge/run.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/index/merge/work.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/search/scorers/bm25.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/index/merge/support/parallel_merge.hpp"
#include "tests/iresearch/index/merge/support/segment_dump.hpp"
#include "tests/iresearch/index/merge/support/segment_gen.hpp"
#include "tests/iresearch/insert_field.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/value_chunks.hpp"

namespace {

using namespace tests::merge;
using irs::MergeUnitKind;

constexpr irs::field_id kBigint = kFirstColumn;
constexpr irs::field_id kDouble = kFirstColumn + 1;
constexpr irs::field_id kText = kFirstColumn + 2;
constexpr irs::field_id kFlag = kFirstColumn + 3;
constexpr irs::field_id kBlob = kFirstColumn + 4;
constexpr irs::field_id kList = kFirstColumn + 5;
constexpr irs::field_id kStruct = kFirstColumn + 6;
constexpr uint32_t kSmallRowGroup = 64;

irs::ColumnOptions PlainColumns(irs::field_id) { return {}; }

std::unique_ptr<Writer> MakeWriter(const tests::IndexDir& dir,
                                   uint32_t row_group_size,
                                   irs::ColumnOptionsProvider columns,
                                   std::vector<irs::SortKey> sort = {},
                                   irs::AnnFieldsByColumn anns = {}) {
  return OpenWriter(dir, WriterOptions(row_group_size, std::move(columns),
                                       std::move(sort), std::move(anns)));
}

std::vector<irs::SortKey> RandomSpec(Generator& gen) {
  constexpr irs::field_id kKeys[] = {kBigint, kDouble, kText, kFlag, kBlob};
  std::vector<irs::SortKey> spec;
  const auto keys = gen.Uniform(1, 3);
  for (size_t k = 0; k != keys; ++k) {
    spec.push_back({.column = kKeys[gen.Uniform(0, std::size(kKeys) - 1)],
                    .order = gen.Coin(0.3) ? duckdb::OrderType::DESCENDING
                                           : duckdb::OrderType::ASCENDING,
                    .null_order = gen.Coin(0.5)
                                    ? duckdb::OrderByNullType::NULLS_FIRST
                                    : duckdb::OrderByNullType::NULLS_LAST});
  }
  return spec;
}

SegmentPtr SortedMerge(const tests::IndexDir& out,
                       std::span<const irs::SegmentView* const> inputs,
                       const std::vector<irs::SortKey>* spec,
                       uint32_t row_group_size,
                       irs::ColumnOptionsProvider columns, bool& flushed,
                       size_t threads = 1, irs::ScorerPtr scorer = nullptr,
                       irs::AnnFieldsByColumn anns = {},
                       bool presorted = true) {
  irs::FunctionFieldOptions field_options{std::move(columns),
                                          tests::MakeNormColumnIdProvider(),
                                          row_group_size, std::move(anns)};
  const irs::SegmentWriterOptions options{
    .scorer = scorer,
    .field_options = &field_options,
    .sort = spec,
  };
  auto merged =
    MergeInto(out, inputs, options, threads, {}, nullptr, presorted);
  flushed = merged != nullptr;
  return merged;
}

struct BoundsCase {
  uint64_t seed;
  size_t docs;
  std::string_view bounds;
};

class SortedMergeOracleTest
  : public ::testing::TestWithParam<std::tuple<uint64_t, size_t>> {};

TEST_P(SortedMergeOracleTest, RandomSortedSegmentSets) {
  const auto [seed, threads] = GetParam();
  Generator gen{seed};
  const auto spec = RandomSpec(gen);
  const uint32_t row_group_size =
    gen.Coin(0.5) ? kSmallRowGroup : duckdb::DEFAULT_ROW_GROUP_SIZE;
  const auto dir = MemoryDir();
  auto writer = MakeWriter(dir, row_group_size, SketchedColumns);
  size_t next_id = 0;
  const auto segments = gen.Uniform(1, 6);
  for (size_t s = 0; s != segments; ++s) {
    WriteSegment(*writer, gen, RandomShape(gen), next_id, &spec);
  }
  const auto reader = writer->GetSnapshot();
  auto inputs = Segments(reader);
  if (inputs.empty()) {
    GTEST_SKIP() << "every document was deleted";
  }
  std::shuffle(inputs.begin(), inputs.end(), std::mt19937_64{seed});
  SCOPED_TRACE(absl::StrCat("seed ", seed, ", ", threads, " threads, ",
                            inputs.size(), " input segments, ", spec.size(),
                            " keys"));

  const auto expected = ExpectedSortedMerge(inputs, spec);
  for (const bool shuffled : {false, true}) {
    if (shuffled && threads == 1) {
      continue;
    }
    SCOPED_TRACE(shuffled ? "shuffled" : "scheduled");
    const ShuffledUnits shuffle{shuffled};
    const auto out = MemoryDir();
    bool flushed = false;
    const auto merged = SortedMerge(out, inputs, &spec, row_group_size,
                                    SketchedColumns, flushed, threads);
    ASSERT_EQ(expected.docs != 0, flushed);
    if (!flushed) {
      continue;
    }
    ASSERT_NE(nullptr, merged);
    EXPECT_EQ(merged->Docs(), merged->LiveDocs());
    EXPECT_EQ("", FirstDifference(expected, Dump(*merged)));
  }
}

INSTANTIATE_TEST_SUITE_P(seeds, SortedMergeOracleTest,
                         ::testing::Combine(::testing::Range<uint64_t>(0, 32),
                                            ::testing::Values(1, 2, 8)));

class UnsortedMergeOracleTest
  : public ::testing::TestWithParam<std::tuple<uint64_t, size_t>> {};

TEST_P(UnsortedMergeOracleTest, RandomUnsortedSegmentSets) {
  const auto [seed, threads] = GetParam();
  Generator gen{seed};
  auto spec = RandomSpec(gen);
  if (gen.Coin(0.5)) {
    const auto at = gen.Uniform(0, spec.size());
    spec.insert(
      spec.begin() + static_cast<ptrdiff_t>(at),
      {.column = gen.Coin(0.5) ? kList : kStruct,
       .order = gen.Coin(0.3) ? duckdb::OrderType::DESCENDING
                              : duckdb::OrderType::ASCENDING,
       .null_order = gen.Coin(0.5) ? duckdb::OrderByNullType::NULLS_FIRST
                                   : duckdb::OrderByNullType::NULLS_LAST});
  }
  const uint32_t row_group_size =
    gen.Coin(0.5) ? kSmallRowGroup : duckdb::DEFAULT_ROW_GROUP_SIZE;
  const auto dir = MemoryDir();
  auto writer = MakeWriter(dir, row_group_size, SketchedColumns);
  size_t next_id = 0;
  const auto segments = gen.Uniform(1, 6);
  for (size_t s = 0; s != segments; ++s) {
    WriteSegment(*writer, gen, RandomShape(gen), next_id);
  }
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  if (inputs.empty()) {
    GTEST_SKIP() << "every document was deleted";
  }
  SCOPED_TRACE(absl::StrCat("seed ", seed, ", ", threads, " threads, ",
                            inputs.size(), " input segments, ", spec.size(),
                            " keys"));

  const auto expected = ExpectedSortedMerge(inputs, spec);
  const auto out = MemoryDir();
  bool flushed = false;
  const auto merged =
    SortedMerge(out, inputs, &spec, row_group_size, SketchedColumns, flushed,
                threads, nullptr, {}, false);
  ASSERT_EQ(expected.docs != 0, flushed);
  if (!flushed) {
    return;
  }
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ(merged->Docs(), merged->LiveDocs());
  const auto actual = Dump(*merged);
  EXPECT_EQ(
    "", FirstDifference(AlignTies(expected, actual, *merged, spec), actual));
}

INSTANTIATE_TEST_SUITE_P(seeds, UnsortedMergeOracleTest,
                         ::testing::Combine(::testing::Range<uint64_t>(0, 32),
                                            ::testing::Values(1, 2, 8)));

class SortedFlushOracleTest : public ::testing::TestWithParam<uint64_t> {};

TEST_P(SortedFlushOracleTest, FlushedSegmentsComeOutInKeyOrder) {
  const auto seed = GetParam();
  Generator gen{seed};
  const auto spec = RandomSpec(gen);
  const uint32_t row_group_size =
    gen.Coin(0.5) ? kSmallRowGroup : duckdb::DEFAULT_ROW_GROUP_SIZE;
  const auto shape = RandomShape(gen);
  const auto plain_dir = MemoryDir();
  const auto sorted_dir = MemoryDir();
  auto plain = MakeWriter(plain_dir, row_group_size, SketchedColumns);
  auto sorted = MakeWriter(sorted_dir, row_group_size, SketchedColumns, spec);
  for (auto* writer : {plain.get(), sorted.get()}) {
    Generator docs{seed + 1000};
    size_t next_id = 0;
    WriteSegment(*writer, docs, shape, next_id);
  }
  const auto plain_reader = plain->GetSnapshot();
  const auto sorted_reader = sorted->GetSnapshot();
  const auto plain_segments = Segments(plain_reader);
  const auto sorted_segments = Segments(sorted_reader);
  SCOPED_TRACE(absl::StrCat("seed ", seed, ", ", shape.docs, " docs, ",
                            spec.size(), " keys"));
  ASSERT_EQ(plain_segments.size(), sorted_segments.size());
  for (size_t i = 0; i != plain_segments.size(); ++i) {
    const std::vector<const irs::SegmentView*> input{plain_segments[i]};
    const auto actual = Dump(*sorted_segments[i]);
    EXPECT_EQ("", FirstDifference(AlignTies(ExpectedSortedMerge(input, spec),
                                            actual, *sorted_segments[i], spec),
                                  actual));
  }
}

INSTANTIATE_TEST_SUITE_P(seeds, SortedFlushOracleTest,
                         ::testing::Range<uint64_t>(0, 64));

class SortedMergeTest : public ::testing::Test {
 protected:
  void SetUp() final {
    _writer = MakeWriter(_dir, kSmallRowGroup, PlainColumns);
  }

  void AddSegment(std::span<const int64_t> keys, bool normed = false,
                  bool with_double = true, bool with_id = true) {
    auto batch = _writer->Session();
    for (const auto key : keys) {
      auto doc = batch.Insert();
      tests::StringField id{"id", absl::StrCat("doc-", _next++)};
      id.id = kIdField;
      if (with_id) {
        tests::InsertField(doc, id);
      }
      tests::TextField<std::string> text{
        "text", absl::StrCat("all word", key % 7, " word", key % 3)};
      text.id = kTextField;
      tests::InsertField(doc, text);
      if (normed) {
        tests::TextField<std::string> norm{
          "normed",
          absl::StrCat("w", key % 5, std::string(key % 13, 'x'), " w", key % 11,
                       key % 17 == 0 ? std::string(70, 'y') : ""),
          false, irs::IndexFeatures::Norm};
        norm.id = kNormField;
        tests::InsertField(doc, norm);
      }
      WriteValue(doc, kBigint, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT(key));
      if (with_double) {
        WriteValue(doc, kDouble, duckdb::LogicalType::DOUBLE,
                   duckdb::Value::DOUBLE(static_cast<double>(key) / 7.0));
      }
      WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
                 duckdb::Value{absl::StrCat("value-", key % 300)});
    }
    _writer->Commit(batch);
  }

  std::vector<const irs::SegmentView*> Snapshot() {
    _reader = _writer->GetSnapshot();
    return Segments(_reader);
  }

  irs::MergePlan& MakePlan(const tests::IndexDir& out,
                           std::span<const irs::SegmentView* const> inputs,
                           const std::vector<irs::SortKey>& spec,
                           const irs::MergeProgress& progress = {},
                           bool presorted = true) {
    _plan.reset();
    _merged = nullptr;
    _doc_map.clear();
    for (const auto* input : inputs) {
      _doc_map.emplace_back(input);
    }
    _planned =
      PlanMerge(out, {.field_options = &_field_options, .sort = &spec});
    return _plan.emplace(out.Directory(), *_planned.tracker, _doc_map,
                         _planned.options, progress, presorted);
  }

  SegmentPtr Merged(const tests::IndexDir& out) {
    if (!_merged && _plan) {
      _merged = OpenMerged(out, _planned, *_plan);
    }
    return _merged;
  }

  std::string MergedDifference(const tests::IndexDir& out,
                               std::span<const irs::SegmentView* const> inputs,
                               const std::vector<irs::SortKey>& spec) {
    const auto merged = Merged(out);
    if (merged == nullptr) {
      return "merged segment did not open";
    }
    return FirstDifference(ExpectedSortedMerge(inputs, spec), Dump(*merged));
  }

  static size_t CountUnits(std::span<const irs::MergeUnit> units,
                           MergeUnitKind kind, irs::field_id id) {
    return absl::c_count_if(units, [&](const irs::MergeUnit& unit) {
      return unit.kind == kind && unit.id == id;
    });
  }

  static std::vector<int64_t> Keys(int64_t first, int64_t step, size_t count) {
    std::vector<int64_t> keys(count);
    for (size_t i = 0; i != count; ++i) {
      keys[i] = first + static_cast<int64_t>(i) * step;
    }
    return keys;
  }

  tests::IndexDir _dir = MemoryDir();
  std::unique_ptr<Writer> _writer;
  tests::Reader _reader;
  irs::FunctionFieldOptions _field_options{
    PlainColumns, tests::MakeNormColumnIdProvider(), kSmallRowGroup, {}};
  irs::MergeDocMap _doc_map;
  PlannedMerge _planned;
  SegmentPtr _merged;
  std::optional<irs::MergePlan> _plan;
  size_t _next = 0;
};

TEST_F(SortedMergeTest, InputsWithDisjointKeysCopyTheirBlocks) {
  AddSegment(Keys(3000, 1, 3000));
  AddSegment(Keys(0, 1, 3000));
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec);
  ASSERT_TRUE(PreparePlan(plan, 1));
  for (const auto id : {kBigint, kDouble}) {
    EXPECT_EQ(1, CountUnits(plan.Units(), MergeUnitKind::ColumnCopy, id));
    EXPECT_EQ(0, CountUnits(plan.Units(), MergeUnitKind::Column, id));
  }
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, inputs, spec));
}

TEST_F(SortedMergeTest, InterleavedInputsAreGathered) {
  AddSegment(Keys(2046, -2, 1024));
  AddSegment(Keys(2047, -2, 1024));
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{
    {{.column = kBigint, .order = duckdb::OrderType::DESCENDING}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec);
  ASSERT_TRUE(PreparePlan(plan, 4));
  EXPECT_EQ(0, CountUnits(plan.Units(), MergeUnitKind::ColumnCopy, kBigint));
  EXPECT_LT(1, CountUnits(plan.Units(), MergeUnitKind::Column, kText));
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, inputs, spec));
}

TEST_F(SortedMergeTest, CopiedInputsKeepTheirRowGroupsAfterInterleavedOnes) {
  AddSegment(Keys(0, 2, 600));
  AddSegment(Keys(1, 2, 600));
  AddSegment(Keys(2000, 1, 600));
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec);
  ASSERT_TRUE(PreparePlan(plan, 4));
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, inputs, spec));
  const auto merged = Merged(out);
  ASSERT_NE(nullptr, merged);
  const auto blocks = [](const irs::SegmentView& segment) {
    std::vector<std::tuple<uint64_t, uint64_t, irs::codecs::Kind>> out;
    for (const auto& block : segment.Column(kBigint)->DataBlocks()) {
      out.emplace_back(block.tuple_count, block.byte_size, block.codec->kind);
    }
    return out;
  };
  const auto written = blocks(*merged);
  const auto copied = blocks(*inputs[2]);
  ASSERT_FALSE(copied.empty());
  EXPECT_NE(written.end(), absl::c_search(written, copied));
  std::vector<uint64_t> expected;
  for (uint64_t start = 0; start < 1200; start += kSmallRowGroup) {
    expected.push_back(start);
  }
  for (uint64_t start = 0; start < 600; start += kSmallRowGroup) {
    expected.push_back(1200 + start);
  }
  const auto starts = merged->Base().Reader().RowGroupStarts();
  EXPECT_EQ(expected, std::vector<uint64_t>(starts.begin(), starts.end()));
  EXPECT_EQ("", RowGroupMisfit(*merged, kSmallRowGroup));
}

constexpr uint64_t kCopyCostDivisor = 10;
constexpr double kEncodeCostPerRow = 0.3;

uint64_t EncodeCost(uint64_t bytes, uint64_t rows) {
  return bytes +
         static_cast<uint64_t>(static_cast<double>(rows) * kEncodeCostPerRow);
}

uint64_t ColumnBytes(const irs::SegmentView& input, irs::field_id id) {
  const auto* col = input.Column(id);
  return col ? irs::StoredBytes(*col) : 0;
}

TEST_F(SortedMergeTest, ContiguousInputsThatCannotBeCopiedCostTheirOwnBytes) {
  AddSegment(Keys(0, 2, 600));
  AddSegment(Keys(1, 2, 600));
  AddSegment(Keys(2000, 1, 600));
  AddSegment(Keys(3000, 1, 600), false, false);
  std::vector<std::string> removed;
  for (size_t id = 1800; id < 2400; id += 7) {
    removed.push_back(absl::StrCat("doc-", id));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  ASSERT_EQ(4, inputs.size());
  ASSERT_LT(inputs[3]->LiveDocs(), inputs[3]->Docs());
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec);
  ASSERT_TRUE(PreparePlan(plan, 1));
  const auto interleaved = inputs[0]->LiveDocs() + inputs[1]->LiveDocs();
  for (const auto id : {kBigint, kDouble}) {
    SCOPED_TRACE(id);
    std::vector<MergeUnitKind> kinds;
    std::vector<uint64_t> costs;
    for (const auto& unit : plan.Units()) {
      if (unit.id != id || (unit.kind != MergeUnitKind::Column &&
                            unit.kind != MergeUnitKind::ColumnCopy)) {
        continue;
      }
      EXPECT_EQ(kinds.size(), unit.part);
      kinds.push_back(unit.kind);
      costs.push_back(unit.cost);
    }
    EXPECT_EQ((std::vector{MergeUnitKind::Column}), kinds);
    EXPECT_EQ(
      (std::vector<uint64_t>{
        EncodeCost(ColumnBytes(*inputs[0], id) + ColumnBytes(*inputs[1], id),
                   interleaved) +
          ColumnBytes(*inputs[2], id) / kCopyCostDivisor +
          EncodeCost(ColumnBytes(*inputs[3], id), inputs[3]->LiveDocs()),
      }),
      costs);
  }
  EXPECT_EQ(0, ColumnBytes(*inputs[3], kDouble));
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, inputs, spec));
}

TEST_F(SortedMergeTest, PartitionsExpandedOnSeveralThreadsGiveOneOrder) {
  AddSegment(Keys(0, 3, 3000));
  AddSegment(Keys(1, 3, 3000));
  AddSegment(Keys(2, 3, 3000));
  std::vector<std::string> removed;
  for (size_t id = 0; id < 9000; id += 5) {
    removed.push_back(absl::StrCat("doc-", id));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  irs::MergeDocMap serial_map;
  irs::MergeDocMap split_map;
  irs::MergeDocMap stopped_map;
  for (const auto* input : inputs) {
    serial_map.emplace_back(input);
    split_map.emplace_back(input);
    stopped_map.emplace_back(input);
  }
  irs::KeyOrder serial{serial_map, spec, nullptr};
  ASSERT_TRUE(OrderKeys(serial, 1));

  irs::KeyOrder split{split_map, spec, nullptr};
  ASSERT_TRUE(OrderKeys(split, 4));
  const auto ids = [](const irs::MergeOrder& order) {
    const auto inputs = order.Inputs();
    std::vector<size_t> out(inputs.size());
    for (uint64_t row = 0; row != inputs.size(); ++row) {
      out[row] = inputs[row];
    }
    return out;
  };
  EXPECT_EQ(ids(serial.Order()), ids(split.Order()));
  for (size_t i = 0; i != inputs.size(); ++i) {
    SCOPED_TRACE(i);
    EXPECT_TRUE(std::ranges::equal(serial_map[i].remap.id_map,
                                   split_map[i].remap.id_map));
    EXPECT_EQ(serial.IsolatedBegin(i), split.IsolatedBegin(i));
  }

  irs::KeyOrder stopped{stopped_map, spec, nullptr};
  EXPECT_FALSE(OrderKeys(stopped, 4, [] { return false; }));
}

TEST_F(SortedMergeTest,
       AnExpandIsChargedOnlyForTheInputsWithRowsInItsPartition) {
  constexpr size_t kPartitions = 2;
  constexpr uint64_t kLongRows = 6000;
  for (int64_t i = 0; i != 6; ++i) {
    AddSegment(Keys(i, 6, kLongRows));
  }
  for (int64_t i = 0; i != 24; ++i) {
    AddSegment(Keys(i, 24, 100));
  }
  const auto all = Snapshot();
  std::vector<const irs::SegmentView*> long_only;
  for (const auto* input : all) {
    if (input->Docs() == kLongRows) {
      long_only.push_back(input);
    }
  }
  ASSERT_EQ(6, long_only.size());
  const std::vector<irs::SortKey> spec{{.column = kBigint}};
  const auto charges = [&](std::span<const irs::SegmentView* const> inputs) {
    irs::MergeDocMap map;
    for (const auto* input : inputs) {
      map.emplace_back(input);
    }
    irs::KeyOrder order{map, spec, nullptr};
    order.Begin(kPartitions);
    const auto phases = order.Phases();
    const auto expand = static_cast<size_t>(
      absl::c_find_if(phases,
                      [](const irs::KeyOrder::Phase& phase) {
                        return phase.kind == irs::KeyOrder::PhaseKind::Expand;
                      }) -
      phases.begin());
    EXPECT_LT(expand, phases.size());
    const auto bound = order.Memory(expand, 0).open;
    std::vector<uint64_t> charged;
    for (size_t phase = 0; phase != phases.size(); ++phase) {
      for (size_t index = 0; index != phases[phase].items; ++index) {
        if (phase == expand) {
          charged.push_back(order.Memory(phase, index).open);
          EXPECT_LE(charged.back(), bound);
        }
        const auto item = order.StartItem(phase, index);
        EXPECT_TRUE(!item || RunSteps(*item, [] { return true; }));
      }
    }
    return charged;
  };
  const auto with_short = charges(all);
  const auto without_short = charges(long_only);
  ASSERT_EQ(kPartitions, with_short.size());
  ASSERT_EQ(kPartitions, without_short.size());
  EXPECT_LT(without_short[0], with_short[0]);
  EXPECT_EQ(without_short[1], with_short[1]);
}

TEST_F(SortedMergeTest, PartitionsBeyondTheRowsStartNoExpand) {
  constexpr size_t kPartitions = 8;
  AddSegment(Keys(0, 2, 2));
  AddSegment(Keys(1, 2, 2));
  const auto inputs = Snapshot();
  ASSERT_EQ(2, inputs.size());
  const std::vector<irs::SortKey> spec{{.column = kBigint}};
  irs::MergeDocMap map;
  for (const auto* input : inputs) {
    map.emplace_back(input);
  }
  irs::KeyOrder order{map, spec, nullptr};
  order.Begin(kPartitions);
  const auto phases = order.Phases();
  size_t expands = 0;
  size_t idle = 0;
  for (size_t phase = 0; phase != phases.size(); ++phase) {
    for (size_t index = 0; index != phases[phase].items; ++index) {
      const auto item = order.StartItem(phase, index);
      if (phases[phase].kind == irs::KeyOrder::PhaseKind::Expand) {
        if (item) {
          ++expands;
        } else {
          ++idle;
          EXPECT_EQ(0, order.Memory(phase, index).open) << index;
        }
      }
      if (item) {
        ASSERT_TRUE(RunSteps(*item, [] { return true; }));
      }
    }
  }
  EXPECT_EQ(kPartitions, expands + idle);
  EXPECT_LT(0, idle);
  const auto ids = order.Order().Inputs();
  ASSERT_EQ(4, ids.size());
  for (uint64_t row = 0; row != ids.size(); ++row) {
    EXPECT_EQ(row % 2, ids[row]) << row;
  }
  for (size_t i = 0; i != map.size(); ++i) {
    SCOPED_TRACE(i);
    const auto first = static_cast<irs::doc_id_t>(i);
    EXPECT_EQ((std::vector<irs::doc_id_t>{first, first + 2}),
              map[i].remap.id_map);
    EXPECT_EQ(irs::KeyOrder::kNotIsolated, order.IsolatedBegin(i));
  }
}

TEST_F(SortedMergeTest, NestedKeysProbedBackwardsKeepTheOrderOfTheirItems) {
  constexpr int64_t kInputs = 3;
  const auto list_type = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);
  for (int64_t input = 0; input != kInputs; ++input) {
    auto batch = _writer->Session();
    for (const auto key : Keys(input, kInputs, 3000)) {
      auto doc = batch.Insert();
      WriteValue(doc, kBigint, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT(key));
      WriteValue(doc, kList, list_type,
                 duckdb::Value::LIST(duckdb::LogicalType::BIGINT,
                                     {duckdb::Value::BIGINT(key)}));
    }
    _writer->Commit(batch);
  }
  const auto inputs = Snapshot();
  ASSERT_EQ(kInputs, inputs.size());
  const std::vector<irs::SortKey> by_bigint{{.column = kBigint}};
  const std::vector<irs::SortKey> by_list{{.column = kList}};
  irs::MergeDocMap bigint_map;
  irs::MergeDocMap list_map;
  for (const auto* input : inputs) {
    bigint_map.emplace_back(input);
    list_map.emplace_back(input);
  }
  irs::KeyOrder serial{bigint_map, by_bigint, nullptr};
  ASSERT_TRUE(OrderKeys(serial, 1));
  irs::KeyOrder split{list_map, by_list, nullptr};
  ASSERT_TRUE(OrderKeys(split, 4));
  const auto expected = serial.Order().Inputs();
  const auto actual = split.Order().Inputs();
  ASSERT_EQ(expected.size(), actual.size());
  for (uint64_t row = 0; row != expected.size(); ++row) {
    ASSERT_EQ(expected[row], actual[row]) << row;
  }
  for (size_t i = 0; i != inputs.size(); ++i) {
    SCOPED_TRACE(i);
    EXPECT_TRUE(
      std::ranges::equal(bigint_map[i].remap.id_map, list_map[i].remap.id_map));
  }
}

TEST_F(SortedMergeTest, UnsortedInputsAreOrderedRowByRow) {
  std::mt19937_64 gen{17};
  std::vector<std::vector<int64_t>> keys;
  for (const auto [first, count] :
       {std::pair{0, 2500}, std::pair{5000, 4100}, std::pair{20000, 700}}) {
    auto& segment = keys.emplace_back(Keys(first, 3, count));
    std::shuffle(segment.begin(), segment.end(), gen);
    AddSegment(segment);
  }
  std::vector<std::string> removed;
  for (size_t id = 0; id < _next; id += 7) {
    removed.push_back(absl::StrCat("doc-", id));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  ASSERT_EQ(keys.size(), inputs.size());
  std::vector<int64_t> live;
  for (size_t id = 0; const auto& segment : keys) {
    for (const auto key : segment) {
      if (id++ % 7 != 0) {
        live.push_back(key);
      }
    }
  }

  const std::vector<irs::SortKey> spec{
    {.column = kText},
    {.column = kBigint, .order = duckdb::OrderType::DESCENDING}};
  irs::MergeDocMap map;
  irs::MergeDocMap stopped_map;
  for (const auto* input : inputs) {
    map.emplace_back(input);
    stopped_map.emplace_back(input);
  }
  irs::KeyOrder order{map, spec, nullptr, false};
  ASSERT_TRUE(OrderKeys(order, 1));
  const auto& merged = order.Order();
  ASSERT_TRUE(merged.Permuted());
  const auto permutation = merged.Permutation();
  ASSERT_EQ(live.size(), permutation.size());

  const auto text = [](int64_t key) {
    return absl::StrCat("value-", key % 300);
  };
  auto expected = live;
  absl::c_sort(expected, [&](int64_t lhs, int64_t rhs) {
    const auto l = text(lhs);
    const auto r = text(rhs);
    return l != r ? l < r : lhs > rhs;
  });
  std::vector<int64_t> actual;
  for (const auto rank : permutation) {
    actual.push_back(live[rank]);
  }
  EXPECT_EQ(expected, actual);

  std::vector<uint32_t> row_of(permutation.size());
  for (uint32_t row = 0; row != permutation.size(); ++row) {
    row_of[permutation[row]] = row;
  }
  const auto ids = merged.Inputs();
  for (size_t id = 0, rank = 0, i = 0; i != keys.size(); ++i) {
    SCOPED_TRACE(i);
    EXPECT_EQ(irs::KeyOrder::kNotIsolated, order.IsolatedBegin(i));
    const auto& id_map = map[i].remap.id_map;
    ASSERT_EQ(keys[i].size(), id_map.size());
    for (size_t doc = 0; doc != id_map.size(); ++doc) {
      if (id++ % 7 == 0) {
        EXPECT_TRUE(irs::doc_limits::eof(id_map[doc])) << doc;
        continue;
      }
      const uint32_t row = id_map[doc];
      ASSERT_EQ(row_of[rank++], row) << doc;
      ASSERT_EQ(i, ids[row]) << doc;
    }
  }

  irs::KeyOrder stopped{stopped_map, spec, nullptr, false};
  EXPECT_FALSE(OrderKeys(stopped, 1, [] { return false; }));
}

TEST_F(SortedMergeTest, UnsortedInputsWithoutTheKeySortItAsNull) {
  std::mt19937_64 gen{23};
  auto first = Keys(0, 1, 50);
  std::shuffle(first.begin(), first.end(), gen);
  AddSegment(first, false, false);
  auto second = Keys(100, 1, 3000);
  std::shuffle(second.begin(), second.end(), gen);
  AddSegment(second);
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{
    {.column = kDouble, .null_order = duckdb::OrderByNullType::NULLS_FIRST}};
  irs::MergeDocMap map;
  for (const auto* input : inputs) {
    map.emplace_back(input);
  }
  irs::KeyOrder order{map, spec, nullptr, false};
  ASSERT_TRUE(OrderKeys(order, 1));
  const auto& merged = order.Order();
  ASSERT_TRUE(merged.Permuted());
  const auto permutation = merged.Permutation();
  const auto ids = merged.Inputs();
  ASSERT_EQ(first.size() + second.size(), permutation.size());
  for (uint32_t row = 0; row != permutation.size(); ++row) {
    SCOPED_TRACE(row);
    if (row < first.size()) {
      ASSERT_EQ(0, ids[row]);
      continue;
    }
    ASSERT_EQ(1, ids[row]);
    const auto rank = permutation[row] - first.size();
    ASSERT_EQ(100 + static_cast<int64_t>(row - first.size()), second[rank]);
  }
}

TEST_F(SortedMergeTest, UnsortedInputsLargerThanARunMergeTheirSortedRuns) {
  constexpr size_t kSizes[] = {90000, 70000, 50000};
  constexpr auto kStep = irs::kMergeStepRows;
  std::mt19937_64 gen{31};
  std::vector<std::vector<int64_t>> keys;
  for (int64_t first = 0; const auto size : kSizes) {
    auto& segment = keys.emplace_back(Keys(first++, 3, size));
    std::shuffle(segment.begin(), segment.end(), gen);
    AddSegment(segment, false, false);
  }
  std::vector<std::string> removed;
  for (size_t id = 0; id < _next; id += 7) {
    removed.push_back(absl::StrCat("doc-", id));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  ASSERT_EQ(keys.size(), inputs.size());
  std::vector<int64_t> live;
  for (size_t id = 0; const auto& segment : keys) {
    for (const auto key : segment) {
      if (id++ % 7 != 0) {
        live.push_back(key);
      }
    }
  }

  size_t expected_steps = std::size(kSizes) + 1;
  uint64_t appended = 0;
  uint64_t sorted = 0;
  for (size_t id = 0; const auto size : kSizes) {
    for (size_t first = 0; first < size; first += STANDARD_VECTOR_SIZE) {
      if (appended - sorted >= kStep) {
        ++expected_steps;
        sorted = appended;
      }
      ++expected_steps;
      const auto count = std::min<size_t>(STANDARD_VECTOR_SIZE, size - first);
      for (size_t i = 0; i != count; ++i) {
        appended += id++ % 7 != 0 ? 1 : 0;
      }
    }
  }
  if (appended - sorted >= kStep) {
    ++expected_steps;
    sorted = appended;
  }
  expected_steps += (sorted != appended ? 1 : 0) + 1;
  const auto chunks = [&](uint64_t rows) { return (rows + kStep - 1) / kStep; };
  expected_steps += 2 * chunks(live.size());
  for (const auto size : kSizes) {
    expected_steps += chunks(size);
  }
  ASSERT_LT(2 * kStep, live.size());

  const auto text = [](int64_t key) {
    return absl::StrCat("value-", key % 300);
  };
  const std::vector<irs::SortKey> by_text{
    {.column = kText},
    {.column = kBigint, .order = duckdb::OrderType::DESCENDING}};
  const std::vector<irs::SortKey> by_bigint{{.column = kBigint}};
  for (const auto* spec : {&by_text, &by_bigint}) {
    SCOPED_TRACE(spec == &by_text ? "text" : "bigint");
    irs::MergeDocMap map;
    for (const auto* input : inputs) {
      map.emplace_back(input);
    }
    irs::KeyOrder order{map, *spec, nullptr, false};
    size_t steps = 0;
    ASSERT_TRUE(OrderKeys(order, 1, [&] {
      ++steps;
      return true;
    }));
    EXPECT_EQ(expected_steps, steps);

    const auto& merged = order.Order();
    const auto permutation = merged.Permutation();
    ASSERT_EQ(live.size(), permutation.size());
    auto expected = live;
    if (spec == &by_text) {
      absl::c_sort(expected, [&](int64_t lhs, int64_t rhs) {
        const auto l = text(lhs);
        const auto r = text(rhs);
        return l != r ? l < r : lhs > rhs;
      });
    } else {
      absl::c_sort(expected);
    }
    std::vector<int64_t> actual;
    for (const auto rank : permutation) {
      actual.push_back(live[rank]);
    }
    EXPECT_EQ(expected, actual);

    std::vector<uint32_t> row_of(permutation.size());
    for (uint32_t row = 0; row != permutation.size(); ++row) {
      row_of[permutation[row]] = row;
    }
    const auto ids = merged.Inputs();
    for (size_t id = 0, rank = 0, i = 0; i != keys.size(); ++i) {
      SCOPED_TRACE(i);
      const auto& id_map = map[i].remap.id_map;
      ASSERT_EQ(keys[i].size(), id_map.size());
      for (size_t doc = 0; doc != id_map.size(); ++doc) {
        if (id++ % 7 == 0) {
          ASSERT_TRUE(irs::doc_limits::eof(id_map[doc])) << doc;
          continue;
        }
        const uint32_t row = id_map[doc];
        ASSERT_EQ(row_of[rank++], row) << doc;
        ASSERT_EQ(i, ids[row]) << doc;
      }
    }
    std::vector<uint64_t> before(keys.size());
    std::vector<uint64_t> counted(keys.size());
    for (uint64_t row = 0; row != permutation.size(); ++row) {
      if (row % 5000 == 0) {
        merged.LiveRowsBefore(row, before);
        ASSERT_EQ(counted, before) << row;
      }
      ++counted[ids[row]];
    }
  }
}

TEST_F(SortedMergeTest, KeyOrderMapsAtMostAStepOfDocsAtATime) {
  constexpr size_t kSizes[] = {70000, 30000};
  constexpr irs::field_id kMissing = kFirstColumn + 64;
  AddSegment(Keys(0, 1, kSizes[0]));
  AddSegment(Keys(100000, 1, kSizes[1]));
  std::vector<std::string> removed;
  for (size_t id = 0; id < _next; id += 7) {
    removed.push_back(absl::StrCat("doc-", id));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  ASSERT_EQ(2, inputs.size());
  const std::vector<irs::SortKey> by_bigint{{.column = kBigint}};
  const std::vector<irs::SortKey> by_missing{{.column = kMissing}};
  for (const auto* spec : {&by_bigint, &by_missing}) {
    SCOPED_TRACE(spec == &by_bigint ? "presorted" : "without key");
    irs::MergeDocMap map;
    for (const auto* input : inputs) {
      map.emplace_back(input);
    }
    const auto mapped = [&] {
      uint64_t docs = 0;
      for (const auto& input : map) {
        docs += absl::c_count_if(input.remap.id_map, [](irs::doc_id_t doc) {
          return !irs::doc_limits::eof(doc);
        });
      }
      return docs;
    };
    irs::KeyOrder order{map, *spec, nullptr};
    uint64_t before = 0;
    uint64_t widest = 0;
    size_t mapping_steps = 0;
    ASSERT_TRUE(OrderKeys(order, 1, [&] {
      const auto now = mapped();
      widest = std::max(widest, now - before);
      mapping_steps += now != before ? 1 : 0;
      before = now;
      return true;
    }));
    const auto live = inputs[0]->LiveDocs() + inputs[1]->LiveDocs();
    ASSERT_EQ(live, mapped());
    EXPECT_LE(widest, irs::kMergeStepRows);
    EXPECT_LT(live / irs::kMergeStepRows, mapping_steps);
    EXPECT_EQ(0, order.IsolatedBegin(0));
    EXPECT_EQ(inputs[0]->LiveDocs(), order.IsolatedBegin(1));
    const auto ids = order.Order().Inputs();
    for (size_t id = 0, row = 0, i = 0; i != inputs.size(); ++i) {
      SCOPED_TRACE(i);
      const auto& id_map = map[i].remap.id_map;
      ASSERT_EQ(kSizes[i], id_map.size());
      for (size_t doc = 0; doc != id_map.size(); ++doc) {
        if (id++ % 7 == 0) {
          ASSERT_TRUE(irs::doc_limits::eof(id_map[doc])) << doc;
          continue;
        }
        ASSERT_EQ(static_cast<irs::doc_id_t>(row), id_map[doc]) << doc;
        ASSERT_EQ(i, ids[row++]) << doc;
      }
    }
  }
}

TEST_F(SortedMergeTest, UnsortedInputsMergeWholeColumns) {
  std::mt19937_64 gen{29};
  for (const int64_t first : {0, 1, 2}) {
    auto keys = Keys(first, 3, 3000);
    std::shuffle(keys.begin(), keys.end(), gen);
    AddSegment(keys, true);
  }
  std::vector<std::string> removed;
  for (size_t id = 0; id < _next; id += 5) {
    removed.push_back(absl::StrCat("doc-", id));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  ASSERT_EQ(3, inputs.size());
  const std::vector<irs::SortKey> spec{
    {{.column = kBigint, .order = duckdb::OrderType::DESCENDING}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec, {}, false);
  ASSERT_TRUE(PreparePlan(plan, 4));
  for (const auto id : {kBigint, kDouble, kText}) {
    SCOPED_TRACE(id);
    EXPECT_EQ(1, CountUnits(plan.Units(), MergeUnitKind::Column, id));
    EXPECT_EQ(0, CountUnits(plan.Units(), MergeUnitKind::ColumnCopy, id));
  }
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, inputs, spec));
}

TEST_F(SortedMergeTest, UnsortedInputsSkipAFullyDeletedWindow) {
  std::mt19937_64 gen{37};
  for (const int64_t first : {0, 1}) {
    auto keys = Keys(first, 2, 3 * STANDARD_VECTOR_SIZE);
    std::shuffle(keys.begin(), keys.end(), gen);
    AddSegment(keys);
  }
  std::vector<std::string> removed;
  for (size_t id = STANDARD_VECTOR_SIZE; id != 2 * STANDARD_VECTOR_SIZE; ++id) {
    removed.push_back(absl::StrCat("doc-", id));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  ASSERT_EQ(2, inputs.size());
  ASSERT_EQ(2 * STANDARD_VECTOR_SIZE, inputs[0]->LiveDocs());
  const std::vector<irs::SortKey> spec{{.column = kBigint}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec, {}, false);
  ASSERT_TRUE(PreparePlan(plan, 1));
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, inputs, spec));
}

TEST_F(SortedMergeTest, AVariableWidthKeyMakesTheSortFootprintVariable) {
  constexpr irs::field_id kMissing = kFirstColumn + 64;
  AddSegment(Keys(0, 1, 500));
  const auto inputs = Snapshot();
  ASSERT_EQ(1, inputs.size());
  const auto footprint = [&](std::vector<irs::SortKey> spec) {
    return irs::InputSortFootprint(*inputs[0], spec);
  };
  const auto text = footprint({{.column = kText}});
  const auto bigint = footprint({{.column = kBigint}});
  const auto fixed = footprint({{.column = kBigint}, {.column = kDouble}});
  EXPECT_TRUE(text.keys.has_text);
  EXPECT_FALSE(fixed.keys.has_text);
  EXPECT_LT(bigint.keys.row_bytes, fixed.keys.row_bytes);
  for (const auto& both :
       {footprint({{.column = kText}, {.column = kBigint}}),
        footprint({{.column = kBigint}, {.column = kText}})}) {
    EXPECT_TRUE(both.keys.has_text);
    EXPECT_EQ(text.keys.row_bytes + bigint.keys.row_bytes, both.keys.row_bytes);
    EXPECT_EQ(text.keys.text_bytes + bigint.keys.text_bytes,
              both.keys.text_bytes);
  }
  const auto missing = footprint({{.column = kMissing}, {.column = kBigint}});
  EXPECT_FALSE(missing.keys.has_text);
  EXPECT_EQ(bigint.keys.row_bytes, missing.keys.row_bytes);
  EXPECT_EQ(bigint.keys.text_bytes, missing.keys.text_bytes);
  EXPECT_EQ(inputs[0]->Docs(), missing.rows);
}

TEST_F(SortedMergeTest, KeysMissingOrNullAtTheEndSortAsNulls) {
  const auto add = [&](int64_t first, bool null_tail) {
    auto batch = _writer->Session();
    for (int64_t i = 0; i != 5100; ++i) {
      auto doc = batch.Insert();
      tests::StringField id{"id", absl::StrCat("doc-", _next++)};
      id.id = kIdField;
      tests::InsertField(doc, id);
      if (i < 100) {
        WriteValue(doc, kBigint, duckdb::LogicalType::BIGINT,
                   duckdb::Value::BIGINT(first + i * 3));
      } else if (null_tail) {
        WriteValue(doc, kBigint, duckdb::LogicalType::BIGINT,
                   duckdb::Value{duckdb::LogicalType::BIGINT});
      }
    }
    _writer->Commit(batch);
  };
  add(0, true);
  add(1, false);
  add(2, true);
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec);
  ASSERT_TRUE(PreparePlan(plan, 1));
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, inputs, spec));
}

TEST_F(SortedMergeTest, AnIncompleteOrderFailsTheMerge) {
  if (!duckdb::FaultPoints::Arm("irs::KeyOrder::Finish")) {
    GTEST_SKIP() << "built without fault injection";
  }
  const absl::Cleanup remove = [] {
    duckdb::FaultPoints::Disarm("irs::KeyOrder::Finish");
  };
  AddSegment(Keys(0, 2, 300));
  AddSegment(Keys(1, 2, 300));
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec);
  ASSERT_SQL_ERROR(PreparePlan(plan, 1), ERRCODE_INTERNAL_ERROR);
  EXPECT_TRUE(plan.Units().empty());
}

TEST_F(SortedMergeTest, EqualKeysKeepTheInputOrder) {
  AddSegment(std::vector<int64_t>(300, 5));
  AddSegment(std::vector<int64_t>(300, 5));
  AddSegment(Keys(4, 1, 3));
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec);
  ASSERT_TRUE(PreparePlan(plan, 1));
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, inputs, spec));
}

TEST_F(SortedMergeTest, KeysNoInputHasKeepTheInputOrder) {
  AddSegment(Keys(10, -1, 10));
  AddSegment(Keys(0, 1, 10));
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{{{.column = kFirstColumn + 50}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec);
  ASSERT_TRUE(PreparePlan(plan, 1));
  EXPECT_FALSE(plan.Units().empty());
  ASSERT_TRUE(ExecutePlan(plan));
  const auto merged = Merged(out);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ("", FirstDifference(ExpectedMerge(inputs), Dump(*merged)));
}

TEST_F(SortedMergeTest, AnEmptyMaskDeletesNothing) {
  AddSegment(Keys(0, 2, 500));
  AddSegment(Keys(1, 2, 500));
  const auto inputs = Snapshot();
  const auto masked = WithEmptyMask(*inputs.front());
  ASSERT_NE(nullptr, masked->Deleted());
  ASSERT_EQ(500, masked->LiveDocs());
  const std::vector<const irs::SegmentView*> with_mask{masked.get(),
                                                       inputs.back()};
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, with_mask, spec);
  ASSERT_TRUE(PreparePlan(plan, 1));
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, with_mask, spec));
}

TEST_F(SortedMergeTest, FullyDeletedInputsAddNoRows) {
  AddSegment(Keys(0, 2, 100), true);
  AddSegment(Keys(1, 2, 100));
  const auto inputs = Snapshot();
  const auto deleted = AllDeleted(*inputs.back());
  ASSERT_EQ(0, deleted->LiveDocs());
  const std::vector<const irs::SegmentView*> with_deleted{deleted.get(),
                                                          inputs.front()};
  for (const auto column : {kBigint, irs::field_id{kFirstColumn + 50}}) {
    SCOPED_TRACE(column);
    const std::vector<irs::SortKey> spec{{{.column = column}}};
    const auto out = MemoryDir();
    auto& plan = MakePlan(out, with_deleted, spec);
    ASSERT_TRUE(PreparePlan(plan, 1));
    ASSERT_TRUE(ExecutePlan(plan));
    EXPECT_EQ("", MergedDifference(out, with_deleted, spec));
  }
  const std::vector<const irs::SegmentView*> only_deleted{deleted.get()};
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, only_deleted, spec);
  ASSERT_TRUE(PreparePlan(plan, 1));
  EXPECT_EQ(0, plan.Docs());
  EXPECT_TRUE(ExecutePlan(plan));
}

TEST_F(SortedMergeTest, AKeyThatOnlyADeletedInputHasSortsAsNull) {
  AddSegment(Keys(0, 2, 100));
  AddSegment(Keys(1, 2, 10), false, false);
  AddSegment(Keys(0, 2, 10), false, false);
  auto inputs = Snapshot();
  const auto with_key = absl::c_find_if(
    inputs, [](const auto* input) { return input->LiveDocs() == 100; });
  ASSERT_NE(inputs.end(), with_key);
  const auto deleted = AllDeleted(**with_key);
  *with_key = deleted.get();
  const std::vector<irs::SortKey> spec{{.column = kDouble},
                                       {.column = kBigint}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, inputs, spec);
  ASSERT_TRUE(PreparePlan(plan, 1));
  ASSERT_TRUE(ExecutePlan(plan));
  EXPECT_EQ("", MergedDifference(out, inputs, spec));
}

TEST_F(SortedMergeTest, LargeInputsSpanWindowsAndCheckpoints) {
  AddSegment(Keys(0, 3, 45000), true);
  AddSegment(Keys(1, 3, 45000), true);
  AddSegment(Keys(2, 3, 45000), false, false);
  std::vector<std::string> removed;
  for (size_t id = 2048; id != 4096; ++id) {
    removed.push_back(absl::StrCat("doc-", id));
  }
  for (size_t id = 45000; id < 90000; id += 7) {
    removed.push_back(absl::StrCat("doc-", id));
  }
  RemoveTerms(*_writer, kIdField, removed);
  const auto inputs = Snapshot();
  ASSERT_EQ(3, inputs.size());
  uint64_t live = 0;
  for (const auto* input : inputs) {
    live += input->LiveDocs();
  }
  ASSERT_LT(duckdb::DEFAULT_ROW_GROUP_SIZE, live);
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  for (const size_t threads : {1, 4}) {
    SCOPED_TRACE(threads);
    const auto out = MemoryDir();
    auto& plan = MakePlan(out, inputs, spec);
    ASSERT_TRUE(PreparePlan(plan, threads));
    ASSERT_TRUE(ExecutePlan(plan));
    EXPECT_EQ("", MergedDifference(out, inputs, spec));
  }
}

TEST_F(SortedMergeTest, ListsReferencedFarApartMergeIntact) {
  constexpr irs::field_id kList = kFirstColumn + 5;
  constexpr int64_t kInputs = 3;
  constexpr int64_t kRows = 12000;
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto list_type = duckdb::LogicalType::LIST(text);
  const auto dir = MemoryDir();
  auto writer = MakeWriter(dir, duckdb::DEFAULT_ROW_GROUP_SIZE, PlainColumns);
  size_t next = 0;
  for (int64_t input = 0; input != kInputs; ++input) {
    auto trx = writer->Session();
    for (int64_t row = 0; row != kRows; ++row) {
      auto doc = trx.Insert();
      tests::StringField id{"id", absl::StrCat("doc-", next++)};
      id.id = kIdField;
      tests::InsertField(doc, id);
      WriteValue(doc, kBigint, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT(row * kInputs + input));
      const auto item = row < 8000 ? row / 2 : 1000 + (row - 8000) / 2 % 2000;
      auto value =
        row % 194 == 10 ? duckdb::Value{list_type}
        : row % 2 == 0
          ? duckdb::Value::LIST(
              text, {duckdb::Value{"common"}, duckdb::Value{"pair"}})
          : duckdb::Value::LIST(text, {duckdb::Value{"item"},
                                       duckdb::Value{absl::StrCat("n", item)}});
      WriteValue(doc, kList, list_type, value);
    }
    writer->Commit(trx);
  }
  std::vector<std::string> removed;
  for (int64_t row = kRows; row != 2 * kRows; row += 5) {
    removed.push_back(absl::StrCat("doc-", row));
  }
  RemoveTerms(*writer, kIdField, removed);
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(kInputs, inputs.size());
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  for (const size_t threads : {1, 4}) {
    SCOPED_TRACE(threads);
    const auto out = MemoryDir();
    bool flushed = false;
    const auto merged =
      SortedMerge(out, inputs, &spec, duckdb::DEFAULT_ROW_GROUP_SIZE,
                  PlainColumns, flushed, threads);
    ASSERT_TRUE(flushed);
    ASSERT_NE(nullptr, merged);
    EXPECT_EQ(
      "", FirstDifference(ExpectedSortedMerge(inputs, spec), Dump(*merged)));
  }
}

TEST_F(SortedMergeTest, EveryCancellationStopsTheMerge) {
  AddSegment(Keys(0, 2, 9000), true, true, false);
  AddSegment(Keys(1, 2, 9000), true, true, false);
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  size_t refused = 0;
  size_t stopped = 0;
  for (size_t fail_at = 1;; ++fail_at) {
    SCOPED_TRACE(fail_at);
    const auto out = MemoryDir();
    std::atomic<size_t> calls{0};
    auto& plan = MakePlan(out, inputs, spec, [&] { return ++calls < fail_at; });
    if (!PreparePlan(plan, 4)) {
      ++refused;
      continue;
    }
    if (ExecutePlan(plan)) {
      break;
    }
    ++stopped;
  }
  EXPECT_LE(1, refused);
  EXPECT_LT(2, stopped);
}

TEST_F(SortedMergeTest, InputsWithoutAColumnStoreSortAsNulls) {
  AddSegment(Keys(0, 2, 300), true);
  AddSegment(Keys(1, 2, 300), true);
  const auto inputs = Snapshot();
  const WithoutColumnStore storeless{*inputs[1]};
  const std::vector<irs::SortKey> spec{
    {{.column = kBigint, .null_order = duckdb::OrderByNullType::NULLS_FIRST}}};
  for (const auto& mixed :
       {std::vector<const irs::SegmentView*>{inputs[0], &storeless},
        std::vector<const irs::SegmentView*>{&storeless, inputs[0]}}) {
    const auto out = MemoryDir();
    auto& plan = MakePlan(out, mixed, spec);
    ASSERT_TRUE(PreparePlan(plan, 1));
    ASSERT_TRUE(ExecutePlan(plan));
    EXPECT_EQ("", MergedDifference(out, mixed, spec));
  }
}

TEST_F(SortedMergeTest, MoreInputsThanAByteNamesAreInterleaved) {
  constexpr int64_t kInputs = 300;
  for (int64_t input = 0; input != kInputs; ++input) {
    AddSegment(Keys(input, kInputs, 250));
  }
  const auto inputs = Snapshot();
  ASSERT_EQ(kInputs, inputs.size());
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  for (const size_t threads : {1, 4}) {
    SCOPED_TRACE(threads);
    const auto out = MemoryDir();
    auto& plan = MakePlan(out, inputs, spec);
    ASSERT_TRUE(PreparePlan(plan, threads));
    ASSERT_TRUE(ExecutePlan(plan));
    EXPECT_EQ("", MergedDifference(out, inputs, spec));
  }
}

TEST_F(SortedMergeTest, WideMergesReadInputsInSmallerBatches) {
  constexpr irs::field_id kList = kFirstColumn + 5;
  constexpr int64_t kInputs = 520;
  constexpr int64_t kRows = 1100;
  const auto text = duckdb::LogicalType::VARCHAR;
  const auto list_type = duckdb::LogicalType::LIST(text);
  const auto dir = MemoryDir();
  auto writer = MakeWriter(dir, duckdb::DEFAULT_ROW_GROUP_SIZE, PlainColumns);
  size_t next = 0;
  std::vector<std::string> removed;
  for (int64_t input = 0; input != kInputs; ++input) {
    auto trx = writer->Session();
    for (int64_t row = 0; row != kRows; ++row) {
      auto doc = trx.Insert();
      const auto name = absl::StrCat("doc-", next++);
      tests::StringField id{"id", name};
      id.id = kIdField;
      tests::InsertField(doc, id);
      WriteValue(doc, kBigint, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT(row * kInputs + input));
      WriteValue(
        doc, kList, list_type,
        row % 3 == 0
          ? duckdb::Value::LIST(text, {duckdb::Value{"common"}})
          : duckdb::Value::LIST(
              text, {duckdb::Value{absl::StrCat("v", row % 40, "-", input)}}));
      if (input % 3 == 1 && row % 7 == 3) {
        removed.push_back(name);
      }
    }
    writer->Commit(trx);
  }
  RemoveTerms(*writer, kIdField, removed);
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(kInputs, inputs.size());
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  const auto out = MemoryDir();
  bool flushed = false;
  const auto merged =
    SortedMerge(out, inputs, &spec, duckdb::DEFAULT_ROW_GROUP_SIZE,
                PlainColumns, flushed, 4);
  ASSERT_TRUE(flushed);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ("",
            FirstDifference(ExpectedSortedMerge(inputs, spec), Dump(*merged)));
}

TEST_F(SortedMergeTest, MoreInputsThanTheFanInAreRefused) {
  AddSegment(Keys(0, 1, 3));
  const auto inputs = Snapshot();
  const std::vector<const irs::SegmentView*> many(
    irs::kSortedMergeInputsMax + 1, inputs.front());
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  const auto out = MemoryDir();
  auto& plan = MakePlan(out, many, spec);
  EXPECT_THROW(std::ignore = PreparePlan(plan, 1), irs::SqlException);
  const auto merged = MemoryDir();
  bool flushed = true;
  EXPECT_THROW(std::ignore = SortedMerge(merged, many, &spec,
                                         duckdb::DEFAULT_ROW_GROUP_SIZE,
                                         PlainColumns, flushed, 4),
               irs::SqlException);
  EXPECT_TRUE(merged.Files().empty());
}

uint64_t RunWithin(irs::MergePlan& plan, uint64_t reservation, size_t threads) {
  struct Running {
    size_t unit;
    uint64_t memory;
    std::unique_ptr<irs::MergeUnitItem> item;
  };
  auto& memory = plan.Memory();
  memory.SetReservation(reservation);
  irs::MergeWork work{plan.Units(), plan.Ivf(), threads};
  std::vector<Running> running;
  while (!work.Done()) {
    while (running.size() < threads) {
      const auto unit = work.Pick(
        [&](size_t unit) { return Fits(memory, plan.UnitMemory(unit)); });
      if (!unit) {
        break;
      }
      work.Start(*unit);
      const auto bytes = plan.UnitMemory(*unit);
      memory.Open(bytes);
      running.push_back({*unit, bytes, plan.StartUnit(*unit)});
    }
    if (running.empty()) {
      ADD_FAILURE() << "no unit runs";
      return 0;
    }
    for (size_t i = 0; i != running.size();) {
      auto& unit = running[i];
      if (unit.item->Step()) {
        ++i;
        continue;
      }
      EXPECT_FALSE(unit.item->Failed()) << unit.unit;
      unit.item.reset();
      work.Finish(unit.unit);
      memory.Close(unit.memory);
      running.erase(running.begin() + static_cast<std::ptrdiff_t>(i));
    }
  }
  return memory.Peak();
}

TEST_F(SortedMergeTest, ASmallReservationRunsOneUnitAtATimeAndMergesTheSame) {
  constexpr int64_t kInputs = 4;
  constexpr uint32_t kRowGroup = 4 * STANDARD_VECTOR_SIZE;
  for (int64_t input = 0; input != kInputs; ++input) {
    auto batch = _writer->Session();
    for (const auto key : Keys(input, kInputs, 6000)) {
      auto doc = batch.Insert();
      tests::TextField<std::string> text{"text", absl::StrCat("word", key % 5)};
      text.id = kTextField;
      tests::InsertField(doc, text);
      WriteValue(doc, kBigint, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT(key));
      WriteValue(doc, kText, duckdb::LogicalType::VARCHAR,
                 duckdb::Value{absl::StrCat(
                   key, std::string(200, static_cast<char>('a' + key % 3)))});
    }
    _writer->Commit(batch);
  }
  const auto inputs = Snapshot();
  const std::vector<irs::SortKey> spec{{{.column = kBigint}}};
  irs::FunctionFieldOptions options{
    PlainColumns, tests::MakeNormColumnIdProvider(), kRowGroup, {}};
  uint64_t id_maps = 0;
  for (const auto* input : inputs) {
    id_maps += irs::IdMapBytes(*input);
  }
  std::array<uint64_t, 2> peaks{};
  std::array<size_t, 2> blocks{};
  for (const auto reservation :
       {std::numeric_limits<uint64_t>::max(), uint64_t{1}}) {
    const auto bounded = reservation == 1;
    SCOPED_TRACE(bounded);
    const auto out = MemoryDir();
    _plan.reset();
    _merged = nullptr;
    _doc_map.clear();
    for (const auto* input : inputs) {
      _doc_map.emplace_back(input);
    }
    _planned = PlanMerge(out, {.field_options = &options, .sort = &spec});
    auto& plan = _plan.emplace(out.Directory(), *_planned.tracker, _doc_map,
                               _planned.options, irs::MergeProgress{});
    ASSERT_TRUE(PreparePlan(plan, 8));
    EXPECT_LE(id_maps, plan.Memory().Held());
    for (size_t unit = 0; unit != plan.Units().size(); ++unit) {
      const auto kind = plan.Units()[unit].kind;
      if (kind == MergeUnitKind::Column || kind == MergeUnitKind::ColumnCopy) {
        EXPECT_LT(0, plan.UnitMemory(unit)) << unit;
      }
    }
    EXPECT_LT(1, CountUnits(plan.Units(), MergeUnitKind::Column, kText));
    peaks[bounded] = RunWithin(plan, reservation, 8);
    EXPECT_EQ("", MergedDifference(out, inputs, spec));
    const auto merged = Merged(out);
    ASSERT_NE(nullptr, merged);
    blocks[bounded] =
      merged->Base().Reader().Column(kText)->DataBlocks().size();
  }
  EXPECT_LT(peaks[1], peaks[0]);
  EXPECT_LT(blocks[0], blocks[1]);
}

constexpr irs::field_id kVector = 10;
constexpr int kVectorDim = 8;

irs::ColumnOptions IvfColumns(irs::field_id id) {
  irs::ColumnOptions out;
  if (id == kVector) {
    out.ann_info = irs::AnnInfo{
      .kind = irs::AnnKind::Ivf,
      .index_id = id,
      .column_id = id,
      .d = kVectorDim,
      .metric = irs::VectorMetric::L2Sqr,
      .quant = {.kind = irs::VectorQuantization::SQ8},
      .sample_factor = 0.5f,
      .posting_size = 64,
    };
  }
  return out;
}

irs::AnnFieldsByColumn IvfAnns() {
  irs::AnnFieldsByColumn anns;
  anns[kVector].push_back(kVector);
  return anns;
}

TEST(SortedMergeAnnTest, IvfClustersCoverTheSortedDocs) {
  const auto dir = MemoryDir();
  auto writer =
    MakeWriter(dir, duckdb::DEFAULT_ROW_GROUP_SIZE, IvfColumns, {}, IvfAnns());
  const auto type =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, kVectorDim);
  std::mt19937_64 rng{17};
  std::uniform_real_distribution<float> coord{-1.f, 1.f};
  size_t next = 0;
  constexpr int64_t kDocs = 600;
  for (const int64_t parity : {0, 1}) {
    auto trx = writer->Session();
    for (int64_t i = 0; i != kDocs; ++i) {
      auto doc = trx.Insert();
      tests::StringField id{"id", absl::StrCat("doc-", next++)};
      id.id = kIdField;
      tests::InsertField(doc, id);
      WriteValue(doc, kBigint, duckdb::LogicalType::BIGINT,
                 duckdb::Value::BIGINT((kDocs - i) * 2 + parity));
      std::vector<duckdb::Value> coords;
      for (int j = 0; j != kVectorDim; ++j) {
        coords.push_back(duckdb::Value::FLOAT(coord(rng)));
      }
      WriteValue(
        doc, kVector, type,
        duckdb::Value::ARRAY(duckdb::LogicalType::FLOAT, std::move(coords)));
    }
    writer->Commit(trx);
  }
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(2, inputs.size());

  const std::vector<irs::SortKey> spec{
    {{.column = kBigint, .order = duckdb::OrderType::DESCENDING}}};
  const auto out = MemoryDir();
  bool flushed = false;
  const auto merged =
    SortedMerge(out, inputs, &spec, duckdb::DEFAULT_ROW_GROUP_SIZE, IvfColumns,
                flushed, 1, nullptr, IvfAnns());
  ASSERT_TRUE(flushed);
  ASSERT_NE(nullptr, merged);
  EXPECT_EQ(nullptr, merged->Hnsw(kVector));

  auto expected = ExpectedSortedMerge(inputs, spec);
  auto actual = Dump(*merged);
  std::vector<irs::doc_id_t> clustered;
  for (const auto& field : actual.fields) {
    if (field.id != kVector) {
      continue;
    }
    for (const auto& term : field.terms) {
      for (const auto& posting : term.postings) {
        clustered.push_back(posting.doc);
      }
    }
  }
  std::ranges::sort(clustered);
  std::vector<irs::doc_id_t> all(2 * kDocs);
  std::iota(all.begin(), all.end(), irs::doc_limits::kMin);
  EXPECT_EQ(all, clustered);
  for (auto* dump : {&expected, &actual}) {
    std::erase_if(dump->fields,
                  [](const DumpField& field) { return field.id == kVector; });
  }
  EXPECT_EQ("", FirstDifference(expected, actual));
}

TEST(SortedMergeStatisticsTest, PostingsAndScoreBoundsMatchASortedRebuild) {
  const irs::BM25 bm25;
  constexpr BoundsCase kCases[]{
    {11, 300, " run "},
    {12, 300, " run "},
    {13, 300, " run "},
    {14, 40, " best "},
  };
  for (const auto& [seed, docs_per_segment, bounds] : kCases) {
    SCOPED_TRACE(seed);
    Generator gen{seed};
    const std::vector<irs::SortKey> spec{
      {{.column = kText},
       {.column = kBigint, .order = duckdb::OrderType::DESCENDING}}};
    SegmentShape shape;
    shape.docs = docs_per_segment;
    shape.null_ratio = 0.2;
    shape.columns = {0, 1, 2, 3, 4};
    shape.mixed = irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                  irs::IndexFeatures::Offs;
    const auto dir = MemoryDir();
    auto writer = MakeWriter(dir, duckdb::DEFAULT_ROW_GROUP_SIZE, PlainColumns);
    std::vector<GeneratedDoc> all;
    size_t next_id = 0;
    for (size_t s = 0; s != 4; ++s) {
      auto docs = GenerateDocs(gen, shape, next_id);
      SortDocs(docs, shape, spec);
      InsertDocs(*writer, shape, docs);
      all.insert(all.end(), docs.begin(), docs.end());
    }
    SortDocs(all, shape, spec);
    const auto rebuilt_dir = MemoryDir();
    auto rebuilt_writer =
      MakeWriter(rebuilt_dir, duckdb::DEFAULT_ROW_GROUP_SIZE, PlainColumns);
    InsertDocs(*rebuilt_writer, shape, all);

    const auto reader = writer->GetSnapshot();
    const auto inputs = Segments(reader);
    ASSERT_EQ(4, inputs.size());
    const auto rebuilt_reader = rebuilt_writer->GetSnapshot();
    const auto rebuilt = Segments(rebuilt_reader);
    ASSERT_EQ(1, rebuilt.size());

    struct Merged {
      std::string stats;
      SegmentDump dump;
    };
    const auto merge = [&](std::span<const irs::SegmentView* const> segments,
                           const std::vector<irs::SortKey>* sort) {
      const auto out = MemoryDir();
      bool flushed = false;
      const auto segment =
        SortedMerge(out, segments, sort, duckdb::DEFAULT_ROW_GROUP_SIZE,
                    PlainColumns, flushed, 1, &bm25);
      EXPECT_TRUE(flushed);
      Merged merged;
      if (segment) {
        merged.stats = DictionaryStats(*segment);
        merged.dump = Dump(*segment);
      }
      return merged;
    };
    const auto expected = merge(rebuilt, nullptr);
    const auto actual = merge(inputs, &spec);
    EXPECT_TRUE(absl::StrContains(expected.stats, bounds));
    EXPECT_EQ(expected.stats, actual.stats);
    EXPECT_EQ("", FirstDifference(expected.dump, actual.dump));
  }
}

TEST(SortedMergeStatisticsTest, UnsortedInputsMatchASortedRebuild) {
  const irs::BM25 bm25;
  constexpr BoundsCase kCases[]{
    {21, 300, " run "},
    {22, 300, " run "},
    {23, 300, " run "},
    {24, 40, " best "},
  };
  for (const auto& [seed, docs_per_segment, bounds] : kCases) {
    SCOPED_TRACE(seed);
    Generator gen{seed};
    const std::vector<irs::SortKey> spec{
      {{.column = kBigint},
       {.column = kDouble, .order = duckdb::OrderType::DESCENDING},
       {.column = kText}}};
    SegmentShape shape;
    shape.docs = docs_per_segment;
    shape.columns = {0, 1, 2, 3, 4};
    shape.mixed = irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                  irs::IndexFeatures::Offs;
    const auto dir = MemoryDir();
    auto writer = MakeWriter(dir, duckdb::DEFAULT_ROW_GROUP_SIZE, PlainColumns);
    std::vector<GeneratedDoc> all;
    size_t next_id = 0;
    for (size_t s = 0; s != 4; ++s) {
      auto docs = GenerateDocs(gen, shape, next_id);
      InsertDocs(*writer, shape, docs);
      all.insert(all.end(), docs.begin(), docs.end());
    }
    SortDocs(all, shape, spec);
    const auto rebuilt_dir = MemoryDir();
    auto rebuilt_writer =
      MakeWriter(rebuilt_dir, duckdb::DEFAULT_ROW_GROUP_SIZE, PlainColumns);
    InsertDocs(*rebuilt_writer, shape, all);

    const auto reader = writer->GetSnapshot();
    const auto inputs = Segments(reader);
    ASSERT_EQ(4, inputs.size());
    const auto rebuilt_reader = rebuilt_writer->GetSnapshot();
    const auto rebuilt = Segments(rebuilt_reader);
    ASSERT_EQ(1, rebuilt.size());

    const auto merge = [&](std::span<const irs::SegmentView* const> segments,
                           const std::vector<irs::SortKey>* sort,
                           std::string& stats) {
      const auto out = MemoryDir();
      bool flushed = false;
      const auto merged =
        SortedMerge(out, segments, sort, duckdb::DEFAULT_ROW_GROUP_SIZE,
                    PlainColumns, flushed, 1, &bm25, {}, false);
      EXPECT_TRUE(flushed);
      if (!merged) {
        return SegmentDump{};
      }
      stats = DictionaryStats(*merged);
      return Dump(*merged);
    };
    std::string expected_stats;
    std::string actual_stats;
    const auto expected = merge(rebuilt, nullptr, expected_stats);
    const auto actual = merge(inputs, &spec, actual_stats);
    EXPECT_TRUE(absl::StrContains(expected_stats, bounds));
    EXPECT_EQ(expected_stats, actual_stats);
    EXPECT_EQ("", FirstDifference(expected, actual));
  }
}

class SortedMergeListTest : public ::testing::TestWithParam<bool> {};

TEST_P(SortedMergeListTest, RepeatedListsKeepTheirValues) {
  constexpr irs::field_id kKey = 3000;
  using duckdb::LogicalType;
  using duckdb::Value;
  const bool interleaved = GetParam();
  const auto dir = MemoryDir();
  auto writer = MakeWriter(dir, duckdb::DEFAULT_ROW_GROUP_SIZE, PlainColumns);
  for (int64_t s = 0; s != 2; ++s) {
    const auto value_of = [&](size_t column, int64_t i) -> Value {
      switch (column) {
        case 0:
          return Value::BIGINT(interleaved ? i * 2 + s : i + s * 100'000);
        case 1:
          return Value::MAP(LogicalType::VARCHAR, LogicalType::BIGINT,
                            {Value{"a"}, Value{"b"}},
                            {Value::BIGINT(i % 5), Value::BIGINT(i % 3)});
        case 2:
          return Value::LIST({Value::BIGINT(i % 4), Value::BIGINT(i % 6)});
        default:
          return Value::STRUCT(
            {{"x", Value::BIGINT(i % 3)},
             {"tags",
              Value::LIST({Value{absl::StrCat("t", i % 4)}, Value{"u"}})}});
      }
    };
    std::vector<LogicalType> types;
    for (size_t column = 0; column != 4; ++column) {
      types.push_back(value_of(column, 0).type());
    }
    auto trx = writer->Session();
    for (const auto& chunk : tests::ValueChunks(types, 5000, value_of)) {
      irs::ColWriter* columns = nullptr;
      uint64_t first = 0;
      for (duckdb::idx_t i = 0; i != chunk->size(); ++i) {
        auto doc = trx.Insert();
        if (i == 0) {
          first = static_cast<uint32_t>(doc.DocId());
        }
        columns = doc.Columns();
      }
      for (duckdb::idx_t col = 0; col != chunk->ColumnCount(); ++col) {
        columns
          ->OpenColumn(static_cast<irs::field_id>(kKey + col),
                       chunk->data[col].GetType())
          .Append(first, chunk->data[col], chunk->size());
      }
    }
    writer->Commit(trx);
  }
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(2, inputs.size());
  const std::vector<irs::SortKey> spec{{{.column = kKey}}};
  const auto out = MemoryDir();
  bool flushed = false;
  const auto merged = SortedMerge(
    out, inputs, &spec, duckdb::DEFAULT_ROW_GROUP_SIZE, PlainColumns, flushed);
  ASSERT_TRUE(flushed);
  EXPECT_EQ("",
            FirstDifference(ExpectedSortedMerge(inputs, spec), Dump(*merged)));
}

INSTANTIATE_TEST_SUITE_P(keys, SortedMergeListTest, ::testing::Bool());

}  // namespace
