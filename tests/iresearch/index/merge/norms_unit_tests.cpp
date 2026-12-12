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

#include <algorithm>
#include <iresearch/common/serializer/write_stream.hpp>
#include <iresearch/formats/column/norm_column_reader.hpp>
#include <iresearch/formats/column/norm_writer.hpp>
#include <iresearch/formats/column/norms_writer.hpp>
#include <iresearch/formats/column/segment_norms.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/merge/key_merge.hpp>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/merge/merge_order.hpp>
#include <iresearch/index/merge/merge_plan.hpp>
#include <iresearch/index/merge/norms_unit.hpp>
#include <iresearch/index/merge/sort_spec.hpp>
#include <iresearch/index/segment.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <memory>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/doc_generator.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "index/merge/support/segment_gen.hpp"
#include "insert_field.hpp"
#include "index/merge/support/live_bytes.hpp"
#include "tests_shared.hpp"

namespace {

using namespace tests::merge;

irs::ColumnOptions PlainColumns(irs::field_id) { return {}; }

#ifdef SERENEDB_HAVE_JEMALLOC
class CountingOutput final : public duckdb::WriteStream {
 protected:
  void Overflow(duckdb::const_data_ptr_t, duckdb::idx_t size) final {
    write_offset += size;
  }
};
#endif

struct InputShape {
  double delete_ratio;
  bool has_norm_field;
};

void WriteNormedDocs(const Writer& writer, std::span<const std::string> texts) {
  auto trx = writer.Session();
  for (const auto& text : texts) {
    auto doc = trx.Insert();
    tests::TextField<std::string> normed{"normed", text, false,
                                         irs::IndexFeatures::Norm};
    normed.id = kNormField;
    tests::InsertField(doc, normed);
  }
  writer.Commit(trx);
}

std::vector<std::string> RandomTexts(Generator& gen, size_t count,
                                     size_t max_words) {
  std::vector<std::string> texts;
  texts.reserve(count);
  for (size_t i = 0; i != count; ++i) {
    texts.push_back(gen.Text(max_words));
  }
  return texts;
}

irs::field_id NormColumnOf(const irs::SegmentView& segment) {
  const auto* field = segment.Field(kNormField);
  return field == nullptr ? irs::field_limits::invalid() : field->meta().norm;
}

const irs::NormColumnReader* NormColumn(const irs::SegmentView& segment,
                                        irs::field_id id) {
  return segment.Base().Reader().Norms().Column(id);
}

std::vector<uint32_t> DecodeAll(const irs::NormColumnReader& column,
                                uint64_t rows) {
  std::vector<uint32_t> values(rows);
  for (size_t r = 0; r != column.RegionCount(); ++r) {
    const auto& region = column.Region(r);
    for (auto doc = region.first_doc; doc != region.end_doc;) {
      const auto n = std::min<irs::doc_id_t>(region.end_doc - doc, 4096);
      column.Decode(doc, n, values.data() + (doc - irs::doc_limits::min()));
      doc += n;
    }
  }
  return values;
}

class MergedNormsTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() final {
    const auto* sort = GetParam() ? &_sort : nullptr;
    _writer = OpenWriter(_dir, WriterOptions(kRegionRows, PlainColumns));
    Generator gen{17};
    size_t next_id = 0;
    for (const auto& [delete_ratio, has_norm_field] :
         {InputShape{0.0, true}, InputShape{0.3, true}, InputShape{0.2, false},
          InputShape{0.0, true}, InputShape{0.5, true}}) {
      SegmentShape shape;
      shape.docs = 700;
      shape.delete_ratio = delete_ratio;
      shape.columns = {0};
      shape.has_norm_field = has_norm_field;
      WriteSegment(*_writer, gen, shape, next_id, sort);
    }
    WriteNormedDocs(*_writer,
                    std::vector<std::string>(300, "alpha beta gamma"));
    auto escaped = RandomTexts(gen, 300, 5);
    escaped[10].clear();
    for (size_t i = 0; i != 300; ++i) {
      escaped[10] += i == 0 ? "alpha" : " alpha";
    }
    WriteNormedDocs(*_writer, escaped);
    _reader = _writer->GetSnapshot();
    _inputs = Segments(_reader);
    ASSERT_EQ(7, _inputs.size());

    _deleted = AllDeleted(*_inputs[3]);
    ASSERT_EQ(0, _deleted->LiveDocs());

    for (size_t i = 0; i != _inputs.size(); ++i) {
      if (i == 2) {
        _doc_map.emplace_back(_deleted.get(), irs::IResourceManager::gNoop);
      }
      _doc_map.emplace_back(_inputs[i], irs::IResourceManager::gNoop);
    }

    const irs::SegmentWriterOptions options{
      .field_options = &_field_options,
      .sort = sort,
    };
    const auto id = irs::NextSegmentId(_out.SegmentIds());
    auto& tracker = _out.Tracker(irs::FileName(id));
    irs::MergePlan plan{_out.Directory(), tracker, _doc_map, options, {}};
    ASSERT_TRUE(RunSetup(plan, 1));
    ASSERT_TRUE(ExecutePlan(plan));
    _merged = Own(
      {.segment = irs::OpenWritten(_out.Directory(), tracker, id, plan.Docs(),
                                   plan.TakeColumns(), plan.TakeInputs(), {})});
    ASSERT_NE(nullptr, _merged);
    const auto* field = _merged->Field(kNormField);
    ASSERT_NE(nullptr, field);
    _column = field->meta().norm;
    ASSERT_TRUE(irs::field_limits::valid(_column));

    for (const auto& input : _doc_map) {
      _sources.push_back(irs::MergeSource{
        .reader = input.reader,
        .col_reader = &input.reader->Base().Reader(),
        .alive_count = input.reader->LiveDocs(),
        .remap = &input.remap,
      });
    }
  }

  const irs::NormColumnReader& MergedColumn() const {
    const auto* column = NormColumn(*_merged, _column);
    SDB_ASSERT(column);
    return *column;
  }

  static constexpr uint32_t kRegionRows = 256;

  tests::IndexDir _dir = MemoryDir();
  tests::IndexDir _out = MemoryDir();
  std::unique_ptr<Writer> _writer;
  tests::Reader _reader;
  std::vector<const irs::SegmentView*> _inputs;
  std::shared_ptr<const irs::SegmentView> _deleted;
  irs::FunctionFieldOptions _field_options{
    PlainColumns,
    irs::tests::MakeNormColumnIdProvider(),
    DEFAULT_ROW_GROUP_SIZE,
    {}};
  irs::MergeDocMap _doc_map{{irs::IResourceManager::gNoop}};
  SegmentPtr _merged;
  irs::field_id _column = irs::field_limits::invalid();
  std::vector<irs::MergeSource> _sources;
  const std::vector<irs::SortKey> _sort{{{.column = kFirstColumn}}};
};

TEST_P(MergedNormsTest, PermutedNormsFollowTheirRows) {
  irs::MergeDocMap map{{irs::IResourceManager::gNoop}};
  for (const auto& input : _doc_map) {
    map.emplace_back(input.reader, irs::IResourceManager::gNoop);
  }
  irs::KeyOrder order{map, _sort, nullptr, false};
  ASSERT_TRUE(OrderKeys(order, 1));
  const auto& merged = order.Order();
  ASSERT_TRUE(merged.Permuted());
  std::vector<irs::MergeSource> sources;
  for (const auto& input : map) {
    sources.push_back(irs::MergeSource{
      .reader = input.reader,
      .col_reader = &input.reader->Base().Reader(),
      .alive_count = input.reader->LiveDocs(),
      .remap = &input.remap,
    });
  }
  const auto rows = merged.Rows();
  irs::SegmentNormsWriter out{_out.Tracker("permuted")};
  ASSERT_TRUE(RunSteps(
    *irs::MergeNormColumn(out.Stream(_column), kNormField, sources, &merged),
    [] { return true; }));
  const auto written = out.Commit(rows);
  const auto* column = written.norms.Column(_column);
  ASSERT_NE(nullptr, column);
  const auto actual = DecodeAll(*column, rows);
  const auto inputs = merged.Inputs();
  size_t nonzero = 0;
  for (size_t i = 0; i != map.size(); ++i) {
    const auto& input = map[i];
    const auto norm_column = NormColumnOf(*input.reader);
    auto norms = irs::field_limits::valid(norm_column)
                   ? input.reader->Norms(norm_column)
                   : nullptr;
    const auto& id_map = input.remap.id_map;
    for (irs::doc_id_t doc = irs::doc_limits::min(); doc < id_map.size();
         ++doc) {
      if (irs::doc_limits::eof(id_map[doc])) {
        continue;
      }
      const auto row = id_map[doc] - irs::doc_limits::min();
      ASSERT_EQ(i, inputs[row]);
      const auto want = norms ? norms->Get(doc) : 0;
      ASSERT_EQ(want, actual[row]) << "input " << i << " doc " << doc;
      nonzero += want != 0;
    }
  }
  EXPECT_NE(0, nonzero);
}

TEST(NormItemsTest, EveryStepWritesAtMostAChunk) {
  constexpr size_t kDocs = irs::kMergeStepRows + 1000;
  auto dir = MemoryDir();
  auto writer =
    OpenWriter(dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE, PlainColumns));
  WriteNormedDocs(*writer, std::vector<std::string>(kDocs, "alpha beta gamma"));
  std::vector<std::string> varied(kDocs, "alpha");
  for (size_t i = 0; i != kDocs; ++i) {
    for (size_t w = 0; w != i % 7; ++w) {
      varied[i] += " beta";
    }
  }
  WriteNormedDocs(*writer, varied);
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_LE(2, inputs.size());
  std::vector<irs::MergeSource> sources;
  std::vector<uint32_t> live;
  std::vector<uint64_t> starts;
  for (const auto* input : inputs) {
    sources.push_back(irs::MergeSource{.reader = input,
                                       .col_reader = &input->Base().Reader(),
                                       .alive_count = input->LiveDocs()});
    starts.push_back(live.size());
    auto norms = input->Norms(NormColumnOf(*input));
    ASSERT_NE(nullptr, norms);
    for (irs::doc_id_t doc = irs::doc_limits::min(); doc <= input->Docs();
         ++doc) {
      live.push_back(norms->Get(doc));
    }
  }
  const auto rows = live.size();
  const auto input_of = [&](uint64_t rank) {
    return static_cast<uint8_t>(absl::c_upper_bound(starts, rank) -
                                starts.begin() - 1);
  };
  std::vector<uint32_t> ranks(rows);
  std::iota(ranks.begin(), ranks.end(), uint32_t{0});
  std::vector<uint8_t> interleaved(rows);
  absl::c_transform(ranks, interleaved.begin(), input_of);
  std::shuffle(interleaved.begin(), interleaved.end(), std::mt19937{5});
  std::vector<uint32_t> interleaved_ranks(rows);
  auto next = starts;
  irs::MergeOrder interleaved_order{sources.size(), rows,
                                    irs::IResourceManager::gNoop};
  for (uint64_t row = 0; row != rows; ++row) {
    interleaved_ranks[row] = static_cast<uint32_t>(next[interleaved[row]]++);
    interleaved_order.Set(row, interleaved[row]);
  }
  while (interleaved_order.FinishStep()) {
  }
  std::vector<uint32_t> permuted_ranks = ranks;
  std::shuffle(permuted_ranks.begin(), permuted_ranks.end(), std::mt19937{9});
  irs::MergeOrder permuted_order{sources.size(), rows,
                                 irs::IResourceManager::gNoop};
  for (uint64_t row = 0; row != rows; ++row) {
    permuted_order.Set(row, input_of(permuted_ranks[row]));
  }
  irs::ManagedVector<uint32_t> permutation{{irs::IResourceManager::gNoop}};
  permutation.assign(permuted_ranks.begin(), permuted_ranks.end());
  permuted_order.SetPermutation(std::move(permutation));
  while (permuted_order.FinishStep()) {
  }
  const auto column_id = NormColumnOf(*inputs.front());
  const struct {
    std::string_view name;
    const irs::MergeOrder* order;
    const std::vector<uint32_t>* ranks;
  } cases[] = {
    {"concatenated", nullptr, &ranks},
    {"interleaved", &interleaved_order, &interleaved_ranks},
    {"permuted", &permuted_order, &permuted_ranks},
  };
  auto out = MemoryDir();
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    irs::SegmentNormsWriter writer{out.Tracker(std::string{c.name})};
    auto& norms = writer.Stream(column_id);
    const auto item = irs::MergeNormColumn(norms, kNormField, sources, c.order);
    size_t steps = 0;
    for (auto before = norms.RowCount(); item->Step();
         before = norms.RowCount()) {
      ASSERT_LE(norms.RowCount() - before, irs::kMergeStepRows);
      ++steps;
    }
    EXPECT_LT(rows / irs::kMergeStepRows, steps);
    const auto written = writer.Commit(rows);
    const auto* column = written.norms.Column(column_id);
    ASSERT_NE(nullptr, column);
    const auto actual = DecodeAll(*column, rows);
    for (uint64_t row = 0; row != rows; ++row) {
      ASSERT_EQ(live[(*c.ranks)[row]], actual[row]) << "row " << row;
    }
  }
}

TEST(NormItemsTest, EveryOrderStaysWithinItsCharge) {
#ifndef SERENEDB_HAVE_JEMALLOC
  GTEST_SKIP() << "needs jemalloc's per-thread counters";
#else
  constexpr size_t kInputs = 32;
  constexpr size_t kDocs = 4096;
  constexpr int64_t kSlack = 64 << 10;
  auto dir = MemoryDir();
  auto writer =
    OpenWriter(dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE, PlainColumns));
  std::vector<std::string> varied(kDocs, "alpha");
  for (size_t i = 0; i != kDocs; ++i) {
    for (size_t w = 0; w != i % 7; ++w) {
      varied[i] += " beta";
    }
  }
  for (size_t i = 0; i != kInputs; ++i) {
    WriteNormedDocs(*writer, varied);
  }
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(kInputs, inputs.size());
  std::vector<irs::MergeSource> sources;
  for (const auto* input : inputs) {
    sources.push_back(irs::MergeSource{.reader = input,
                                       .col_reader = &input->Base().Reader(),
                                       .alive_count = input->LiveDocs()});
  }
  constexpr uint64_t kRows = kInputs * kDocs;
  std::vector<uint8_t> interleaved(kRows);
  for (uint64_t row = 0; row != kRows; ++row) {
    interleaved[row] = static_cast<uint8_t>(row % kInputs);
  }
  std::shuffle(interleaved.begin(), interleaved.end(), std::mt19937{5});
  irs::MergeOrder interleaved_order{kInputs, kRows,
                                    irs::IResourceManager::gNoop};
  for (uint64_t row = 0; row != kRows; ++row) {
    interleaved_order.Set(row, interleaved[row]);
  }
  while (interleaved_order.FinishStep()) {
  }
  std::vector<uint32_t> ranks(kRows);
  std::iota(ranks.begin(), ranks.end(), uint32_t{0});
  std::shuffle(ranks.begin(), ranks.end(), std::mt19937{9});
  irs::MergeOrder permuted_order{kInputs, kRows, irs::IResourceManager::gNoop};
  for (uint64_t row = 0; row != kRows; ++row) {
    permuted_order.Set(row, static_cast<uint8_t>(ranks[row] / kDocs));
  }
  irs::ManagedVector<uint32_t> permutation{{irs::IResourceManager::gNoop}};
  permutation.assign(ranks.begin(), ranks.end());
  permuted_order.SetPermutation(std::move(permutation));
  while (permuted_order.FinishStep()) {
  }
  const auto column_id = NormColumnOf(*inputs.front());
  const struct {
    std::string_view name;
    const irs::MergeOrder* order;
    irs::MergedDocOrder docs_order;
  } cases[] = {
    {"concatenated", nullptr, irs::MergedDocOrder::Concatenated},
    {"interleaved", &interleaved_order, irs::MergedDocOrder::Interleaved},
    {"permuted", &permuted_order, irs::MergedDocOrder::Permuted},
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    CountingOutput out;
    irs::NormColumnWriter norms{
      column_id, 0, [&]() -> duckdb::WriteStream& { return out; }};
    const auto before = LiveBytes();
    int64_t peak = 0;
    {
      const auto item =
        irs::MergeNormColumn(norms, kNormField, sources, c.order);
      for (bool more = true; more;) {
        more = item->Step();
        peak = std::max(peak, LiveBytes() - before);
      }
    }
    EXPECT_EQ(kRows, norms.RowCount());
    EXPECT_LE(peak, static_cast<int64_t>(irs::NormMergeBytes(
                      c.docs_order, kRows, kInputs)) +
                      kSlack);
  }
#endif
}

TEST_P(MergedNormsTest, LiveStatsMatchTheMergedColumn) {
  const auto run = [] { return true; };
  irs::LiveNormStats stats;
  ASSERT_TRUE(RunSteps(*irs::CountLiveNorms(kNormField, _sources, stats), run));
  EXPECT_TRUE(stats.present);
  EXPECT_EQ(MergedColumn().Sum(), stats.sum);
  EXPECT_EQ(MergedColumn().NonZeroCount(), stats.non_zero);
  irs::LiveNormStats absent;
  ASSERT_TRUE(RunSteps(*irs::CountLiveNorms(kIdField, _sources, absent), run));
  EXPECT_FALSE(absent.present);
}

TEST(NormItemsTest, LiveStatsDecodeAtMostAStepOfDeletedDocsAtATime) {
  constexpr size_t kDocs = 2 * irs::kMergeStepRows + 1000;
  auto dir = MemoryDir();
  auto writer =
    OpenWriter(dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE, PlainColumns));
  WriteNormedDocs(*writer, std::vector<std::string>(kDocs, "alpha beta gamma"));
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(1, inputs.size());
  const auto deleted = AllDeleted(*inputs.front());
  const std::vector<irs::MergeSource> sources{
    {.reader = deleted.get(), .col_reader = &deleted->Base().Reader()}};
  irs::LiveNormStats stats;
  const auto item = irs::CountLiveNorms(kNormField, sources, stats);
  size_t steps = 0;
  uint64_t before = kDocs;
  for (bool more = true; more; before = stats.non_zero) {
    more = item->Step();
    ++steps;
    ASSERT_TRUE(stats.present);
    ASSERT_LE(before - stats.non_zero, irs::kMergeStepRows);
  }
  EXPECT_EQ(0, stats.sum);
  EXPECT_EQ(0, stats.non_zero);
  EXPECT_EQ((kDocs + irs::kMergeStepRows - 1) / irs::kMergeStepRows, steps);
}

TEST_P(MergedNormsTest, InputsCoverEveryRegionShape) {
  size_t multi_region = 0;
  bool constant = false;
  bool escaped = false;
  for (const auto* input : _inputs) {
    const auto id = NormColumnOf(*input);
    if (!irs::field_limits::valid(id)) {
      continue;
    }
    const auto* column = NormColumn(*input, id);
    ASSERT_NE(nullptr, column);
    multi_region += column->RegionCount() > 1;
    for (size_t r = 0; r != column->RegionCount(); ++r) {
      constant |= column->Region(r).bits == 0;
      escaped |= column->Region(r).exceptions;
    }
  }
  EXPECT_GE(multi_region, 4);
  EXPECT_TRUE(constant);
  EXPECT_TRUE(escaped);
}

INSTANTIATE_TEST_SUITE_P(MergedNorms, MergedNormsTest, ::testing::Bool());

}  // namespace
