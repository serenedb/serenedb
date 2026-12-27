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
#include <iresearch/runtime/runtime.hpp>
#include <memory>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <tuple>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/doc_generator.hpp"
#include "index/merge/support/live_bytes.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "index/merge/support/segment_gen.hpp"
#include "insert_field.hpp"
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
      column.Decode(doc, n, values.data() + doc);
      doc += n;
    }
  }
  return values;
}

SegmentPtr MergeNorms(const tests::IndexDir& out,
                      std::span<const irs::SegmentView* const> inputs) {
  const irs::FunctionFieldOptions options{
    PlainColumns,
    irs::tests::MakeNormColumnIdProvider(),
    DEFAULT_ROW_GROUP_SIZE,
    {}};
  return MergeInto(out, inputs, {.field_options = &options});
}

std::vector<std::string> VariedTexts(size_t count, size_t every) {
  std::vector<std::string> texts(count);
  for (size_t i = 0; i < count; i += every) {
    texts[i] = "alpha";
    for (size_t w = 0; w != i % 7; ++w) {
      texts[i] += " beta";
    }
  }
  return texts;
}

std::vector<irs::MergeSource> MergeSourcesOf(
  std::span<const irs::SegmentView* const> inputs) {
  std::vector<irs::MergeSource> sources;
  for (const auto* input : inputs) {
    sources.push_back(irs::MergeSource{.reader = input,
                                       .col_reader = &input->Base().Reader(),
                                       .alive_count = input->LiveDocs()});
  }
  return sources;
}

std::vector<irs::DocRemap> Remaps(
  std::span<const irs::SegmentView* const> inputs,
  std::span<const uint32_t> ranks, bool ordered) {
  std::vector<irs::DocRemap> remaps(inputs.size());
  std::vector<uint64_t> starts;
  uint64_t rows = 0;
  for (size_t i = 0; i != inputs.size(); ++i) {
    starts.push_back(rows);
    if (ordered) {
      remaps[i].id_map.resize(inputs[i]->Docs());
    } else {
      remaps[i].base_id = static_cast<irs::doc_id_t>(rows);
    }
    rows += inputs[i]->Docs();
  }
  for (size_t row = 0; ordered && row != ranks.size(); ++row) {
    const auto input =
      absl::c_upper_bound(starts, ranks[row]) - starts.begin() - 1;
    remaps[input].id_map[ranks[row] - starts[input]] =
      static_cast<irs::doc_id_t>(row);
  }
  return remaps;
}

class MergedNormsTest
  : public ::testing::TestWithParam<std::tuple<bool, double>> {
 protected:
  void SetUp() final {
    const auto [sorted, norm_ratio] = GetParam();
    const auto* sort = sorted ? &_sort : nullptr;
    const uint32_t scale = norm_ratio == 1 ? 1 : 8;
    _writer =
      OpenWriter(_dir, WriterOptions(scale * kRegionRows, PlainColumns));
    Generator gen{17};
    size_t next_id = 0;
    for (const auto& [delete_ratio, has_norm_field] :
         {InputShape{0.0, true}, InputShape{0.3, true}, InputShape{0.2, false},
          InputShape{0.0, true}, InputShape{0.5, true}}) {
      SegmentShape shape;
      shape.docs = scale * 700;
      shape.delete_ratio = delete_ratio;
      shape.columns = {0};
      shape.has_norm_field = has_norm_field;
      shape.norm_ratio = norm_ratio;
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
        _doc_map.emplace_back(_deleted.get());
      }
      _doc_map.emplace_back(_inputs[i]);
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
  irs::MergeDocMap _doc_map;
  SegmentPtr _merged;
  irs::field_id _column = irs::field_limits::invalid();
  const std::vector<irs::SortKey> _sort{{{.column = kFirstColumn}}};
};

TEST_P(MergedNormsTest, PermutedNormsFollowTheirRows) {
  irs::MergeDocMap map;
  for (const auto& input : _doc_map) {
    map.emplace_back(input.reader);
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
    for (uint32_t doc = 0; doc != id_map.size(); ++doc) {
      if (irs::doc_limits::eof(id_map[doc])) {
        continue;
      }
      const uint32_t row = id_map[doc];
      ASSERT_EQ(i, inputs[row]);
      const auto want = norms ? norms->Get(doc) : 0;
      ASSERT_EQ(want, actual[row]) << "input " << i << " doc " << doc;
      nonzero += want != 0;
    }
  }
  EXPECT_NE(0, nonzero);
}

TEST(MergedNormColumnsTest, NormsOfDeletedRowsOnlyLeaveNoFile) {
  auto dir = MemoryDir();
  const auto writer =
    OpenWriter(dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE, PlainColumns));
  WriteNormedDocs(*writer, std::vector<std::string>{"alpha", "alpha beta"});
  WriteNormedDocs(*writer, std::vector<std::string>{"alpha", "beta", "gamma"});
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(2, inputs.size());
  const auto deleted = AllDeleted(*inputs[0]);
  auto out = MemoryDir();
  const auto merged = MergeNorms(
    out, std::vector<const irs::SegmentView*>{deleted.get(), inputs[1]});
  ASSERT_NE(nullptr, merged);
  const auto* column = NormColumn(*merged, NormColumnOf(*merged));
  ASSERT_NE(nullptr, column);
  EXPECT_EQ((std::vector<uint32_t>{1, 1, 1}), DecodeAll(*column, 3));
}

TEST(MergedNormColumnsTest, SmallSegmentsShareARegion) {
  constexpr size_t kInputs = 100;
  auto dir = MemoryDir();
  const auto writer =
    OpenWriter(dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE, PlainColumns));
  std::vector<uint32_t> expected;
  for (size_t i = 0; i != kInputs; ++i) {
    std::string text = "alpha";
    for (size_t w = 0; w != i % 3; ++w) {
      text += " beta";
    }
    expected.push_back(1 + i % 3);
    WriteNormedDocs(*writer, std::vector<std::string>{text});
  }
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(kInputs, inputs.size());
  auto out = MemoryDir();
  const auto merged = MergeNorms(out, inputs);
  ASSERT_NE(nullptr, merged);
  const auto* column = NormColumn(*merged, NormColumnOf(*merged));
  ASSERT_NE(nullptr, column);
  EXPECT_EQ(1, column->RegionCount());
  EXPECT_EQ(expected, DecodeAll(*column, kInputs));
}

TEST(MergedNormColumnsTest, OneLengthTakesNoRowsInAnyOrder) {
  constexpr size_t kInputs = 3;
  constexpr size_t kDocs = 50'000;
  constexpr uint64_t kRows = 2 * kDocs;
  auto dir = MemoryDir();
  const auto writer =
    OpenWriter(dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE, PlainColumns));
  for (size_t i = 0; i != kInputs; ++i) {
    WriteNormedDocs(*writer, std::vector<std::string>(kDocs, "alpha beta"));
  }
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(kInputs, inputs.size());
  const auto deleted = AllDeleted(*inputs[1]);
  const auto sources = MergeSourcesOf(
    std::vector<const irs::SegmentView*>{inputs[0], deleted.get(), inputs[2]});
  irs::MergeOrder interleaved{kInputs, kRows};
  irs::MergeOrder permuted{kInputs, kRows};
  std::vector<uint32_t> permutation(kRows);
  for (uint64_t row = 0; row != kRows; ++row) {
    interleaved.Set(row, row % 2 == 0 ? 0 : 2);
    permuted.Set(row, row < kDocs ? 2 : 0);
    permutation[row] = static_cast<uint32_t>(kRows - 1 - row);
  }
  permuted.SetPermutation(std::move(permutation));
  while (interleaved.FinishStep()) {
  }
  while (permuted.FinishStep()) {
  }
  const auto column_id = NormColumnOf(*inputs.front());
  const struct {
    std::string_view name;
    const irs::MergeOrder* order;
    irs::MergedDocOrder docs_order;
  } cases[] = {
    {"concatenated", nullptr, irs::MergedDocOrder::Concatenated},
    {"interleaved", &interleaved, irs::MergedDocOrder::Interleaved},
    {"permuted", &permuted, irs::MergedDocOrder::Permuted},
  };
  auto out = MemoryDir();
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    EXPECT_EQ(
      irs::kMergeStepRows * sizeof(uint32_t),
      irs::NormMergeBytes(c.docs_order, irs::PlannedNorms(sources, kNormField),
                          kRows, kInputs));
    irs::SegmentNormsWriter norms{out.Tracker(std::string{c.name})};
    ASSERT_TRUE(RunSteps(*irs::MergeNormColumn(norms.Stream(column_id),
                                               kNormField, sources, c.order),
                         [] { return true; }));
    const auto written = norms.Commit(kRows);
    const auto* column = written.norms.Column(column_id);
    ASSERT_NE(nullptr, column);
    EXPECT_EQ(kRows, column->RowCount());
    ASSERT_EQ(1, column->RegionCount());
    EXPECT_EQ(0, column->Region(0).bits);
    EXPECT_EQ(2, column->Region(0).value);
  }
}

class NormItemsTest : public ::testing::TestWithParam<size_t> {};

TEST_P(NormItemsTest, EveryStepWritesAtMostAChunk) {
  constexpr size_t kDocs = irs::kMergeStepRows + 1000;
  auto dir = MemoryDir();
  auto writer =
    OpenWriter(dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE, PlainColumns));
  std::vector<std::string> even(kDocs);
  for (size_t i = 0; i < kDocs; i += GetParam()) {
    even[i] = "alpha beta gamma";
  }
  WriteNormedDocs(*writer, even);
  WriteNormedDocs(*writer, VariedTexts(kDocs, GetParam()));
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_LE(2, inputs.size());
  std::vector<uint32_t> live;
  std::vector<uint64_t> starts;
  for (const auto* input : inputs) {
    starts.push_back(live.size());
    auto norms = input->Norms(NormColumnOf(*input));
    ASSERT_NE(nullptr, norms);
    for (uint32_t doc = 0; doc != input->Docs(); ++doc) {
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
  irs::MergeOrder interleaved_order{inputs.size(), rows};
  for (uint64_t row = 0; row != rows; ++row) {
    interleaved_ranks[row] = static_cast<uint32_t>(next[interleaved[row]]++);
    interleaved_order.Set(row, interleaved[row]);
  }
  while (interleaved_order.FinishStep()) {
  }
  std::vector<uint32_t> permuted_ranks = ranks;
  std::shuffle(permuted_ranks.begin(), permuted_ranks.end(), std::mt19937{9});
  irs::MergeOrder permuted_order{inputs.size(), rows};
  for (uint64_t row = 0; row != rows; ++row) {
    permuted_order.Set(row, input_of(permuted_ranks[row]));
  }
  std::vector<uint32_t> permutation;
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
    auto sources = MergeSourcesOf(inputs);
    const auto remaps = Remaps(inputs, *c.ranks, c.order != nullptr);
    for (size_t i = 0; i != sources.size(); ++i) {
      sources[i].remap = &remaps[i];
    }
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
    EXPECT_EQ(GetParam() > 40, column->Sparse());
    const auto actual = DecodeAll(*column, rows);
    for (uint64_t row = 0; row != rows; ++row) {
      ASSERT_EQ(live[(*c.ranks)[row]], actual[row]) << "row " << row;
    }
  }
}

TEST_P(NormItemsTest, EveryOrderStaysWithinItsCharge) {
#ifndef SERENEDB_HAVE_JEMALLOC
  GTEST_SKIP() << "needs jemalloc's per-thread counters";
#else
  constexpr size_t kInputs = 32;
  constexpr size_t kDocs = 4096;
  constexpr int64_t kSlack = 64 << 10;
  auto dir = MemoryDir();
  auto writer =
    OpenWriter(dir, WriterOptions(DEFAULT_ROW_GROUP_SIZE, PlainColumns));
  const auto varied = VariedTexts(kDocs, GetParam());
  for (size_t i = 0; i != kInputs; ++i) {
    WriteNormedDocs(*writer, varied);
  }
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(kInputs, inputs.size());
  constexpr uint64_t kRows = kInputs * kDocs;
  std::vector<uint8_t> interleaved(kRows);
  for (uint64_t row = 0; row != kRows; ++row) {
    interleaved[row] = static_cast<uint8_t>(row % kInputs);
  }
  std::shuffle(interleaved.begin(), interleaved.end(), std::mt19937{5});
  irs::MergeOrder interleaved_order{kInputs, kRows};
  std::vector<uint32_t> interleaved_ranks(kRows);
  std::vector<uint32_t> next(kInputs);
  for (uint64_t row = 0; row != kRows; ++row) {
    const auto input = interleaved[row];
    interleaved_ranks[row] = input * kDocs + next[input]++;
    interleaved_order.Set(row, input);
  }
  while (interleaved_order.FinishStep()) {
  }
  std::vector<uint32_t> ranks(kRows);
  std::iota(ranks.begin(), ranks.end(), uint32_t{0});
  std::shuffle(ranks.begin(), ranks.end(), std::mt19937{9});
  irs::MergeOrder permuted_order{kInputs, kRows};
  for (uint64_t row = 0; row != kRows; ++row) {
    permuted_order.Set(row, static_cast<uint8_t>(ranks[row] / kDocs));
  }
  std::vector<uint32_t> permutation;
  permutation.assign(ranks.begin(), ranks.end());
  permuted_order.SetPermutation(std::move(permutation));
  while (permuted_order.FinishStep()) {
  }
  const auto column_id = NormColumnOf(*inputs.front());
  const struct {
    std::string_view name;
    const irs::MergeOrder* order;
    const std::vector<uint32_t>* ranks;
    irs::MergedDocOrder docs_order;
  } cases[] = {
    {"concatenated", nullptr, &ranks, irs::MergedDocOrder::Concatenated},
    {"interleaved", &interleaved_order, &interleaved_ranks,
     irs::MergedDocOrder::Interleaved},
    {"permuted", &permuted_order, &ranks, irs::MergedDocOrder::Permuted},
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    auto sources = MergeSourcesOf(inputs);
    const auto remaps = Remaps(inputs, *c.ranks, c.order != nullptr);
    for (size_t i = 0; i != sources.size(); ++i) {
      sources[i].remap = &remaps[i];
    }
    const auto charge = irs::NormMergeBytes(
      c.docs_order, irs::PlannedNorms(sources, kNormField), kRows, kInputs);
    CountingOutput out;
    irs::NormColumnWriter norms{column_id, 0,
                                [&]() -> duckdb::WriteStream& { return out; }};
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
    EXPECT_LE(peak, static_cast<int64_t>(charge) + kSlack);
  }
#endif
}

TEST_P(MergedNormsTest, InputsCoverEveryRegionShape) {
  const bool rare = std::get<1>(GetParam()) != 1;
  size_t multi_region = 0;
  size_t sparse = 0;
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
    sparse += column->Sparse();
    for (size_t r = 0; r != column->RegionCount(); ++r) {
      constant |= column->Region(r).bits == 0;
      escaped |= column->Region(r).exceptions;
    }
  }
  EXPECT_GE(rare ? sparse : multi_region, 4);
  EXPECT_TRUE(constant);
  EXPECT_TRUE(escaped);
}

INSTANTIATE_TEST_SUITE_P(MergedNorms, MergedNormsTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Values(1, 0.01)));

INSTANTIATE_TEST_SUITE_P(Rows, NormItemsTest,
                         ::testing::Values(1, 40, 100, 500));

}  // namespace
