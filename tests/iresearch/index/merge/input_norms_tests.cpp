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
#include <array>
#include <iresearch/formats/column/col_reader.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/norm_column_reader.hpp>
#include <iresearch/index/index_writer.hpp>
#include <iresearch/index/merge/input_norms.hpp>
#include <iresearch/index/merge/key_merge.hpp>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/merge/merge_order.hpp>
#include <iresearch/index/merge/merge_plan.hpp>
#include <iresearch/index/merge/norms_unit.hpp>
#include <iresearch/index/merge/sort_spec.hpp>
#include <iresearch/index/segment_reader_impl.hpp>
#include <iresearch/search/scorers/score_function.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index/doc_generator.hpp"
#include "index/merge/support/parallel_merge.hpp"
#include "index/merge/support/segment_gen.hpp"
#include "insert_field.hpp"
#include "tests_shared.hpp"

namespace {

using namespace tests::merge;

irs::ColumnOptions PlainColumns(irs::field_id) { return {}; }

struct InputShape {
  double delete_ratio;
  bool has_norm_field;
};

void WriteNormedDocs(tests::IndexWriter& writer,
                     std::span<const std::string> texts) {
  auto trx = writer.GetBatch();
  for (const auto& text : texts) {
    auto doc = trx.Insert();
    tests::TextField<std::string> normed{"normed", text, false,
                                         irs::IndexFeatures::Norm};
    normed.id = kNormField;
    tests::InsertField(doc, normed);
  }
  trx.Commit();
  ASSERT_TRUE(writer.RefreshCommit());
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

irs::field_id NormColumnOf(const irs::SubReader& segment) {
  const auto* field = segment.field(kNormField);
  return field == nullptr ? irs::field_limits::invalid() : field->meta().norm;
}

class InputNormsTest : public ::testing::TestWithParam<bool> {
 protected:
  void SetUp() final {
    const auto* sort = GetParam() ? &_sort : nullptr;
    auto options = irs::tests::DefaultWriterOptions();
    options.column_options = PlainColumns;
    options.row_group_size = kRegionRows;
    _writer = tests::IndexWriter::Make(_dir, tests::kOmCreate, std::move(options));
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
    ASSERT_EQ(0, _deleted->live_docs_count());

    for (size_t i = 0; i != _inputs.size(); ++i) {
      if (i == 2) {
        _doc_map.emplace_back(_deleted.get(), irs::IResourceManager::gNoop);
      }
      _doc_map.emplace_back(_inputs[i], irs::IResourceManager::gNoop);
    }

    irs::MergePlan plan{_out.Tracker(_meta.name),
                        _doc_map,
                        _meta,
                        nullptr,
                        irs::DuckDBEngine::Instance().instance(),
                        &_field_options,
                        {},
                        nullptr,
                        sort};
    ASSERT_TRUE(plan.Prepare(MergePool(1)));
    ASSERT_TRUE(irs::ExecuteMerge(plan));
    if (sort != nullptr) {
      for (const auto& input : _doc_map) {
        _order_map.emplace_back(input.reader, irs::IResourceManager::gNoop);
      }
      _order = std::make_unique<irs::KeyOrder>(_order_map, *sort, nullptr);
      ASSERT_TRUE(_order->Prepare(1, [] { return true; },
                                  {duckdb::TaskScheduler::GetScheduler(
                                     irs::DuckDBEngine::Instance().instance()),
                                   MergePool(1)}));
    }
    _merged = OpenSegment(_out, _meta, irs::tests::DefaultReaderOptions());
    ASSERT_NE(nullptr, _merged);
    const auto* field = _merged->field(kNormField);
    ASSERT_NE(nullptr, field);
    _column = field->meta().norm;
    ASSERT_TRUE(irs::field_limits::valid(_column));

    for (const auto& input : _doc_map) {
      _sources.push_back(irs::MergeSource{
        .reader = input.reader,
        .col_reader = input.reader->GetColReader(),
        .alive_count = input.reader->live_docs_count(),
        .remap = &input.remap,
      });
    }
  }

  const irs::NormColumnReader& MergedColumn() const {
    const auto* column = _merged->GetColReader()->NormColumn(_column);
    SDB_ASSERT(column != nullptr);
    return *column;
  }

  std::unique_ptr<irs::InputNormProvider> MakeBareProvider(
    irs::IResourceManager& memory = irs::IResourceManager::gNoop) const {
    return std::make_unique<irs::InputNormProvider>(
      _sources, memory, _order ? &_order->Order() : nullptr);
  }

  std::unique_ptr<irs::InputNormProvider> MakeProvider(
    irs::IResourceManager& memory = irs::IResourceManager::gNoop) const {
    auto provider = MakeBareProvider(memory);
    const auto& column = MergedColumn();
    provider->AddField(_column, kNormField, column.Sum(),
                       column.NonZeroCount());
    return provider;
  }

  irs::doc_id_t Docs() const {
    return static_cast<irs::doc_id_t>(_merged->docs_count());
  }

  static constexpr uint32_t kRegionRows = 256;

  tests::IndexDir _dir = MemoryDir();
  tests::IndexDir _out = MemoryDir();
  tests::IndexWriter::ptr _writer;
  irs::CompositeReader _reader;
  std::vector<const irs::SubReader*> _inputs;
  std::shared_ptr<const irs::SegmentReaderImpl> _deleted;
  irs::FunctionFieldOptions _field_options{
    PlainColumns,
    irs::tests::MakeNormColumnIdProvider(),
    DEFAULT_ROW_GROUP_SIZE,
    {}};
  irs::MergeDocMap _doc_map{{irs::IResourceManager::gNoop}};
  irs::SegmentMeta _meta;
  std::shared_ptr<const irs::SegmentReaderImpl> _merged;
  irs::field_id _column = irs::field_limits::invalid();
  std::vector<irs::MergeSource> _sources;
  const std::vector<irs::SortKey> _sort{{{.column = kFirstColumn}}};
  irs::MergeDocMap _order_map{{irs::IResourceManager::gNoop}};
  std::unique_ptr<irs::KeyOrder> _order;
};

TEST_P(InputNormsTest, PermutedNormsFollowTheirRows) {
  irs::MergeDocMap map{{irs::IResourceManager::gNoop}};
  for (const auto& input : _doc_map) {
    map.emplace_back(input.reader, irs::IResourceManager::gNoop);
  }
  irs::KeyOrder order{map, _sort, nullptr, false};
  ASSERT_TRUE(order.Prepare(
    1, [] { return true; },
    {duckdb::TaskScheduler::GetScheduler(
       irs::DuckDBEngine::Instance().instance()),
     MergePool(1)}));
  const auto& merged = order.Order();
  ASSERT_TRUE(merged.Permuted());
  std::vector<irs::MergeSource> sources;
  for (const auto& input : map) {
    sources.push_back(irs::MergeSource{
      .reader = input.reader,
      .col_reader = input.reader->GetColReader(),
      .alive_count = input.reader->live_docs_count(),
      .remap = &input.remap,
    });
  }
  const auto rows = merged.Rows();
  {
    irs::ColWriter out{_out.Db(), _out.Tracker("permuted")};
    ASSERT_TRUE(irs::RunSteps(*irs::MergeNormColumn(out.StreamNormColumn(_column),
                                                    kNormField, sources,
                                                    &merged),
                              [] { return true; }));
    ASSERT_TRUE(out.Commit(rows));
  }
  irs::ColReader reader = irs::tests::OpenColReader(_out, "permuted");
  const auto* column = reader.NormColumn(_column);
  ASSERT_NE(nullptr, column);
  std::vector<uint32_t> actual(rows);
  for (size_t r = 0; r != column->RegionCount(); ++r) {
    const auto& region = column->Region(r);
    for (auto doc = region.first_doc; doc != region.end_doc;) {
      const auto n = std::min<irs::doc_id_t>(region.end_doc - doc, 4096);
      column->Decode(doc, n, actual.data() + (doc - irs::doc_limits::min()));
      doc += n;
    }
  }
  const auto inputs = merged.Inputs();
  size_t nonzero = 0;
  for (size_t i = 0; i != map.size(); ++i) {
    const auto& input = map[i];
    const auto norm_column = NormColumnOf(*input.reader);
    auto norms = irs::field_limits::valid(norm_column)
                   ? input.reader->norms(norm_column)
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
  auto options = irs::tests::DefaultWriterOptions();
  options.column_options = PlainColumns;
  auto writer =
    tests::IndexWriter::Make(dir, tests::kOmCreate, std::move(options));
  WriteNormedDocs(*writer,
                  std::vector<std::string>(kDocs, "alpha beta gamma"));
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
                                       .col_reader = input->GetColReader(),
                                       .alive_count = input->live_docs_count()});
    starts.push_back(live.size());
    auto norms = input->norms(NormColumnOf(*input));
    ASSERT_NE(nullptr, norms);
    for (irs::doc_id_t doc = irs::doc_limits::min();
         doc <= input->docs_count(); ++doc) {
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
    {
      irs::ColWriter col{out.Db(), out.Tracker(std::string{c.name})};
      auto& norms = col.StreamNormColumn(column_id);
      const auto item =
        irs::MergeNormColumn(norms, kNormField, sources, c.order);
      size_t steps = 0;
      for (auto before = norms.RowCount(); item->Step();
           before = norms.RowCount()) {
        ASSERT_LE(norms.RowCount() - before, irs::kMergeStepRows);
        ++steps;
      }
      EXPECT_LT(rows / irs::kMergeStepRows, steps);
      ASSERT_TRUE(col.Commit(rows));
    }
    irs::ColReader merged = irs::tests::OpenColReader(out, std::string{c.name});
    const auto* column = merged.NormColumn(column_id);
    ASSERT_NE(nullptr, column);
    std::vector<uint32_t> actual(rows);
    for (size_t r = 0; r != column->RegionCount(); ++r) {
      const auto& region = column->Region(r);
      for (auto doc = region.first_doc; doc != region.end_doc;) {
        const auto n = std::min<irs::doc_id_t>(region.end_doc - doc, 4096);
        column->Decode(doc, n, actual.data() + (doc - irs::doc_limits::min()));
        doc += n;
      }
    }
    for (uint64_t row = 0; row != rows; ++row) {
      ASSERT_EQ(live[(*c.ranks)[row]], actual[row]) << "row " << row;
    }
  }
}

TEST_P(InputNormsTest, LiveStatsMatchTheMergedColumn) {
  const auto run = [] { return true; };
  irs::LiveNormStats stats;
  ASSERT_TRUE(
    irs::RunSteps(*irs::CountLiveNorms(kNormField, _sources, stats), run));
  EXPECT_TRUE(stats.present);
  EXPECT_EQ(MergedColumn().Sum(), stats.sum);
  EXPECT_EQ(MergedColumn().NonZeroCount(), stats.non_zero);
  irs::LiveNormStats absent;
  ASSERT_TRUE(
    irs::RunSteps(*irs::CountLiveNorms(kIdField, _sources, absent), run));
  EXPECT_FALSE(absent.present);
}

TEST(NormItemsTest, LiveStatsDecodeAtMostAStepOfDeletedDocsAtATime) {
  constexpr size_t kDocs = 2 * irs::kMergeStepRows + 1000;
  auto dir = MemoryDir();
  auto options = irs::tests::DefaultWriterOptions();
  options.column_options = PlainColumns;
  auto writer =
    tests::IndexWriter::Make(dir, tests::kOmCreate, std::move(options));
  WriteNormedDocs(*writer,
                  std::vector<std::string>(kDocs, "alpha beta gamma"));
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(1, inputs.size());
  const auto deleted = AllDeleted(*inputs.front());
  const std::vector<irs::MergeSource> sources{
    {.reader = deleted.get(), .col_reader = deleted->GetColReader()}};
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

TEST_P(InputNormsTest, EveryDocReadsTheMergedValue) {
  const auto provider = MakeProvider();
  auto expected = _merged->norms(_column);
  auto actual = provider->norms(_column);
  ASSERT_NE(nullptr, expected);
  ASSERT_NE(nullptr, actual);
  EXPECT_EQ(expected->GetAvg(), actual->GetAvg());
  size_t zeros = 0;
  for (auto doc = irs::doc_limits::min(); doc <= Docs(); ++doc) {
    const auto value = actual->Get(doc);
    EXPECT_EQ(expected->Get(doc), value) << doc;
    zeros += value == 0;
  }
  EXPECT_NE(0, zeros);
}

TEST_P(InputNormsTest, BlocksReadTheMergedValues) {
  const auto provider = MakeProvider();
  auto expected = _merged->norms(_column);
  auto actual = provider->norms(_column);
  std::array<irs::doc_id_t, irs::kPostingBlock> docs;
  std::array<uint32_t, irs::kPostingBlock> want;
  std::array<uint32_t, irs::kPostingBlock> got;
  for (auto first = irs::doc_limits::min();
       first + irs::kPostingBlock <= Docs() + 1; first += 61) {
    for (size_t i = 0; i != docs.size(); ++i) {
      docs[i] = static_cast<irs::doc_id_t>(first + i);
    }
    expected->GetPostingBlock(docs, want, irs::doc_limits::invalid());
    actual->GetPostingBlock(docs, got, irs::doc_limits::invalid());
    EXPECT_EQ(want, got) << first;
    const auto score_docs = std::span<const irs::doc_id_t, irs::kScoreBlock>{
      docs.data(), irs::kScoreBlock};
    expected->GetScoreBlock(score_docs, std::span<uint32_t, irs::kScoreBlock>{
                                          want.data(), irs::kScoreBlock});
    actual->GetScoreBlock(score_docs, std::span<uint32_t, irs::kScoreBlock>{
                                        got.data(), irs::kScoreBlock});
    EXPECT_EQ(want, got) << first;
  }
}

TEST_P(InputNormsTest, SparseRunsReadTheMergedValues) {
  const auto provider = MakeProvider();
  auto expected = _merged->norms(_column);
  auto actual = provider->norms(_column);
  std::mt19937_64 rng{5};
  std::vector<irs::doc_id_t> docs;
  std::vector<uint32_t> want;
  std::vector<uint32_t> got;
  for (size_t round = 0; round != 200; ++round) {
    docs.clear();
    const auto step = 1 + rng() % 97;
    for (auto doc = static_cast<irs::doc_id_t>(1 + rng() % Docs());
         doc <= Docs() && docs.size() < irs::kPostingBlock;
         doc += static_cast<irs::doc_id_t>(1 + rng() % step)) {
      docs.push_back(doc);
    }
    want.assign(docs.size(), 1);
    got.assign(docs.size(), 1);
    expected->Get(docs, want);
    actual->Get(docs, got);
    EXPECT_EQ(want, got) << round;
  }
  actual->Get(std::span<const irs::doc_id_t>{}, std::span<uint32_t>{});
}

TEST_P(InputNormsTest, RunsJumpingOverInputsReadTheMergedValues) {
  const auto provider = MakeProvider();
  auto expected = _merged->norms(_column);
  auto actual = provider->norms(_column);
  const std::array<irs::doc_id_t, 4> docs{irs::doc_limits::min(), Docs() / 3,
                                          2 * Docs() / 3, Docs()};
  std::array<uint32_t, 4> want{};
  std::array<uint32_t, 4> got{};
  expected->Get(docs, want);
  actual->Get(docs, got);
  EXPECT_EQ(want, got);
  EXPECT_EQ(expected->Get(irs::doc_limits::min()),
            actual->Get(irs::doc_limits::min()));
}

TEST_P(InputNormsTest, InputsCoverEveryRegionShape) {
  size_t multi_region = 0;
  bool constant = false;
  bool escaped = false;
  for (const auto* input : _inputs) {
    const auto id = NormColumnOf(*input);
    if (!irs::field_limits::valid(id)) {
      continue;
    }
    const auto* column = input->GetColReader()->NormColumn(id);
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

TEST(InputNormsWideTest, FarApartPostingBlocksReadTheMergedValues) {
  const auto dir = MemoryDir();
  auto options = irs::tests::DefaultWriterOptions();
  options.column_options = PlainColumns;
  auto writer = tests::IndexWriter::Make(dir, tests::kOmCreate, std::move(options));
  Generator gen{29};
  constexpr size_t kDocs = 20000;
  for (size_t s = 0; s != 2; ++s) {
    WriteNormedDocs(*writer, RandomTexts(gen, kDocs, 20));
  }
  const auto reader = writer->GetSnapshot();
  const auto inputs = Segments(reader);
  ASSERT_EQ(2, inputs.size());
  irs::MergeDocMap doc_map{{irs::IResourceManager::gNoop}};
  for (const auto* input : inputs) {
    doc_map.emplace_back(input, irs::IResourceManager::gNoop);
  }
  irs::FunctionFieldOptions field_options{
    PlainColumns,
    irs::tests::MakeNormColumnIdProvider(),
    DEFAULT_ROW_GROUP_SIZE,
    {}};
  irs::SegmentMeta meta;
  const auto out = MemoryDir();
  irs::MergePlan plan{out.Tracker(meta.name),
                      doc_map,
                      meta,
                      nullptr,
                      irs::DuckDBEngine::Instance().instance(),
                      &field_options,
                      {},
                      nullptr};
  ASSERT_TRUE(plan.Prepare(MergePool(1)));
  ASSERT_TRUE(irs::ExecuteMerge(plan));
  const auto merged = OpenSegment(out, meta, irs::tests::DefaultReaderOptions());
  ASSERT_NE(nullptr, merged);
  const auto column = NormColumnOf(*merged);
  ASSERT_TRUE(irs::field_limits::valid(column));

  std::vector<irs::MergeSource> sources;
  for (const auto& input : doc_map) {
    sources.push_back(irs::MergeSource{
      .reader = input.reader,
      .col_reader = input.reader->GetColReader(),
      .alive_count = input.reader->live_docs_count(),
      .remap = &input.remap,
    });
  }
  irs::InputNormProvider provider{sources, irs::IResourceManager::gNoop};
  const auto* merged_column = merged->GetColReader()->NormColumn(column);
  ASSERT_NE(nullptr, merged_column);
  provider.AddField(column, kNormField, merged_column->Sum(),
                    merged_column->NonZeroCount());
  auto expected = merged->norms(column);
  auto actual = provider.norms(column);
  std::array<irs::doc_id_t, irs::kPostingBlock> docs;
  std::array<uint32_t, irs::kPostingBlock> want;
  std::array<uint32_t, irs::kPostingBlock> got;
  for (const irs::doc_id_t step : {1, 70, 150}) {
    for (size_t k = 0; k != docs.size(); ++k) {
      docs[k] = static_cast<irs::doc_id_t>(irs::doc_limits::min() + k * step);
    }
    ASSERT_LE(docs.back(), merged->docs_count());
    expected->GetPostingBlock(docs, want, irs::doc_limits::invalid());
    actual->GetPostingBlock(docs, got, irs::doc_limits::invalid());
    EXPECT_EQ(want, got) << step;
  }
}

TEST_P(InputNormsTest, UnknownColumnHasNoNorms) {
  const auto provider = MakeProvider();
  EXPECT_EQ(nullptr, provider->norms(_column + 1000));
}

TEST_P(InputNormsTest, AverageOfOnlyZerosIsZero) {
  auto provider = MakeBareProvider();
  provider->AddField(_column, kNormField, 0, 0);
  auto reader = provider->norms(_column);
  ASSERT_NE(nullptr, reader);
  EXPECT_EQ(irs::score_t{}, reader->GetAvg());
}

TEST_P(InputNormsTest, DocMapsAreChargedOnlyOnceNormsAreRead) {
  MaxMemoryCounter memory;
  {
    const auto provider = MakeProvider(memory);
    EXPECT_EQ(0, memory.current);
    auto first = provider->norms(_column);
    const auto charged = memory.current;
    EXPECT_GE(charged,
              (_inputs[1]->live_docs_count() + _inputs[2]->live_docs_count() +
               _inputs[4]->live_docs_count()) *
                sizeof(irs::doc_id_t));
    auto second = provider->norms(_column);
    EXPECT_EQ(charged, memory.current);
  }
  EXPECT_EQ(0, memory.current);
}

INSTANTIATE_TEST_SUITE_P(InputNorms, InputNormsTest, ::testing::Bool());

}  // namespace
