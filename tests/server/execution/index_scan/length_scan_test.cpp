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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/writer.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/meta/enum_name.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/index_scan/table_filter_iterator.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/scripted_file_system.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using irs::ColumnOutput;
using irs::ScanColumn;

constexpr uint32_t kRgSize = 8 * STANDARD_VECTOR_SIZE;
constexpr uint64_t kRows = 8 * kRgSize;
constexpr irs::field_id kS = 1;
constexpr irs::field_id kNext = 2;

class LengthScanTest
  : public TestBase,
    public testing::WithParamInterface<std::tuple<irs::Compression, bool>> {};

TEST_P(LengthScanTest, LengthsAndEmptinessNeverReadTheTexts) {
  const auto compression = std::get<0>(GetParam());
  const auto repeats = std::get<1>(GetParam());
  const auto value = [&](uint64_t row) {
    if (row % 13 == 0) {
      return std::string{};
    }
    const auto key = repeats ? row * 7919 % 5003 : row;
    return absl::StrCat("https://example.org/", key % 977, "/item/",
                        (key * 7919) % 100003, "?ref=", key);
  };
  tests::IndexDir mem{TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{mem.Tracker("seg")};
    auto& cw =
      w.OpenColumn(kS, duckdb::LogicalType::VARCHAR,
                   {.row_group_size = kRgSize, .compression = compression});
    auto& next = w.OpenColumn(kNext, duckdb::LogicalType::BIGINT,
                              {.row_group_size = kRgSize});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector vs{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* ds = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vs);
      duckdb::Vector vn{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* dn = duckdb::FlatVector::GetDataMutable<int64_t>(vn);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        ds[k] = duckdb::StringVector::AddString(vs, value(pos + k));
        dn[k] = static_cast<int64_t>((pos + k) * 0x9E3779B97F4A7C15ULL);
      }
      duckdb::FlatVector::SetSize(vs, STANDARD_VECTOR_SIZE);
      duckdb::FlatVector::SetSize(vn, STANDARD_VECTOR_SIZE);
      cw.Append(vs, STANDARD_VECTOR_SIZE);
      next.Append(vn, STANDARD_VECTOR_SIZE);
    }
    w.Commit(0);
    mem.Seal("seg", *w.TakeReader());
  }

  tests::ScriptedFileSystem fs{mem.Fs()};
  auto meta = mem.ReadMeta("seg");
  const auto written =
    tests::MakeSegment(1, kRows, kRows, 0,
                       std::make_unique<irs::SegmentReader>(
                         irs::format_utils::OpenInput(
                           fs, mem.Root(), irs::FileName("seg", irs::kColFile),
                           mem.Written("seg").Size(irs::kColFile), {},
                           duckdb::MappedFileAccess::SEQUENTIAL),
                         std::move(meta)));
  const auto segment = written.View();
  const auto& r = written.segment->Reader();
  irs::ReadContext ctx{r};
  ASSERT_NE(fs.mapped, nullptr);
  auto& mapping = *fs.mapped;
  const auto& col = *r.Column(kS);
  const auto blocks = col.DataBlocks();
  ASSERT_EQ(kRows / kRgSize, blocks.size());
  const auto page = tests::ScriptedMapping::Page();
  const auto* base = r.File()->Data();

  struct Pages {
    uint64_t first;
    uint64_t end;
  };
  const auto inside = [&](uint64_t offset, uint64_t end) {
    const auto first = (offset + page - 1) / page;
    return Pages{first, std::max(first, end / page)};
  };
  std::vector<Pages> texts;
  for (const auto& block : blocks) {
    ASSERT_EQ(irs::codecs::Kind::Texts, block.codec->kind);
    ASSERT_LT(0, block.front_size);
    ASSERT_LT(block.front_size, block.byte_size);
    texts.push_back(
      inside(block.file_offset + block.front_size + irs::encoding::kReadSlack,
             block.file_offset + block.byte_size));
    ASSERT_LT(texts.back().first, texts.back().end);
    ASSERT_NE(0, block.shared_size);
    ASSERT_EQ(blocks.front().shared_offset, block.shared_offset);
  }
  const auto pool =
    inside(blocks.front().shared_offset,
           blocks.front().shared_offset + blocks.front().shared_size);
  const auto resident = [&](const Pages& pages) {
    uint64_t count = 0;
    for (auto at = pages.first; at < pages.end; ++at) {
      count += duckdb::PageResidency::IsResident(base + at * page, 1) ? 1 : 0;
    }
    return count;
  };
  const auto expect_untouched = [&] {
    for (size_t block = 0; block != blocks.size(); ++block) {
      EXPECT_EQ(0, resident(texts[block])) << "block " << block;
    }
    EXPECT_EQ(0, resident(pool));
  };
  const auto expect_read = [&] {
    for (size_t block = 0; block != blocks.size(); ++block) {
      EXPECT_EQ(texts[block].end - texts[block].first, resident(texts[block]))
        << "block " << block;
    }
    EXPECT_EQ(pool.end - pool.first, resident(pool));
  };

  const auto scan = [&](const ScanColumn& column) {
    auto state = col.InitScan(ctx);
    state.column = column;
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector result{column.Type(col.Type()), STANDARD_VECTOR_SIZE};
      col.Scan(state, result, STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; k += 7) {
        const auto text = value(pos + k);
        const auto got = result.GetValue(k);
        switch (column.Output()) {
          case ColumnOutput::Values:
            ASSERT_EQ(text, duckdb::StringValue::Get(got)) << pos + k;
            break;
          case ColumnOutput::NonZeroLength:
            ASSERT_EQ(text.empty() ? 0 : 1, got.GetValue<int64_t>()) << pos + k;
            break;
          default:
            ASSERT_EQ(text.size(), got.GetValue<uint64_t>()) << pos + k;
            break;
        }
      }
    }
  };
  const auto gather = [&](const ScanColumn& column) {
    auto state = col.InitScan(ctx);
    state.column = column;
    for (uint64_t pos = 0; pos < kRows; pos += kRgSize) {
      duckdb::SelectionVector sel{2};
      sel.set_index(0, 5);
      sel.set_index(1, 1031);
      duckdb::Vector result{column.Type(col.Type()), STANDARD_VECTOR_SIZE};
      col.GatherDense(state, pos, sel, 2, STANDARD_VECTOR_SIZE, result);
      EXPECT_EQ(value(pos + 5).size(), result.GetValue(0).GetValue<uint64_t>());
      EXPECT_EQ(value(pos + 1031).size(),
                result.GetValue(1).GetValue<uint64_t>());
    }
  };
  const auto nonempty = [&](uint64_t rows,
                            std::optional<ScanColumn> projected = {}) {
    duckdb::Connection con;
    const auto filter = duckdb::ExpressionFilter::CreateComparisonFilter(
      duckdb::ExpressionType::COMPARE_NOTEQUAL, duckdb::Value{""});
    const auto split = irs::ScanFilter::Of(*filter->expr);
    const irs::ColFilterSpec spec{.field = kS,
                                  .filter = filter.get(),
                                  .type = &col.Type(),
                                  .split = &*split};
    irs::ColFilterStateCache states;
    irs::ColFilterChain chain;
    chain.Bind(segment, ctx, {&spec, 1}, *con.context, states);
    duckdb::DataChunk output;
    if (projected) {
      output.Initialize(duckdb::Allocator::DefaultAllocator(),
                        {projected->Type(col.Type())});
      EXPECT_EQ(chain.AttachOutputSlot(kS, 0, *projected),
                projected->Output() == ColumnOutput::CharLength);
    }
    chain.FinishBind();
    uint64_t kept = 0;
    for (uint64_t pos = 0; pos < rows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        sel.set_index(k, k);
      }
      output.Reset();
      kept +=
        chain.FilterWindow(pos, STANDARD_VECTOR_SIZE, sel, STANDARD_VECTOR_SIZE,
                           projected ? &output : nullptr);
    }
    return kept;
  };
  const auto forget = [&] {
    mapping.KeepUntil(0);
    mapping.faults = 0;
  };
  const auto kept_of = [](uint64_t rows) { return rows - (rows + 12) / 13; };

  forget();
  EXPECT_EQ(kept_of(STANDARD_VECTOR_SIZE), nonempty(STANDARD_VECTOR_SIZE));
  EXPECT_EQ(0, mapping.faults);
  expect_untouched();

  for (const auto output :
       {ColumnOutput::ByteLength, ColumnOutput::NonZeroLength,
        ColumnOutput::CharLength}) {
    SCOPED_TRACE(magic_enum::enum_name(output));
    forget();
    ASSERT_NO_FATAL_FAILURE(scan(ScanColumn{output}));
    EXPECT_EQ(0, mapping.faults);
    expect_untouched();
  }
  forget();
  ASSERT_NO_FATAL_FAILURE(gather(ScanColumn{ColumnOutput::ByteLength}));
  expect_untouched();
  forget();
  EXPECT_EQ(kept_of(kRows), nonempty(kRows));
  expect_untouched();
  forget();
  EXPECT_EQ(kept_of(kRows),
            nonempty(kRows, ScanColumn{ColumnOutput::CharLength}));
  expect_untouched();

  forget();
  EXPECT_EQ(kept_of(kRows),
            nonempty(kRows, ScanColumn{ColumnOutput::Substring, 0, 30}));
  expect_read();
  forget();
  ASSERT_NO_FATAL_FAILURE(scan(ScanColumn{}));
  EXPECT_EQ(0, mapping.faults);
  expect_read();
}

INSTANTIATE_TEST_SUITE_P(
  Texts, LengthScanTest,
  testing::Combine(testing::ValuesIn(tests::kCompressions), testing::Bool()),
  [](const auto& info) {
    return absl::StrCat(magic_enum::enum_name(std::get<0>(info.param).kind),
                        std::get<1>(info.param) ? "Repeated" : "Distinct");
  });

}  // namespace
