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
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/writer.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/types/value.hpp"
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

using enum duckdb::CompressionType;

class LengthScanTest : public TestBase {};

TEST_F(LengthScanTest, BlocksAreReadUpToTheirStrings) {
  using irs::ColumnOutput;
  using irs::ScanColumn;
  constexpr uint32_t kRgSize = 4 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 8 * kRgSize;
  constexpr irs::field_id kS = 1;
  constexpr irs::field_id kNext = 2;
  const auto value = [](uint64_t row) {
    if (row % 13 == 0) {
      return std::string{};
    }
    return absl::StrCat("https://example.org/", row % 977, "/item/",
                        (row * 7919) % 100003, "?ref=", row);
  };
  for (const auto codec :
       {COMPRESSION_DICT_LZ4, COMPRESSION_LZ4, COMPRESSION_DICT_ZSTD,
        COMPRESSION_DICT_FSST, COMPRESSION_FSST, COMPRESSION_UNCOMPRESSED}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    const bool stored =
      codec != COMPRESSION_DICT_FSST && codec != COMPRESSION_FSST;
    tests::IndexDir mem{TestEnv::MemoryRoot()};
    {
      irs::ColWriter w{mem.Tracker("seg"), irs::WriteTier::Merge};
      auto& cw =
        w.OpenColumn(kS, duckdb::LogicalType::VARCHAR,
                     {.row_group_size = kRgSize, .compression = codec});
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
    const auto written = tests::MakeSegment(
      1, kRows, kRows, 0,
      std::make_unique<irs::SegmentReader>(
        irs::format_utils::OpenInput(fs, mem.Root(),
                                     irs::FileName("seg", irs::kColFile),
                                     mem.Written("seg").Size(irs::kColFile), {},
                                     duckdb::MappedFileAccess::SEQUENTIAL),
        std::move(meta)));
    const auto segment = written.View();
    const auto& r = written.segment->Reader();
    irs::ReadContext ctx{r};
    ASSERT_NE(fs.mapped, nullptr);
    auto& mapping = *fs.mapped;
    const auto& col = *r.Column(kS);
    const ScanColumn octets{ColumnOutput::ByteLength};
    const ScanColumn values;
    const auto blocks = col.DataBlocks();
    ASSERT_GT(blocks.size(), 4);
    const auto page = tests::ScriptedMapping::Page();
    const auto* base = r.File()->Data();
    std::vector<uint64_t> string_pages;
    uint64_t strings = 0;
    for (const auto& b : blocks) {
      ASSERT_EQ(b.codec->type, codec);
      const auto functions = [&](ColumnOutput output) {
        const auto column = ScanColumn{output}.ForBlock(b.statistics);
        return b.codec->Functions(column.Output());
      };
      const auto* at = base + b.file_offset;
      const uint64_t strings_at =
        codec == COMPRESSION_UNCOMPRESSED
          ? duckdb::Load<uint32_t>(at + sizeof(uint32_t)) -
              duckdb::Load<uint32_t>(at)
          : duckdb::Load<irs::codecs::Header>(at).off_symtab;
      EXPECT_TRUE(functions(ColumnOutput::Values).reads_texts);
      EXPECT_EQ(functions(ColumnOutput::ByteLength).reads_texts, !stored);
      EXPECT_EQ(functions(ColumnOutput::CharLength).reads_texts, !stored);
      const auto lengths = functions(ColumnOutput::NonZeroLength);
      ASSERT_FALSE(lengths.reads_texts);
      const auto codes =
        lengths.codes_range(at, b.byte_size, b.tuple_count, codec);
      EXPECT_EQ(codes.offset + codes.size, strings_at);
      const auto first = (b.file_offset + strings_at + page - 1) / page;
      const auto end = b.file_offset + b.byte_size;
      if (!string_pages.empty() && end > first * page) {
        strings += end - first * page;
      }
      string_pages.push_back(first);
    }
    const auto resident_in = [&](size_t from, size_t to) {
      uint64_t bytes = 0;
      for (size_t i = from; i < to; ++i) {
        const auto end = blocks[i].file_offset + blocks[i].byte_size;
        for (auto at = string_pages[i] * page; at < end; at += page) {
          if (duckdb::PageResidency::IsResident(base + at, 1)) {
            bytes += std::min(page, end - at);
          }
        }
      }
      return bytes;
    };
    const auto resident = [&] { return resident_in(1, blocks.size()); };
    const auto scan = [&](const ScanColumn& column) {
      const auto output = column.Output();
      auto state = col.InitScan(ctx);
      state.column = column;
      for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
        duckdb::Vector result{column.Type(col.Type()), STANDARD_VECTOR_SIZE};
        col.Scan(state, result, STANDARD_VECTOR_SIZE);
        result.Flatten();
        if (output != ColumnOutput::ByteLength) {
          continue;
        }
        const auto* lengths = duckdb::FlatVector::GetData<int64_t>(result);
        for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
          ASSERT_EQ(lengths[k], static_cast<int64_t>(value(pos + k).size()))
            << "row " << pos + k;
        }
      }
    };
    const auto fetch = [&](const ScanColumn& column) {
      auto state = col.InitScan(ctx);
      state.column = column;
      for (uint64_t pos = 0; pos < kRows; pos += kRgSize) {
        duckdb::SelectionVector sel{2};
        sel.set_index(0, 5);
        sel.set_index(1, 1031);
        duckdb::Vector result{column.Type(col.Type()), STANDARD_VECTOR_SIZE};
        col.GatherDense(state, pos, sel, 2, STANDARD_VECTOR_SIZE, result);
        result.Flatten();
        const auto* lengths = duckdb::FlatVector::GetData<int64_t>(result);
        EXPECT_EQ(lengths[0], static_cast<int64_t>(value(pos + 5).size()));
        EXPECT_EQ(lengths[1], static_cast<int64_t>(value(pos + 1031).size()));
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
        kept += chain.FilterWindow(pos, STANDARD_VECTOR_SIZE, sel,
                                   STANDARD_VECTOR_SIZE,
                                   projected ? &output : nullptr);
      }
      return kept;
    };
    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(0));
    mapping.faults = 0;
    EXPECT_EQ(nonempty(STANDARD_VECTOR_SIZE),
              STANDARD_VECTOR_SIZE - (STANDARD_VECTOR_SIZE + 12) / 13);
    EXPECT_EQ(mapping.faults, 0);
    EXPECT_EQ(resident_in(0, blocks.size()), 0);
    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(0));
    EXPECT_EQ(nonempty(kRows), kRows - (kRows + 12) / 13);
    EXPECT_LT(resident() * 4, strings);
    EXPECT_LT(resident_in(0, 1), page);
    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(0));
    const ScanColumn start{ColumnOutput::Substring, 0, 30};
    EXPECT_EQ(nonempty(kRows, start), kRows - (kRows + 12) / 13);
    EXPECT_GE(resident() * 4, strings * 3);
    if (!stored) {
      continue;
    }
    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(0));
    EXPECT_EQ(nonempty(kRows, ScanColumn{ColumnOutput::CharLength}),
              kRows - (kRows + 12) / 13);
    EXPECT_LT(resident() * 4, strings);
    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(0));
    ASSERT_NO_FATAL_FAILURE(scan(octets));
    EXPECT_LT(resident() * 4, strings);
    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(0));
    ASSERT_NO_FATAL_FAILURE(fetch(octets));
    EXPECT_LT(resident() * 4, strings);
    ASSERT_NO_FATAL_FAILURE(mapping.KeepUntil(0));
    ASSERT_NO_FATAL_FAILURE(scan(values));
    EXPECT_GE(resident() * 4, strings * 3);
  }
}

}  // namespace
