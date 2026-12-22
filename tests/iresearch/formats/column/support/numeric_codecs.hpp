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

#pragma once

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include "iresearch/utils/compression/type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/formats/column/codecs/dictionary_cache.hpp"
#include "iresearch/formats/column/codecs/numeric/reader.hpp"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/internal/gather_arms.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/host.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace tests::numeric_codecs {

inline constexpr irs::field_id kField = 3;

inline constexpr std::string_view kSeg = "seg";

using Gen = std::function<std::optional<int64_t>(uint64_t)>;

struct Rows2 {
  const uint64_t* p;
  size_t n;
  size_t size() const noexcept { return n; }
  uint64_t operator[](size_t i) const noexcept { return p[i]; }
};

inline uint64_t Mix(uint64_t g) noexcept {
  g += 0x9E3779B97F4A7C15ULL;
  g = (g ^ (g >> 30)) * 0xBF58476D1CE4E5B9ULL;
  g = (g ^ (g >> 27)) * 0x94D049BB133111EBULL;
  return g ^ (g >> 31);
}

struct Shape {
  const char* name;
  Gen gen;
};

inline const std::vector<Shape>& Shapes() {
  static const std::vector<Shape> kShapes{
    {"sorted", [](uint64_t g) { return static_cast<int64_t>(g / 37); }},
    {"clustered",
     [](uint64_t g) {
       return static_cast<int64_t>(1'000'000 + g * 3 + Mix(g) % 5);
     }},
    {"low_cardinality",
     [](uint64_t g) -> std::optional<int64_t> {
       if (g % 11 == 0) {
         return std::nullopt;
       }
       return static_cast<int64_t>(Mix(g / 3) % 17) * 1000 - 3000;
     }},
    {"small_range",
     [](uint64_t g) { return static_cast<int64_t>(Mix(g) % 3000) + 7; }},
    {"random", [](uint64_t g) { return static_cast<int64_t>(Mix(g)); }},
    {"runs",
     [](uint64_t g) -> std::optional<int64_t> {
       if (g / 700 % 5 == 2) {
         return std::nullopt;
       }
       return static_cast<int64_t>(Mix(g / 4000) % 100000);
     }},
    {"periodic_runs",
     [](uint64_t g) { return static_cast<int64_t>(g / 7 % 4) * 1'000'003; }},
    {"hashes_with_repeats",
     [](uint64_t g) { return static_cast<int64_t>(Mix(Mix(g) % 5000)); }},
    {"negative", [](uint64_t g) { return -static_cast<int64_t>(g * 977); }},
    {"second_timestamps",
     [](uint64_t g) -> std::optional<int64_t> {
       if (g % 13 == 5) {
         return std::nullopt;
       }
       return static_cast<int64_t>(1'700'000'000 + g / 3 + Mix(g) % 7) *
              1'000'000;
     }},
    {"negative_multiples",
     [](uint64_t g) {
       return (static_cast<int64_t>(Mix(g) % 101) - 50) * 86'400;
     }},
    {"skewed_offsets",
     [](uint64_t g) {
       const auto m = Mix(g);
       return static_cast<int64_t>(1'000'000'000'000LL +
                                   (m % 100 < 95 ? m % 256 : m % 65536));
     }},
    {"drifting_runs",
     [](uint64_t g) {
       static const auto kRuns = [] {
         std::vector<int64_t> values;
         for (uint64_t r = 0; values.size() < 200'000; ++r) {
           const auto length = 4 + Mix(r) % 2;
           const auto v =
             static_cast<int64_t>(r / 4096 * 50'000 + Mix(r ^ 0x5bd1e995) % 16);
           values.insert(values.end(), length, v);
         }
         return values;
       }();
       return kRuns[g % kRuns.size()];
     }},
    {"sparse_values",
     [](uint64_t g) {
       return static_cast<int64_t>(Mix(g) % 120) * 104'729 - 50'000;
     }},
    {"short_hash_runs",
     [](uint64_t g) { return static_cast<int64_t>(Mix(g / 3)); }},
    {"extremes",
     [](uint64_t g) -> std::optional<int64_t> {
       static constexpr int64_t kValues[] = {
         std::numeric_limits<int64_t>::min(),
         std::numeric_limits<int64_t>::max(),
         0,
         -1,
         1,
         -128,
         127,
         255,
         -32768,
         32767,
         65535,
         std::numeric_limits<int32_t>::min(),
         std::numeric_limits<int32_t>::max(),
         std::numeric_limits<uint32_t>::max(),
       };
       if (g % 7 == 3) {
         return std::nullopt;
       }
       const auto run = g % 3 == 0 ? g / 64 : Mix(g);
       return kValues[run % std::size(kValues)];
     }},
    {"min_and_zero",
     [](uint64_t g) {
       return g % 3 == 0 ? std::numeric_limits<int64_t>::min() : int64_t{0};
     }},
  };
  return kShapes;
}

inline duckdb::Value Cast(int64_t v, const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN:
      return duckdb::Value::BOOLEAN(v != 0);
    case duckdb::LogicalTypeId::TINYINT:
      return duckdb::Value::TINYINT(static_cast<int8_t>(v));
    case duckdb::LogicalTypeId::SMALLINT:
      return duckdb::Value::SMALLINT(static_cast<int16_t>(v));
    case duckdb::LogicalTypeId::INTEGER:
      return duckdb::Value::INTEGER(static_cast<int32_t>(v));
    case duckdb::LogicalTypeId::BIGINT:
      return duckdb::Value::BIGINT(v);
    case duckdb::LogicalTypeId::UTINYINT:
      return duckdb::Value::UTINYINT(static_cast<uint8_t>(v));
    case duckdb::LogicalTypeId::USMALLINT:
      return duckdb::Value::USMALLINT(static_cast<uint16_t>(v));
    case duckdb::LogicalTypeId::UINTEGER:
      return duckdb::Value::UINTEGER(static_cast<uint32_t>(v));
    case duckdb::LogicalTypeId::UBIGINT:
      return duckdb::Value::UBIGINT(static_cast<uint64_t>(v));
    case duckdb::LogicalTypeId::HUGEINT:
      return duckdb::Value::HUGEINT(duckdb::hugeint_t{v});
    case duckdb::LogicalTypeId::UHUGEINT:
      return duckdb::Value::UHUGEINT(
        duckdb::uhugeint_t{static_cast<uint64_t>(v)});
    case duckdb::LogicalTypeId::UUID:
      return duckdb::Value::UUID(
        duckdb::hugeint_t{v, Mix(static_cast<uint64_t>(v))});
    case duckdb::LogicalTypeId::FLOAT:
      return duckdb::Value::FLOAT(static_cast<float>(v % 100000) / 8.0f);
    case duckdb::LogicalTypeId::DOUBLE:
      return duckdb::Value::DOUBLE(static_cast<double>(v) / 16.0);
    case duckdb::LogicalTypeId::DATE:
      return duckdb::Value::DATE(
        duckdb::date_t{static_cast<int32_t>(v % 1'000'000)});
    case duckdb::LogicalTypeId::TIMESTAMP:
      return duckdb::Value::TIMESTAMP(duckdb::timestamp_t{v / 2});
    default:
      return duckdb::Value::DECIMAL(
        static_cast<int64_t>((v / 4) % 900'000'000'000'000'000LL), 18, 3);
  }
}

class ColNumericCodecTest : public TestBase {
 protected:
  std::optional<duckdb::Value> At(const Gen& gen,
                                  const duckdb::LogicalType& type, uint64_t g) {
    const auto v = gen(g);
    if (!v) {
      return std::nullopt;
    }
    return Cast(*v, type);
  }

  void Write(const tests::IndexDir& dir, const duckdb::LogicalType& type,
             irs::ColCodecParams params, uint64_t rows, uint32_t rg_size,
             const Gen& gen,
             duckdb::CompressionType compression =
               duckdb::CompressionType::COMPRESSION_AUTO,
             const irs::codecs::CodecSet& disabled = {}) {
    irs::ColWriter w{
      dir.Buffers(), dir.Tracker(kSeg), params.tier, {.disabled = disabled}};
    auto& cw = w.OpenColumn(kField, type,
                            {.row_group_size = rg_size,
                             .compression = compression,
                             .codec_params = params});
    uint64_t pos = 0;
    while (pos < rows) {
      const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector vec{type, STANDARD_VECTOR_SIZE};
      for (uint64_t k = 0; k < take; ++k) {
        const auto v = At(gen, type, pos + k);
        vec.SetValue(k, v ? *v : duckdb::Value{type});
      }
      duckdb::FlatVector::SetSize(vec, take);
      cw.Append(vec, take);
      pos += take;
    }
    ASSERT_TRUE(w.Commit(0));
    dir.Seal(kSeg, *w.TakeReader());
  }

  void ExpectRow(const duckdb::Vector& out, duckdb::idx_t k, uint64_t g,
                 const Gen& gen, const duckdb::LogicalType& type) {
    const auto expected = At(gen, type, g);
    const auto got = out.GetValue(k);
    if (!expected) {
      EXPECT_TRUE(got.IsNull()) << "row " << g;
      return;
    }
    EXPECT_TRUE(duckdb::Value::NotDistinctFrom(got, *expected))
      << "row " << g << " got " << got.ToString() << " want "
      << expected->ToString();
  }

  void Verify(const tests::IndexDir& dir, const duckdb::LogicalType& type,
              uint64_t rows, const Gen& gen) {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->RowCount(), rows);
    {
      auto state = col->InitScan(r.Ctx());
      for (uint64_t pos = 0; pos < rows;) {
        const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
        col->Scan(state, out, take);
        out.Flatten();
        for (duckdb::idx_t k = 0; k < take; ++k) {
          ExpectRow(out, k, pos + k, gen, type);
        }
        pos += take;
      }
    }
    {
      auto state = col->InitScan(r.Ctx());
      col->Skip(state, 5);
      for (uint64_t pos = 5; pos < rows;) {
        const auto take = std::min<uint64_t>(rows - pos, 700);
        duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
        duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
        col->ScanCount(state, out, take, 0);
        for (duckdb::idx_t k = 0; k < take; ++k) {
          ExpectRow(out, k, pos + k, gen, type);
        }
        pos += take;
      }
    }
    for (const uint64_t stride : {uint64_t{3}, uint64_t{41}, uint64_t{5003}}) {
      std::vector<uint64_t> picked;
      for (uint64_t g = stride / 2; g < rows; g += stride) {
        picked.push_back(g);
      }
      auto state = col->InitScan(r.Ctx());
      for (size_t i = 0; i < picked.size();) {
        const auto take =
          std::min<size_t>(picked.size() - i, STANDARD_VECTOR_SIZE);
        duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
        duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
        irs::column_internal::GatherRows(*col, state, Rows2{&picked[i], take},
                                         out, 0, /*whole_output=*/true);
        out.Flatten();
        for (size_t k = 0; k < take; ++k) {
          ExpectRow(out, k, picked[i + k], gen, type);
        }
        i += take;
      }
    }
    {
      irs::ColumnReader::PointReader cursor{r, *col};
      duckdb::Vector out{type, 1};
      for (uint64_t g = 0; g < rows; g += 97) {
        duckdb::FlatVector::ValidityMutable(out).Reset();
        EXPECT_EQ(cursor.FetchRow(g, out, 0), gen(g).has_value()) << g;
        ExpectRow(out, 0, g, gen, type);
      }
      duckdb::FlatVector::ValidityMutable(out).Reset();
      cursor.FetchRow(rows - 1, out, 0);
      ExpectRow(out, 0, rows - 1, gen, type);
    }
    for (const uint64_t stride : {uint64_t{2}, uint64_t{41}, uint64_t{5003}}) {
      irs::ColumnReader::PointReader cursor{r, *col};
      std::vector<irs::doc_id_t> picked;
      for (uint64_t g = stride / 2; g < rows; g += stride) {
        picked.push_back(g);
        if (g % 7 == 0 && g + 1 < rows) {
          picked.push_back(g + 1);
        }
      }
      for (size_t i = 0; i < picked.size(); i += STANDARD_VECTOR_SIZE) {
        const auto take =
          std::min<size_t>(picked.size() - i, STANDARD_VECTOR_SIZE);
        duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
        cursor.FetchRows(std::span<const irs::doc_id_t>{&picked[i], take}, out,
                         0);
        for (size_t k = 0; k < take; ++k) {
          ExpectRow(out, k, picked[i + k], gen, type);
        }
      }
    }
    std::optional<duckdb::Value> lo;
    std::optional<duckdb::Value> hi;
    bool any_null = false;
    for (uint64_t g = 0; g < rows; ++g) {
      const auto v = At(gen, type, g);
      if (!v) {
        any_null = true;
        continue;
      }
      if (!lo || *v < *lo) {
        lo = v;
      }
      if (!hi || *hi < *v) {
        hi = v;
      }
    }
    const auto& stats = col->MergedStatistics();
    EXPECT_EQ(stats.CanHaveNoNull(), lo.has_value());
    EXPECT_EQ(stats.CanHaveNull(), any_null);
    if (lo && type.id() != duckdb::LogicalTypeId::FLOAT &&
        type.id() != duckdb::LogicalTypeId::DOUBLE) {
      ASSERT_TRUE(duckdb::NumericStats::HasMinMax(stats));
      EXPECT_EQ(duckdb::NumericStats::Min(stats), *lo);
      EXPECT_EQ(duckdb::NumericStats::Max(stats), *hi);
    }
  }

  std::vector<std::string> SegmentInfo(const tests::IndexDir& dir,
                                       const std::string& key) {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    EXPECT_NE(col, nullptr);
    std::vector<std::string> out;
    irs::ReadContext ctx{r};
    irs::BlockWindow window{};
    uint64_t row = 0;
    for (const auto& block : col->DataBlocks()) {
      if (irs::codecs::IsNumeric(block.codec->type)) {
        window = col->Locate(row, window);
        auto seg = col->OpenSegment(window.block, ctx);
        out.emplace_back(seg->function.get_segment_info(*seg)[key]);
      }
      row += block.tuple_count;
    }
    return out;
  }

  uint64_t NumericBytes(const tests::IndexDir& dir) {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    EXPECT_NE(col, nullptr);
    uint64_t bytes = 0;
    for (const auto& block : col->DataBlocks()) {
      bytes += block.byte_size;
    }
    return bytes;
  }

  std::vector<std::string> Transforms(const tests::IndexDir& dir) {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    EXPECT_NE(col, nullptr);
    std::vector<std::string> out;
    irs::ReadContext ctx{r};
    irs::BlockWindow window{};
    uint64_t row = 0;
    for (const auto& block : col->DataBlocks()) {
      if (irs::codecs::IsNumeric(block.codec->type)) {
        window = col->Locate(row, window);
        auto seg = col->OpenSegment(window.block, ctx);
        auto info = seg->function.get_segment_info(*seg);
        out.emplace_back(info["transform"] + "/" + info["leaf"]);
      }
      row += block.tuple_count;
    }
    return out;
  }

  template<typename F>
  void ForEachFrameKey(irs::SegmentReader& reader, const irs::ColumnReader& col,
                       F&& f) {
    const auto cache_id = irs::tests::ColCacheId(reader, col);
    std::string key;
    for (const auto& block : col.DataBlocks()) {
      const auto segment =
        irs::codecs::SegmentCacheKey<irs::codecs::DecodedFrame>(
          cache_id, block.file_offset);
      for (uint32_t frame = 0; frame < 256; ++frame) {
        irs::codecs::FrameCacheKey(segment, frame, key);
        f(key);
      }
    }
  }

  std::vector<std::shared_ptr<irs::codecs::DecodedFrame>> CachedFrames(
    irs::SegmentReader& reader, const irs::ColumnReader& col) {
    auto& cache = _host.Objects();
    std::vector<std::shared_ptr<irs::codecs::DecodedFrame>> out;
    ForEachFrameKey(reader, col, [&](const std::string& key) {
      if (auto frame = cache.Get<irs::codecs::DecodedFrame>(key)) {
        out.emplace_back(std::move(frame));
      }
    });
    return out;
  }

  uint64_t CachedBytes(irs::SegmentReader& reader,
                       const irs::ColumnReader& col) {
    uint64_t bytes = 0;
    for (const auto& frame : CachedFrames(reader, col)) {
      bytes += frame->Bytes().size();
    }
    return bytes;
  }

  tests::Host _host{{.threads = 1}};
};

}  // namespace tests::numeric_codecs
