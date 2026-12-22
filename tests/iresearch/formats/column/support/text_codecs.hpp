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

#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <functional>
#include "iresearch/utils/compression/type.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/formats/column/codecs/dictionary_cache.hpp"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/internal/gather_arms.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment/reader.hpp"
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/host.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace tests::text_codecs {

using Value = std::function<std::optional<std::string>(uint64_t)>;

inline constexpr irs::field_id kField = 7;

inline constexpr std::string_view kSeg = "seg";

struct Rows2 {
  const uint64_t* p;
  size_t n;
  size_t size() const noexcept { return n; }
  uint64_t operator[](size_t i) const noexcept { return p[i]; }
};

inline std::string_view Written(duckdb::CompressionType codec) {
  return duckdb::CompressionTypeToString(codec);
}

class ColCodecsTest : public TestBase {
 protected:
  std::vector<std::string> CacheKeys(irs::SegmentReader& reader,
                                     const irs::ColumnReader& col) {
    const auto cache_id = irs::tests::ColCacheId(reader, col);
    std::vector<std::string> keys;
    for (const auto& block : col.DataBlocks()) {
      keys.push_back(
        irs::codecs::SegmentCacheKey<irs::codecs::DecodedDictionary>(
          cache_id, block.file_offset));
    }
    return keys;
  }

  void Write(const tests::IndexDir& dir, duckdb::CompressionType codec,
             irs::ColCodecParams params, uint64_t rows, uint32_t rg_size,
             const Value& value, const irs::codecs::CodecSet& disabled = {}) {
    irs::ColWriter w{
      dir.Buffers(), dir.Tracker(kSeg), params.tier, {.disabled = disabled}};
    auto& cw = w.OpenColumn(kField, duckdb::LogicalType::VARCHAR,
                            {.row_group_size = rg_size,
                             .compression = codec,
                             .codec_params = params});
    AppendValues(cw, rows, value);
    ASSERT_TRUE(w.Commit(0));
    dir.Seal(kSeg, *w.TakeReader());
  }

  static void AppendValues(irs::ColumnWriter& cw, uint64_t rows,
                           const Value& value) {
    uint64_t pos = 0;
    while (pos < rows) {
      const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector vec{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
      auto& validity = duckdb::FlatVector::ValidityMutable(vec);
      validity.Reset(STANDARD_VECTOR_SIZE);
      for (uint64_t k = 0; k < take; ++k) {
        if (const auto v = value(pos + k)) {
          d[k] = duckdb::StringVector::AddString(vec, *v);
        } else {
          validity.SetInvalid(k);
        }
      }
      duckdb::FlatVector::SetSize(vec, take);
      cw.Append(vec, take);
      pos += take;
    }
  }

  static void ExpectRow(duckdb::Vector& out, duckdb::idx_t k, uint64_t g,
                        const Value& value) {
    const auto expected = value(g);
    const auto& validity = duckdb::FlatVector::Validity(out);
    if (!expected) {
      EXPECT_FALSE(validity.RowIsValid(k)) << "row " << g;
      return;
    }
    ASSERT_TRUE(validity.RowIsValid(k)) << "row " << g;
    const auto& s = duckdb::FlatVector::GetData<duckdb::string_t>(out)[k];
    EXPECT_EQ(s.GetString(), *expected) << "row " << g;
  }

  void Verify(const tests::IndexDir& dir, duckdb::CompressionType codec,
              uint64_t rows, const Value& value) {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->RowCount(), rows);
    if (codec != duckdb::CompressionType::COMPRESSION_AUTO) {
      for (const auto& block : col->DataBlocks()) {
        if (block.codec->type !=
            duckdb::CompressionType::COMPRESSION_CONSTANT) {
          EXPECT_EQ(duckdb::CompressionTypeToString(block.codec->type),
                    Written(codec));
        }
      }
    }

    {
      auto state = col->InitScan(r.Ctx());
      uint64_t pos = 0;
      while (pos < rows) {
        const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        col->Scan(state, out, take);
        out.Flatten();
        for (duckdb::idx_t k = 0; k < take; ++k) {
          ExpectRow(out, k, pos + k, value);
        }
        pos += take;
      }
    }
    {
      auto state = col->InitScan(r.Ctx());
      constexpr uint64_t kSkip = 5;
      if (rows > kSkip) {
        col->Skip(state, kSkip);
      }
      uint64_t pos = rows > kSkip ? kSkip : 0;
      while (pos < rows) {
        const auto take = std::min<uint64_t>(rows - pos, 700);
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
        col->ScanCount(state, out, take, 0);
        for (duckdb::idx_t k = 0; k < take; ++k) {
          ExpectRow(out, k, pos + k, value);
        }
        pos += take;
      }
    }
    {
      std::vector<uint64_t> picked;
      for (uint64_t g = 3; g < rows; g += 41) {
        picked.push_back(g);
      }
      auto state = col->InitScan(r.Ctx());
      size_t i = 0;
      while (i < picked.size()) {
        const auto take =
          std::min<size_t>(picked.size() - i, STANDARD_VECTOR_SIZE);
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
        const Rows2 sub{&picked[i], take};
        irs::column_internal::GatherRows(*col, state, sub, out, 0,
                                         /*whole_output=*/true);
        out.Flatten();
        for (size_t k = 0; k < take; ++k) {
          ExpectRow(out, k, picked[i + k], value);
        }
        i += take;
      }
    }
    {
      irs::ColumnReader::PointReader cursor{r, *col};
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
      std::vector<uint64_t> points;
      for (uint64_t g = 0; g < rows; g += 97) {
        points.push_back(g);
      }
      if (rows > 0) {
        points.push_back(rows - 1);
        points.push_back(0);
      }
      for (const auto g : points) {
        duckdb::FlatVector::ValidityMutable(out).Reset();
        const bool valid = cursor.FetchRow(g, out, 0);
        EXPECT_EQ(valid, value(g).has_value()) << "row " << g;
        ExpectRow(out, 0, g, value);
      }
    }
    {
      irs::ColumnReader::PointReader cursor{r, *col};
      constexpr duckdb::idx_t kOffset = 5;
      for (const uint64_t step : {uint64_t{1}, uint64_t{7}, uint64_t{97}}) {
        std::vector<irs::doc_id_t> batch;
        for (uint64_t g = step / 2; g < rows + 3; g += step) {
          batch.push_back(g);
          if (batch.size() + kOffset < STANDARD_VECTOR_SIZE &&
              g + step < rows) {
            continue;
          }
          duckdb::Vector out{duckdb::LogicalType::VARCHAR,
                             STANDARD_VECTOR_SIZE};
          cursor.FetchRows(batch, out, kOffset);
          for (size_t k = 0; k < batch.size(); ++k) {
            if (std::cmp_greater_equal(batch[k], rows)) {
              EXPECT_FALSE(
                duckdb::FlatVector::Validity(out).RowIsValid(kOffset + k));
              continue;
            }
            ExpectRow(out, kOffset + k, batch[k], value);
          }
          batch.clear();
        }
      }
    }
  }

  void RoundTrip(duckdb::CompressionType codec, irs::ColCodecParams params,
                 uint64_t rows, uint32_t rg_size, const Value& value) {
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
    Write(dir, codec, params, rows, rg_size, value);
    Verify(dir, codec, rows, value);
  }

  uint64_t ColumnBytes(const tests::IndexDir& dir) {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    EXPECT_NE(col, nullptr);
    uint64_t bytes = 0;
    for (const auto& block : col->DataBlocks()) {
      bytes += block.byte_size;
    }
    if (const auto* validity = col->Validity()) {
      for (const auto& block : validity->DataBlocks()) {
        bytes += block.byte_size;
      }
    }
    return bytes;
  }

  std::vector<std::pair<duckdb::CompressionType, std::string>> BlockLevels(
    const tests::IndexDir& dir) {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    EXPECT_NE(col, nullptr);
    std::vector<std::pair<duckdb::CompressionType, std::string>> levels;
    irs::ReadContext ctx{r};
    irs::BlockWindow window{};
    uint64_t row = 0;
    for (const auto& block : col->DataBlocks()) {
      std::string level;
      if (irs::codecs::IsText(block.codec->type) ||
          irs::codecs::IsNumeric(block.codec->type)) {
        window = col->Locate(row, window);
        auto seg = col->OpenSegment(window.block, ctx);
        auto info = seg->function.get_segment_info(*seg);
        level = info["level"];
      }
      levels.emplace_back(block.codec->type, std::move(level));
      row += block.tuple_count;
    }
    return levels;
  }

  std::vector<std::string> SegmentInfo(const tests::IndexDir& dir,
                                       const std::string& key) {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    EXPECT_NE(col, nullptr);
    std::vector<std::string> values;
    irs::ReadContext ctx{r};
    irs::BlockWindow window{};
    uint64_t row = 0;
    for (const auto& block : col->DataBlocks()) {
      window = col->Locate(row, window);
      auto seg = col->OpenSegment(window.block, ctx);
      auto info = seg->function.get_segment_info(*seg);
      values.emplace_back(info[key]);
      row += block.tuple_count;
    }
    return values;
  }

  tests::Host _host{{.threads = 1}};
};

inline std::string Pseudo(uint64_t g, size_t len) {
  std::mt19937_64 rng{g * 0x9E3779B97F4A7C15ULL + 1};
  std::string s;
  s.reserve(len);
  static constexpr char kAlphabet[] =
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 -_/";
  for (size_t i = 0; i < len; ++i) {
    s.push_back(kAlphabet[rng() % (sizeof(kAlphabet) - 1)]);
  }
  return s;
}

inline std::string Clustered(uint64_t k) {
  return absl::StrCat(Pseudo(k / 4, 200), "/", k % 4);
}

inline uint64_t Scattered(uint64_t g, uint64_t distinct) {
  uint64_t z = g + 0x9E3779B97F4A7C15ULL;
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
  return (z ^ (z >> 31)) % distinct;
}

inline const Value kLowCardinalityWithNulls =
  [](uint64_t g) -> std::optional<std::string> {
  if (g % 9 == 0) {
    return std::nullopt;
  }
  return "value-" + std::to_string(g % 37);
};

inline const Value kTripledValues =
  [](uint64_t g) -> std::optional<std::string> {
  return "v" + std::to_string(g / 3);
};

}  // namespace tests::text_codecs
