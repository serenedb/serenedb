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
#include <optional>
#include <random>
#include <string>
#include <string_view>

#include "iresearch/formats/column/codecs/dictionary_cache.hpp"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/index_dir.hpp"

namespace tests::text {

using enum duckdb::CompressionType;

using Value = std::function<std::optional<std::string>(uint64_t)>;

inline constexpr irs::field_id kField = 7;
inline constexpr std::string_view kSeg = "seg";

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

inline void AppendValues(irs::ColumnWriter& cw, uint64_t rows,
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

inline void Write(const tests::IndexDir& dir, duckdb::CompressionType codec,
                  irs::ColCodecParams params, uint64_t rows, uint32_t rg_size,
                  const Value& value) {
  irs::ColWriter w{dir.Tracker(kSeg), params.tier};
  auto& cw = w.OpenColumn(
    kField, duckdb::LogicalType::VARCHAR,
    {.row_group_size = rg_size, .compression = codec, .codec_params = params});
  AppendValues(cw, rows, value);
  ASSERT_TRUE(w.Commit(0));
  dir.Seal(kSeg, *w.TakeReader());
}

using Offered = std::function<bool(uint64_t)>;
using Passes = std::function<bool(const std::optional<std::string>&)>;

inline constexpr duckdb::CompressionType kDictionaryCodecs[] = {
  COMPRESSION_DICT_LZ4,           COMPRESSION_DICT_ZSTD,
  COMPRESSION_DICT_FSST,          COMPRESSION_COL_DICT_FSST12,
  COMPRESSION_COL_DICT_FSST_PLUS, COMPRESSION_COL_DICT_ONPAIR,
};

inline constexpr duckdb::CompressionType kSortedDictionaryCodecs[] = {
  COMPRESSION_DICT_FSST,
  COMPRESSION_COL_DICT_FSST12,
  COMPRESSION_COL_DICT_FSST_PLUS,
  COMPRESSION_COL_DICT_ONPAIR,
};

inline bool EveryRow(uint64_t) { return true; }

inline bool Satisfies(duckdb::ExpressionType cmp, std::string_view v,
                      std::string_view key) {
  switch (cmp) {
    case duckdb::ExpressionType::COMPARE_EQUAL:
      return v == key;
    case duckdb::ExpressionType::COMPARE_NOTEQUAL:
      return v != key;
    case duckdb::ExpressionType::COMPARE_LESSTHAN:
      return v < key;
    case duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO:
      return v <= key;
    case duckdb::ExpressionType::COMPARE_GREATERTHAN:
      return v > key;
    default:
      return v >= key;
  }
}

inline void ExpectFilteredSpan(const irs::ColumnReader& col,
                               irs::ColumnReader::ScanState& state,
                               uint64_t anchor, uint64_t span,
                               duckdb::TableFilterState& filter_state,
                               const Offered& offered, const Value& value,
                               const Passes& passes) {
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  duckdb::idx_t count = 0;
  for (duckdb::idx_t i = 0; i < span; ++i) {
    if (offered(anchor + i)) {
      sel.set_index(count++, i);
    }
  }
  duckdb::Vector out{col.Type(), STANDARD_VECTOR_SIZE};
  const auto kept =
    col.GatherFilter(state, anchor, span, sel, count, filter_state,
                     irs::NullCheckKind::None, out);
  duckdb::idx_t next = 0;
  for (duckdb::idx_t i = 0; i < span; ++i) {
    const auto g = anchor + i;
    const auto v = value(g);
    const bool expected = offered(g) && passes(v);
    const bool got = next < kept && sel.get_index(next) == i;
    ASSERT_EQ(got, expected) << "row " << g;
    if (got) {
      const auto held = out.GetValue(i);
      ASSERT_EQ(held.IsNull(), !v) << "row " << g;
      if (v) {
        EXPECT_EQ(duckdb::StringValue::Get(held), *v) << "row " << g;
      }
      ++next;
    }
  }
  EXPECT_EQ(next, kept);
}

inline void ExpectFilterKeeps(irs::SegmentReader& r,
                              const irs::ColumnReader& col,
                              duckdb::TableFilterState& filter_state,
                              uint64_t rows, const Offered& offered,
                              const Value& value, const Passes& passes) {
  auto state = col.InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < rows; anchor += STANDARD_VECTOR_SIZE) {
    ExpectFilteredSpan(col, state, anchor,
                       std::min<uint64_t>(rows - anchor, STANDARD_VECTOR_SIZE),
                       filter_state, offered, value, passes);
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
  }
}

inline std::vector<std::string> CacheKeys(irs::SegmentReader& reader,
                                          const irs::ColumnReader& col) {
  const auto cache_id = irs::tests::ColCacheId(reader, col);
  std::vector<std::string> keys;
  for (const auto& block : col.DataBlocks()) {
    keys.push_back(irs::codecs::SegmentCacheKey(cache_id, block.file_offset));
  }
  return keys;
}

inline std::vector<std::string> SegmentInfo(const tests::IndexDir& dir,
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

}  // namespace tests::text
