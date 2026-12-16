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
#include <absl/container/flat_hash_set.h>
#include <absl/strings/str_cat.h>
#include <fsst12.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iresearch/common/enum_util.hpp>
#include <iresearch/common/enums/compression_type.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/memory_mapped_file.hpp>
#include <iresearch/common/vector/dictionary_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/immutable_strings.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/formats/column/codecs/bytes/zstd.hpp>
#include <iresearch/formats/column/codecs/compression_function.hpp>
#include <iresearch/formats/column/codecs/dictionary_cache.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/codecs/text/dictionary_scan.tpp>
#include <iresearch/formats/column/codecs/text/fsst.hpp>
#include <iresearch/formats/column/codecs/text/onpair.hpp>
#include <iresearch/formats/column/codecs/text/segment_buffer.hpp>
#include <iresearch/formats/column/codecs/text/string_layout.hpp>
#include <iresearch/formats/column/codecs/text/string_scan.hpp>
#include <iresearch/formats/column/codecs/text/values.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/immutable_payloads.hpp>
#include <iresearch/formats/column/internal/gather_arms.hpp>
#include <iresearch/formats/column/internal/write_context.hpp>
#include <iresearch/formats/column/list_ingest.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/function/scalar/string_functions.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/main/config.hpp>
#include <iresearch/parser/parsed_data/alter_table_info.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/storage/buffer_manager.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "gtest/gtest.h"
#include "index_dir.hpp"
#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using enum duckdb::CompressionType;
using Value = std::function<std::optional<std::string>(uint64_t)>;

constexpr irs::field_id kField = 7;
constexpr std::string_view kSeg = "seg";

struct Rows2 {
  const uint64_t* p;
  size_t n;
  size_t size() const noexcept { return n; }
  uint64_t operator[](size_t i) const noexcept { return p[i]; }
};

std::string_view Written(duckdb::CompressionType codec) {
  return duckdb::CompressionTypeToString(codec);
}

template<typename Read>
void ExpectCorrupted(Read&& read, std::string_view message) {
  try {
    read();
    ADD_FAILURE() << "a damaged segment was read";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(e.error().errcode, ERRCODE_INDEX_CORRUPTED) << e.what();
    EXPECT_EQ(e.message(), message);
  }
}

class ColCodecsTest : public TestBase {
 protected:
  duckdb::DatabaseInstance& Db() { return *_db.instance; }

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
             const Value& value) {
    irs::ColWriter w{Db(), dir.Tracker(kSeg), params.tier};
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
    if (codec != COMPRESSION_AUTO) {
      for (const auto& block : col->DataBlocks()) {
        if (block.codec->type != COMPRESSION_CONSTANT) {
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
        std::vector<uint32_t> batch;
        for (uint64_t g = step / 2; g < rows + 3; g += step) {
          batch.push_back(g);
          if (batch.size() + kOffset < STANDARD_VECTOR_SIZE &&
              g + step < rows) {
            continue;
          }
          duckdb::Vector out{duckdb::LogicalType::VARCHAR,
                             STANDARD_VECTOR_SIZE};
          cursor.FetchRows(batch, 0, out, kOffset);
          for (size_t k = 0; k < batch.size(); ++k) {
            if (batch[k] >= rows) {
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
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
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

  duckdb::DuckDB _db = ::tests::NewInstance();
};

std::string Pseudo(uint64_t g, size_t len) {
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

std::string Clustered(uint64_t k) {
  return absl::StrCat(Pseudo(k / 4, 200), "/", k % 4);
}

uint64_t Scattered(uint64_t g, uint64_t distinct) {
  uint64_t z = g + 0x9E3779B97F4A7C15ULL;
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
  return (z ^ (z >> 31)) % distinct;
}

const Value kLowCardinalityWithNulls =
  [](uint64_t g) -> std::optional<std::string> {
  if (g % 9 == 0) {
    return std::nullopt;
  }
  return "value-" + std::to_string(g % 37);
};

const Value kUniqueShort = [](uint64_t g) -> std::optional<std::string> {
  return "row-" + std::to_string(g) + "-" + std::to_string(g * 7919 % 1000003);
};

const Value kLongTextWithNulls = [](uint64_t g) -> std::optional<std::string> {
  if (g % 13 == 0) {
    return std::nullopt;
  }
  return Pseudo(g, 1400 + g % 300);
};

const Value kAllNull = [](uint64_t) -> std::optional<std::string> {
  return std::nullopt;
};

const Value kEmptyAndShort = [](uint64_t g) -> std::optional<std::string> {
  if (g % 3 == 0) {
    return std::string{};
  }
  return std::string(1, static_cast<char>('a' + g % 26));
};

const Value kOneHugeString = [](uint64_t g) -> std::optional<std::string> {
  if (g == 100) {
    return Pseudo(g, 3 * 1024 * 1024 + 17);
  }
  return "row-" + std::to_string(g % 500);
};

struct LevelArm {
  duckdb::CompressionType codec;
  std::vector<uint8_t> levels;
};

const std::vector<LevelArm>& EveryCodec() {
  static const std::vector<LevelArm> arms = {
    {COMPRESSION_DICT_LZ4, {0, 1, 12}},
    {COMPRESSION_LZ4, {0, 12}},
    {COMPRESSION_DICT_ZSTD, {0, 1, 22}},
    {COMPRESSION_DICT_FSST, {0}},
    {COMPRESSION_FSST, {0}},
    {COMPRESSION_COL_DICT_FSST_PLUS, {0}},
    {COMPRESSION_COL_FSST_PLUS, {0}},
    {COMPRESSION_COL_DICT_ONPAIR, {0}},
    {COMPRESSION_COL_ONPAIR, {0}},
    {COMPRESSION_COL_DICT_FSST12, {0}},
    {COMPRESSION_COL_FSST12, {0}},
    {COMPRESSION_UNCOMPRESSED, {0}},
    {COMPRESSION_ZSTD, {0, 1, 22}},
    {COMPRESSION_AUTO, {0}},
  };
  return arms;
}

}  // namespace

TEST_F(ColCodecsTest, DictLz4LowCardinality) {
  RoundTrip(COMPRESSION_DICT_LZ4, {}, 10000, 4096, kLowCardinalityWithNulls);
}

TEST_F(ColCodecsTest, DictZstdLowCardinalityLevel5) {
  RoundTrip(COMPRESSION_DICT_ZSTD, {.compression_level = 5}, 10000, 4096,
            kLowCardinalityWithNulls);
}

TEST_F(ColCodecsTest, DictLz4UniqueValues) {
  RoundTrip(COMPRESSION_DICT_LZ4, {}, 30000, 8192, kUniqueShort);
}

TEST_F(ColCodecsTest, PlainLz4LongText) {
  RoundTrip(COMPRESSION_LZ4, {}, 3000, 2048, kLongTextWithNulls);
}

TEST_F(ColCodecsTest, DictFsstSortedKeys) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 17 == 0) {
      return std::nullopt;
    }
    char buf[64];
    std::snprintf(buf, sizeof buf, "https://example.org/users/%06llu/profile",
                  static_cast<unsigned long long>((g * 7919) % 1500));
    return std::string{buf};
  };
  RoundTrip(COMPRESSION_DICT_FSST, {}, 30000, 8192, value);
  RoundTrip(COMPRESSION_COL_DICT_FSST_PLUS, {}, 30000, 8192, value);
  RoundTrip(COMPRESSION_COL_FSST_PLUS, {}, 30000, 8192, value);
  RoundTrip(COMPRESSION_COL_DICT_ONPAIR, {}, 30000, 8192, value);
  RoundTrip(COMPRESSION_COL_ONPAIR, {}, 30000, 8192, value);
  RoundTrip(COMPRESSION_COL_DICT_FSST12, {}, 30000, 8192, value);
  RoundTrip(COMPRESSION_COL_FSST12, {}, 30000, 8192, value);
}

TEST_F(ColCodecsTest, PlainFsstRowOrder) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 11 == 0) {
      return std::nullopt;
    }
    char buf[32];
    std::snprintf(buf, sizeof buf, "key-%08llu",
                  static_cast<unsigned long long>(g));
    return std::string{buf};
  };
  RoundTrip(COMPRESSION_FSST, {}, 30000, 8192, value);
  RoundTrip(COMPRESSION_FSST, {}, 3000, 2048, kLongTextWithNulls);
}

TEST_F(ColCodecsTest, AnFsst12TableImportedForAnotherFileIsNotReused) {
  constexpr uint64_t kRows = 4096;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return absl::StrCat("https://example.org/", g % 977, "/item/",
                        (g * 7919) % 100003);
  };
  tests::IndexDir first_dir{Db(), TestEnv::MemoryRoot()};
  tests::IndexDir second_dir{Db(), TestEnv::MemoryRoot()};
  Write(first_dir, COMPRESSION_COL_FSST12, {}, kRows, kRows, value);
  Write(second_dir, COMPRESSION_COL_FSST12, {}, kRows, kRows, value);
  irs::SegmentReader first = irs::tests::OpenColReader(first_dir, kSeg);
  irs::SegmentReader second = irs::tests::OpenColReader(second_dir, kSeg);
  const auto* first_col = first.Column(kField);
  const auto* second_col = second.Column(kField);
  ASSERT_NE(first_col, nullptr);
  ASSERT_NE(second_col, nullptr);
  irs::ReadContext first_ctx{first};
  irs::ReadContext second_ctx{second};
  const auto first_segment = first_col->OpenSegment(0, first_ctx);
  const auto second_segment = second_col->OpenSegment(0, second_ctx);
  ASSERT_NE(first_segment->shared_size, 0);
  ASSERT_EQ(first_segment->shared_offset, second_segment->shared_offset);
  ASSERT_EQ(first_segment->shared_size, second_segment->shared_size);
  ASSERT_NE(first_segment->cache_slot.cache_id,
            second_segment->cache_slot.cache_id);
  irs::codecs::SharedScanState slot;
  first_segment->shared_state = &slot;
  second_segment->shared_state = &slot;
  const auto rows =
    std::min<duckdb::idx_t>(second_segment->count, STANDARD_VECTOR_SIZE);
  const auto scan = [&](const irs::codecs::ColumnSegment& segment) {
    irs::codecs::ColumnScanState state;
    state.scan_state = segment.function.init_scan(segment, state);
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    segment.function.scan(segment, state, rows, out, 0,
                          duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
    for (duckdb::idx_t k = 0; k < rows; ++k) {
      ExpectRow(out, k, k, value);
    }
  };
  scan(*first_segment);
  ASSERT_EQ(slot.cache_id, first_segment->cache_slot.cache_id);
  const auto first_table = slot.decoded;
  ASSERT_TRUE(first_table);
  scan(*second_segment);
  EXPECT_EQ(slot.cache_id, second_segment->cache_slot.cache_id);
  EXPECT_NE(slot.decoded, first_table);
}

TEST(FsstEncoderTest, BatchesEncodeLikeSingleStrings) {
  constexpr std::array<std::string_view, 8> kWords{
    "https://", "example.org/", "users/", "profile?",
    "id=",      "&lang=en",     "search", "/page/"};
  constexpr std::array<size_t, 13> kEdges{0,   1,   7,   8,   12,  13,  64,
                                          510, 511, 512, 513, 900, 4000};
  std::mt19937_64 rng{11};
  std::vector<std::string> strings;
  for (size_t i = 0; i < 6000; ++i) {
    const size_t length = i < 260 ? kEdges[i % kEdges.size()] : rng() % 900;
    std::string s;
    while (s.size() < length) {
      if (rng() % 4 == 0) {
        s.push_back(static_cast<char>(rng() % 256));
      } else {
        s.append(kWords[rng() % kWords.size()]);
      }
    }
    s.resize(length);
    strings.emplace_back(std::move(s));
  }
  std::vector<duckdb::string_t> values;
  for (const auto& s : strings) {
    values.emplace_back(s.data(), static_cast<uint32_t>(s.size()));
  }
  const std::vector<uint32_t> skip(values.size(), 0);

  size_t total = 0;
  for (const auto& s : strings) {
    total += s.size();
  }

  irs::codecs::text::fsst::Encoder<irs::codecs::text::fsst::Fsst8> encoder;
  std::string batch(2 * total + 8, '\0');
  std::vector<uint32_t> lengths(values.size());
  const auto all =
    encoder.Encode(values, skip, batch.data(), batch.size(), lengths);
  ASSERT_EQ(values.size(), all.strings);
  batch.resize(all.bytes);

  irs::codecs::text::fsst::Decoder<irs::codecs::text::fsst::Fsst8> decoder;
  ASSERT_TRUE(decoder.Import(encoder.SymbolTable()));
  std::string single;
  uint32_t single_length = 0;
  std::string decoded;
  size_t offset = 0;
  for (size_t i = 0; i < values.size(); ++i) {
    const std::string_view encoded{batch.data() + offset, lengths[i]};
    offset += lengths[i];
    single.resize(2 * strings[i].size() + 8);
    const auto one = encoder.Encode(
      std::span{&values[i], 1}, std::span{&skip[i], 1}, single.data(),
      single.size(), std::span{&single_length, 1});
    ASSERT_EQ(1u, one.strings);
    ASSERT_EQ(encoded, std::string_view(single.data(), one.bytes))
      << "string " << i << ", " << strings[i].size() << " bytes";
    decoded.resize(strings[i].size() + 8);
    const auto size = decoder.Decode(encoded.data(), encoded.size(),
                                     decoded.data(), decoded.size());
    ASSERT_EQ(strings[i], std::string_view(decoded.data(), size));
  }
  EXPECT_EQ(batch.size(), offset);
}

TEST(FsstEncoderTest, ResumesWhereTheOutputRanOut) {
  std::mt19937_64 rng{5};
  std::vector<std::string> strings;
  size_t total = 0;
  for (size_t i = 0; i < 2000; ++i) {
    std::string s(8 + rng() % 64, '\0');
    for (auto& c : s) {
      c = static_cast<char>(rng() % 256);
    }
    total += s.size();
    strings.emplace_back(std::move(s));
  }
  std::vector<duckdb::string_t> values;
  for (const auto& s : strings) {
    values.emplace_back(s.data(), static_cast<uint32_t>(s.size()));
  }
  const std::vector<uint32_t> skip(values.size(), 1);

  irs::codecs::text::fsst::Encoder<irs::codecs::text::fsst::Fsst8> whole;
  std::string expected(2 * total + 8, '\0');
  std::vector<uint32_t> expected_lengths(values.size());
  const auto all = whole.Encode(values, skip, expected.data(), expected.size(),
                                expected_lengths);
  ASSERT_EQ(values.size(), all.strings);
  expected.resize(all.bytes);

  irs::codecs::text::fsst::Encoder<irs::codecs::text::fsst::Fsst8> resumed;
  std::string out(total / 2, '\0');
  std::vector<uint32_t> lengths(values.size());
  const auto first =
    resumed.Encode(values, skip, out.data(), out.size(), lengths);
  ASSERT_LT(first.strings, values.size());
  out.resize(first.bytes);
  std::string rest(2 * total + 8, '\0');
  const auto second =
    resumed.Encode(std::span{values}.subspan(first.strings),
                   std::span{skip}.subspan(first.strings), rest.data(),
                   rest.size(), std::span{lengths}.subspan(first.strings));
  ASSERT_EQ(values.size(), first.strings + second.strings);
  out.append(rest.data(), second.bytes);
  EXPECT_EQ(expected, out);
  EXPECT_EQ(expected_lengths, lengths);
}

TEST(Fsst12Test, DecodesTheStartOfAnInputOfOnePairOfCodes) {
  std::vector<std::string> strings;
  uint64_t state = 0x9E3779B97F4A7C15ULL;
  const auto next = [&] {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    return state;
  };
  for (uint64_t i = 0; i < 2000; ++i) {
    auto s = absl::StrCat("https://example.org/catalog/item-", i % 300, "/");
    const auto tail = next() % 40;
    for (uint64_t k = 0; k < tail; ++k) {
      s.push_back(static_cast<char>(next() % 256));
    }
    strings.push_back(std::move(s));
  }
  strings.emplace_back();
  strings.emplace_back(1, '\xff');
  strings.emplace_back(200, 'a');
  std::vector<unsigned long> lengths;
  std::vector<const unsigned char*> pointers;
  for (const auto& s : strings) {
    lengths.push_back(s.size());
    pointers.push_back(reinterpret_cast<const unsigned char*>(s.data()));
  }
  auto* encoder =
    duckdb_fsst12_create(strings.size(), lengths.data(), pointers.data(), 0);
  ASSERT_NE(nullptr, encoder);
  const auto decoder = duckdb_fsst12_decoder(encoder);
  duckdb_fsst12_destroy(encoder);
  std::array<unsigned char, 64> whole{};
  std::array<unsigned char, 64> start{};
  for (const uint32_t first : {0u, 97u, 255u, 256u, 300u, 4095u}) {
    for (const uint32_t second : {1u, 255u, 257u, 4095u}) {
      const uint32_t pair = first | second << 12;
      const std::array<unsigned char, 3> input{
        static_cast<unsigned char>(pair), static_cast<unsigned char>(pair >> 8),
        static_cast<unsigned char>(pair >> 16)};
      const size_t size = duckdb_fsst12_decompress(
        &decoder, input.size(), input.data(), whole.size(), whole.data());
      ASSERT_EQ(size_t{decoder.len[first]} + decoder.len[second], size);
      for (const size_t want : {size_t{1}, size}) {
        const size_t written = duckdb_fsst12_decompress_prefix(
          &decoder, input.size(), input.data(), want, start.data());
        ASSERT_EQ(size, written) << first << " " << second << " " << want;
        EXPECT_EQ(0, std::memcmp(start.data(), whole.data(), written));
      }
    }
  }
}

TEST(PackedReaderTest, ReadsEveryWidth) {
  constexpr size_t kValues = 5 * irs::codecs::kGroup;
  std::mt19937_64 rng{7};
  for (uint8_t width = 0; width <= 32; ++width) {
    const uint64_t mask = (uint64_t{1} << width) - 1;
    std::vector<uint32_t> values(kValues);
    for (auto& v : values) {
      v = static_cast<uint32_t>(rng() & mask);
    }
    if (width != 0) {
      values[3] = static_cast<uint32_t>(mask);
    }
    std::vector<duckdb::data_t> packed(
      duckdb::BitpackingPrimitives::GetRequiredSize(kValues, width));
    duckdb::BitpackingPrimitives::PackBuffer<uint32_t, true>(
      packed.data(), values.data(), kValues, width);
    irs::codecs::text::PackedReader reader{packed.data(), width};
    for (size_t i = 0; i < kValues; ++i) {
      ASSERT_EQ(values[i], reader.At(i))
        << "width " << int{width} << ", value " << i;
    }
  }
}

TEST(ColTextKernelsTest, DictionaryFiltersKeepTheRowsOfAcceptedCodes) {
  using irs::codecs::text::EntryRanges;
  using irs::codecs::text::FilterVerdicts;
  constexpr duckdb::sel_t kUntouched = 0xDEAD;
  enum class Kind : uint8_t {
    Ranges,
    Selection,
    Lazy,
  };
  std::mt19937_64 rng{23};
  for (const uint32_t entries :
       {1U, 2U, 31U, 32U, 33U, 63U, 64U, 65U, 300U, 5000U}) {
    std::vector<std::vector<bool>> sets;
    sets.emplace_back(entries, false);
    sets.emplace_back(entries, true);
    sets.emplace_back(entries, false).front() = true;
    sets.emplace_back(entries, false).back() = true;
    auto& alternate = sets.emplace_back(entries, false);
    for (uint32_t e = 0; e < entries; e += 2) {
      alternate[e] = true;
    }
    for (const double share : {0.05, 0.5, 0.95}) {
      std::bernoulli_distribution pick{share};
      auto& set = sets.emplace_back(entries);
      for (uint32_t e = 0; e < entries; ++e) {
        set[e] = pick(rng);
      }
    }
    for (const auto& accepted : sets) {
      EntryRanges ranges;
      duckdb::SelectionVector listed{entries};
      duckdb::idx_t matches = 0;
      for (uint32_t e = 0; e < entries; ++e) {
        if (!accepted[e]) {
          continue;
        }
        listed.set_index(matches++, e);
        if (!ranges.empty() && ranges.back().hi == e) {
          ++ranges.back().hi;
        } else {
          ranges.push_back({e, e + 1});
        }
      }
      for (const duckdb::idx_t span :
           {1U, 7U, 8U, 9U, 15U, 16U, 17U, 2047U, 2048U}) {
        duckdb::SelectionVector codes{span};
        std::uniform_int_distribution<uint32_t> code{0, entries - 1};
        for (duckdb::idx_t i = 0; i < span; ++i) {
          codes.set_index(i, i % 5 == 0   ? 0
                             : i % 5 == 1 ? entries - 1
                                          : code(rng));
        }
        std::vector<std::vector<duckdb::sel_t>> row_sets(6);
        for (duckdb::idx_t i = 0; i < span; ++i) {
          const auto row = static_cast<duckdb::sel_t>(i);
          row_sets[0].push_back(row);
          if (i < (span + 1) / 2) {
            row_sets[1].push_back(row);
          }
          if (i != 0) {
            row_sets[2].push_back(row);
          }
          if (i + 1 != span) {
            row_sets[3].push_back(row);
          }
          if (rng() % 4 == 0) {
            row_sets[4].push_back(row);
          }
          if (rng() % 4 != 0) {
            row_sets[5].push_back(row);
          }
        }
        for (const auto& rows_in : row_sets) {
          const auto count = rows_in.size();
          std::vector<duckdb::sel_t> expected;
          for (const auto row : rows_in) {
            if (accepted[codes.get_index(row)]) {
              expected.push_back(row);
            }
          }
          for (const auto kind : {Kind::Ranges, Kind::Selection, Kind::Lazy}) {
            if (matches == 0 && kind != Kind::Lazy) {
              continue;
            }
            SCOPED_TRACE(testing::Message()
                         << "entries " << entries << " matches " << matches
                         << " span " << span << " count " << count << " kind "
                         << static_cast<int>(kind));
            duckdb::SelectionVector rows{STANDARD_VECTOR_SIZE};
            for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
              rows.set_index(i, i < count ? rows_in[i] : kUntouched);
            }
            FilterVerdicts verdicts;
            switch (kind) {
              case Kind::Ranges:
                verdicts.Accept(ranges, entries);
                break;
              case Kind::Selection:
                verdicts.Accept(listed, matches, entries);
                break;
              case Kind::Lazy: {
                verdicts.Defer(entries);
                const auto pending = verdicts.Unfiltered(codes, rows, count);
                duckdb::SelectionVector resolved{STANDARD_VECTOR_SIZE};
                duckdb::idx_t resolved_count = 0;
                for (size_t k = 0; k < pending.size(); ++k) {
                  if (accepted[pending[k]]) {
                    resolved.set_index(resolved_count++, k);
                  }
                }
                verdicts.AcceptPending(resolved, resolved_count);
                break;
              }
            }
            const auto kept = verdicts.KeepAccepted(codes, rows, count, span);
            ASSERT_EQ(kept, expected.size());
            for (duckdb::idx_t i = 0; i < kept; ++i) {
              ASSERT_EQ(rows.get_index(i), expected[i]) << "at " << i;
            }
            for (auto i = count; i < STANDARD_VECTOR_SIZE; ++i) {
              ASSERT_EQ(rows.get_index(i), kUntouched) << "at " << i;
            }
          }
        }
      }
    }
  }
}

TEST(ZstdTest, ShortPeriodRepeatsRoundTrip) {
  constexpr std::array<size_t, 7> kRepeatBytes{9, 15, 16, 17, 31, 33, 4000};
  constexpr std::array<uint8_t, 4> kLevels{1, 3, 9, 19};
  std::mt19937_64 rng{3};
  std::string raw;
  for (size_t period = 1; period < 16; ++period) {
    for (const size_t repeat : kRepeatBytes) {
      std::string pattern(period, '\0');
      for (auto& c : pattern) {
        c = static_cast<char>(rng());
      }
      for (size_t i = 0; i < period + repeat; ++i) {
        raw.push_back(pattern[i % period]);
      }
    }
  }
  for (const uint8_t level : kLevels) {
    irs::codecs::Zstd::Compressor compressor{level};
    std::string compressed(irs::codecs::Zstd::Bound(raw.size()), '\0');
    compressed.resize(compressor.Compress(
      raw.data(), raw.size(), compressed.data(), compressed.size()));
    irs::codecs::Zstd::Decompressor decompressor;
    std::string decoded(raw.size(), '\0');
    ASSERT_TRUE(decompressor.Decompress(compressed.data(), compressed.size(),
                                        decoded.data(), decoded.size()))
      << "level " << int{level};
    EXPECT_EQ(raw, decoded) << "level " << int{level};
  }
}

TEST_F(ColCodecsTest, RunLengthCodes) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g / 500 % 9 == 4) {
      return std::nullopt;
    }
    return "bucket-" + std::to_string(g / 500);
  };
  RoundTrip(COMPRESSION_DICT_LZ4, {}, 40000, 16384, value);
  RoundTrip(COMPRESSION_DICT_FSST, {}, 40000, 16384, value);
}

TEST_F(ColCodecsTest, PlainSparseGatherThenScan) {
  for (const auto codec :
       {COMPRESSION_LZ4, COMPRESSION_FSST, COMPRESSION_COL_FSST_PLUS,
        COMPRESSION_COL_ONPAIR, COMPRESSION_COL_FSST12}) {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {.segment_target = 64 * 1024}, 6000, 2048,
          kLongTextWithNulls);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    auto state = col->InitScan(r.Ctx());
    const uint64_t picked[] = {10, 2500, 5990};
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
    irs::column_internal::GatherRows(*col, state, Rows2{picked, 3}, out, 0,
                                     /*whole_output=*/true);
    out.Flatten();
    for (size_t k = 0; k < 3; ++k) {
      ExpectRow(out, k, picked[k], kLongTextWithNulls);
    }
    duckdb::Vector rest{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    duckdb::FlatVector::ValidityMutable(rest).Reset(STANDARD_VECTOR_SIZE);
    col->ScanCount(state, rest, 9, 0);
    for (duckdb::idx_t k = 0; k < 9; ++k) {
      ExpectRow(rest, k, 5991 + k, kLongTextWithNulls);
    }
    Verify(dir, codec, 6000, kLongTextWithNulls);
  }
}

TEST_F(ColCodecsTest, EveryCodecEveryShapeEveryLevel) {
  const std::pair<const char*, const Value*> datasets[] = {
    {"low-cardinality with nulls", &kLowCardinalityWithNulls},
    {"unique short", &kUniqueShort},
    {"long text with nulls", &kLongTextWithNulls},
    {"all null", &kAllNull},
    {"empty and short", &kEmptyAndShort},
    {"one huge string", &kOneHugeString},
  };
  for (const auto& arm : EveryCodec()) {
    for (const auto level : arm.levels) {
      for (const auto& [name, value] : datasets) {
        for (const uint32_t target : {uint32_t{16 * 1024}, uint32_t{0}}) {
          if (target != 0 && level != 0) {
            continue;
          }
          SCOPED_TRACE(absl::StrCat(duckdb::CompressionTypeToString(arm.codec),
                                    " level ", level, " on ", name, " target ",
                                    target));
          irs::ColCodecParams params{.compression_level = level};
          if (target != 0) {
            params.segment_target = target;
          }
          const uint64_t rows = value == &kOneHugeString ? 400 : 2500;
          tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
          Write(dir, arm.codec, params, rows, 1024, *value);
          irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
          const auto* col = r.Column(kField);
          ASSERT_NE(col, nullptr);
          ASSERT_EQ(col->RowCount(), rows);
          auto state = col->InitScan(r.Ctx());
          uint64_t pos = 0;
          while (pos < rows) {
            const auto take =
              std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
            duckdb::Vector out{duckdb::LogicalType::VARCHAR,
                               STANDARD_VECTOR_SIZE};
            col->Scan(state, out, take);
            out.Flatten();
            for (duckdb::idx_t k = 0; k < take; ++k) {
              ExpectRow(out, k, pos + k, *value);
            }
            pos += take;
          }
          irs::ColumnReader::PointReader cursor{r, *col};
          duckdb::Vector one{duckdb::LogicalType::VARCHAR, 1};
          for (const uint64_t g : {uint64_t{0}, uint64_t{100}, rows - 1}) {
            duckdb::FlatVector::ValidityMutable(one).Reset();
            const bool valid = cursor.FetchRow(g, one, 0);
            EXPECT_EQ(valid, (*value)(g).has_value()) << "row " << g;
            ExpectRow(one, 0, g, *value);
          }
        }
      }
    }
  }
}

TEST_F(ColCodecsTest, ColumnLevelOverridesTableLevel) {
  const auto level_of = [&](const tests::IndexDir& dir) {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    EXPECT_NE(col, nullptr);
    irs::ReadContext ctx{r};
    irs::BlockWindow window{};
    window = col->Locate(0, window);
    auto seg = col->OpenSegment(window.block, ctx);
    auto info = seg->function.get_segment_info(*seg);
    return info["level"];
  };
  for (const uint8_t column_level : {uint8_t{0}, uint8_t{9}}) {
    irs::FunctionFieldOptions options{[column_level](irs::field_id) {
                                        return irs::ColumnOptions{
                                          .compression = COMPRESSION_DICT_ZSTD,
                                          .compression_level = column_level};
                                      },
                                      [](irs::field_id id) { return id; },
                                      1024,
                                      {}};
    options.codec_params = irs::ColCodecParams{.compression_level = 2};
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    {
      irs::ColWriter w{Db(), dir.Tracker(kSeg)};
      w.SetFieldOptions(&options);
      auto& cw = w.OpenColumn(kField, duckdb::LogicalType::VARCHAR);
      duckdb::Vector vec{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
      for (uint64_t k = 0; k < 500; ++k) {
        d[k] = duckdb::StringVector::AddString(vec, *kUniqueShort(k));
      }
      duckdb::FlatVector::SetSize(vec, 500);
      cw.Append(vec, 500);
      ASSERT_TRUE(w.Commit(0));
      dir.Seal(kSeg, *w.TakeReader());
    }
    EXPECT_EQ(level_of(dir), column_level == 0 ? "2" : "9");
  }
}

TEST_F(ColCodecsTest, PlainLz4Hc) {
  RoundTrip(COMPRESSION_LZ4, {.compression_level = 9}, 3000, 2048,
            kLongTextWithNulls);
}

TEST_F(ColCodecsTest, SegmentsExceedTheBlock) {
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return Pseudo(g, 1500);
  };
  Write(dir, COMPRESSION_LZ4, {}, 4096, DEFAULT_ROW_GROUP_SIZE, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  uint64_t largest = 0;
  for (const auto& block : col->DataBlocks()) {
    largest = std::max(largest, block.byte_size);
  }
  EXPECT_GT(largest, 262144U);
  Verify(dir, COMPRESSION_LZ4, 4096, value);
}

TEST_F(ColCodecsTest, MappedFileBlocksArePinnedInPlace) {
  struct Arm {
    duckdb::CompressionType codec;
    uint64_t rows;
    const Value* value;
  };
  const Arm arms[] = {
    {COMPRESSION_UNCOMPRESSED, 1, &kUniqueShort},
    {COMPRESSION_DICT_LZ4, 5000, &kLowCardinalityWithNulls},
    {COMPRESSION_LZ4, 3000, &kLongTextWithNulls},
  };
  auto& buffers = Db().GetBufferManager();
  for (const auto& arm : arms) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(arm.codec));
    const auto path =
      test_dir() / absl::StrCat("col_codecs_mmap_in_place_",
                                duckdb::CompressionTypeToString(arm.codec));
    std::filesystem::create_directories(path);
    tests::IndexDir dir{Db(), path.string()};
    Write(dir, arm.codec, {}, arm.rows, 2048, *arm.value);
    {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* file = r.File();
      ASSERT_TRUE(file->IsMapped());
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const auto* reader : {col, col->Validity()}) {
        if (!reader) {
          continue;
        }
        for (const auto& block : reader->DataBlocks()) {
          if (block.byte_size == 0) {
            continue;
          }
          auto handle =
            r.Ctx().RegisterColBlock(block.file_offset, block.byte_size);
          auto pin = buffers.Pin(handle);
          EXPECT_EQ(pin.Ptr(), file->Data() + block.file_offset)
            << "block of " << block.byte_size << " bytes at "
            << block.file_offset << " in a file of " << file->GetSize();
          EXPECT_EQ(pin.GetFileBuffer().Size(), block.byte_size);
          EXPECT_EQ(pin.GetFileBuffer().AllocSize(), block.byte_size);
        }
      }
    }
    Verify(dir, arm.codec, arm.rows, *arm.value);
  }
}

TEST_F(ColCodecsTest, SegmentTargetCutsRowGroups) {
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {.segment_target = 16 * 1024}, 30000,
        DEFAULT_ROW_GROUP_SIZE, kUniqueShort);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  EXPECT_GT(col->DataBlocks().size(), 4U);
  Verify(dir, COMPRESSION_DICT_LZ4, 30000, kUniqueShort);
}

TEST_F(ColCodecsTest, DictionaryLargerThanAFrame) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return Pseudo(g, 200);
  };
  RoundTrip(COMPRESSION_DICT_ZSTD, {}, 20000, DEFAULT_ROW_GROUP_SIZE, value);
}

TEST_F(ColCodecsTest, LaterFramesUseTheFirstFrameAsDictionary) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 11 == 0) {
      return std::nullopt;
    }
    return "request /api/v1/items/" + std::to_string(g % 700) + " took " +
           std::to_string(g % 97) + "ms " + Pseudo(g % 50, 40);
  };
  constexpr uint64_t kRows = 20000;
  for (const auto codec :
       {COMPRESSION_DICT_LZ4, COMPRESSION_LZ4, COMPRESSION_DICT_ZSTD}) {
    for (const uint8_t level : {uint8_t{0}, uint8_t{9}}) {
      SCOPED_TRACE(testing::Message() << static_cast<int>(codec) << " level "
                                      << static_cast<int>(level));
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec,
            {.compression_level = level, .tier = irs::WriteTier::Flush}, kRows,
            DEFAULT_ROW_GROUP_SIZE, value);
      const auto dictionaries = SegmentInfo(dir, "dictionary");
      EXPECT_NE(
        std::find(dictionaries.begin(), dictionaries.end(), "first_frame"),
        dictionaries.end());
      Verify(dir, codec, kRows, value);

      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      irs::ColumnReader::PointReader cursor{r, *col};
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
      for (uint64_t g = kRows; g-- > 0;) {
        if (g % 53 != 0 && g + 1 != kRows) {
          continue;
        }
        duckdb::FlatVector::ValidityMutable(out).Reset();
        EXPECT_EQ(cursor.FetchRow(g, out, 0), value(g).has_value())
          << "row " << g;
        ExpectRow(out, 0, g, value);
      }
    }
  }
}

TEST_F(ColCodecsTest, CompactionsTrainADictionaryPerSegment) {
  constexpr uint64_t kRows = 120000;
  constexpr uint32_t kRowGroup = 16384;
  std::vector<std::string> templates;
  for (uint64_t t = 0; t < 200; ++t) {
    templates.emplace_back(Pseudo(t, 100));
  }
  const Value spread = [&](uint64_t g) -> std::optional<std::string> {
    if (g % 211 == 0) {
      return std::nullopt;
    }
    return templates[(g * 0x9E3779B97F4A7C15ULL >> 40) % templates.size()] +
           std::to_string(g);
  };
  const Value apart = [&](uint64_t g) -> std::optional<std::string> {
    if (g % 211 == 0) {
      return std::nullopt;
    }
    return std::to_string(g) +
           templates[(g * 0x9E3779B97F4A7C15ULL >> 40) % templates.size()];
  };
  for (const auto codec :
       {COMPRESSION_DICT_LZ4, COMPRESSION_LZ4, COMPRESSION_DICT_ZSTD}) {
    const auto& value =
      irs::codecs::ShapeOf(codec) == irs::codecs::Shape::Dictionary ? apart
                                                                    : spread;
    for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
      SCOPED_TRACE(
        absl::StrCat(duckdb::CompressionTypeToString(codec),
                     tier == irs::WriteTier::Merge ? " merge" : " flush"));
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, {.compression_level = 3, .tier = tier}, kRows,
            kRowGroup, value);
      const auto dictionaries = SegmentInfo(dir, "dictionary");
      const auto local = absl::c_count(dictionaries, "local");
      if (tier == irs::WriteTier::Merge) {
        EXPECT_GT(local * 2, std::ssize(dictionaries))
          << ::testing::PrintToString(dictionaries);
      } else {
        EXPECT_EQ(local, 0) << ::testing::PrintToString(dictionaries);
      }
      Verify(dir, codec, kRows, value);
    }
  }
}

TEST_F(ColCodecsTest, CompactionsDropADictionaryThatDoesNotPay) {
  constexpr uint64_t kRows = 20000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return Pseudo(g, 24);
  };
  const auto codec = COMPRESSION_LZ4;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, codec, {}, kRows, DEFAULT_ROW_GROUP_SIZE, value);
  const auto dictionaries = SegmentInfo(dir, "dictionary");
  EXPECT_EQ(absl::c_count(dictionaries, "local"), 0)
    << ::testing::PrintToString(dictionaries);
  Verify(dir, codec, kRows, value);
}

TEST_F(ColCodecsTest, SegmentsTooSmallToTrainUseTheFirstFrame) {
  constexpr uint64_t kRows = 1500;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return "https://shop" + std::to_string(g % 97) +
           ".example.org/item?id=" + std::to_string(g);
  };
  const auto codec = COMPRESSION_LZ4;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, codec, {}, kRows, DEFAULT_ROW_GROUP_SIZE, value);
  EXPECT_EQ(SegmentInfo(dir, "dictionary"),
            std::vector<std::string>{"first_frame"});
  Verify(dir, codec, kRows, value);
}

TEST_F(ColCodecsTest, AnEmptyFirstFrameIsNoDictionary) {
  constexpr uint64_t kRows = 105;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g < 100) {
      return std::string{};
    }
    return Pseudo(g % 4, 40000) + std::to_string(g);
  };
  const auto codec = COMPRESSION_LZ4;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, codec, {}, kRows, DEFAULT_ROW_GROUP_SIZE, value);
  EXPECT_EQ(SegmentInfo(dir, "dictionary"), std::vector<std::string>{""});
  Verify(dir, codec, kRows, value);
}

TEST_F(ColCodecsTest, AutoStoresEmptyStringsAheadOfValuesLargerThanAFrame) {
  constexpr uint64_t kRows = 32;
  const std::string large[] = {
    std::string(40 * 1024, 'a') + "/first",
    std::string(40 * 1024, 'b') + "/second",
  };
  const Value value = [&](uint64_t g) -> std::optional<std::string> {
    if (g % 4 < 2) {
      return std::string{};
    }
    return large[g % 2];
  };
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    SCOPED_TRACE(tier == irs::WriteTier::Merge ? "merge" : "flush");
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_AUTO, {.tier = tier}, kRows, kRows, value);
    {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const auto& block : col->DataBlocks()) {
        EXPECT_TRUE(irs::codecs::IsText(block.codec->type))
          << duckdb::CompressionTypeToString(block.codec->type);
      }
    }
    Verify(dir, COMPRESSION_AUTO, kRows, value);
  }
}

TEST_F(ColCodecsTest, AutoStoresRepeatingTextAfterASegmentOfNulls) {
  constexpr uint64_t kNulls = 1024;
  constexpr uint64_t kRows = kNulls + 512;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g < kNulls) {
      return std::nullopt;
    }
    return absl::StrCat("tenant-", g % 16, "/region-with-a-long-suffix");
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_AUTO,
        {.segment_target = 64, .tier = irs::WriteTier::Merge}, kRows, kRows,
        value);
  {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const auto& block : col->DataBlocks()) {
      EXPECT_TRUE(irs::codecs::IsText(block.codec->type))
        << duckdb::CompressionTypeToString(block.codec->type);
    }
  }
  Verify(dir, COMPRESSION_AUTO, kRows, value);
}

TEST_F(ColCodecsTest, AutoTrainsADictionaryWhereItPays) {
  constexpr uint64_t kRows = 60000;
  std::vector<std::string> templates;
  for (uint64_t t = 0; t < 200; ++t) {
    templates.emplace_back(Pseudo(t, 100));
  }
  const Value value = [&](uint64_t g) -> std::optional<std::string> {
    const auto v = g % (kRows / 4);
    return absl::StrCat(
      v, " ", templates[(v * 0x9E3779B97F4A7C15ULL >> 40) % templates.size()]);
  };
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    SCOPED_TRACE(tier == irs::WriteTier::Merge ? "merge" : "flush");
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_AUTO, {.tier = tier}, kRows, DEFAULT_ROW_GROUP_SIZE,
          value);
    const auto dictionaries = SegmentInfo(dir, "dictionary");
    EXPECT_EQ(absl::c_count(dictionaries, "local") != 0,
              tier == irs::WriteTier::Merge)
      << ::testing::PrintToString(dictionaries)
      << ::testing::PrintToString(SegmentInfo(dir, "codec"));
    Verify(dir, COMPRESSION_AUTO, kRows, value);
  }
}

TEST_F(ColCodecsTest, ConstantAndEmptyStrings) {
  const Value constant = [](uint64_t) -> std::optional<std::string> {
    return "the same";
  };
  RoundTrip(COMPRESSION_DICT_LZ4, {}, 5000, 2048, constant);
  const Value empties = [](uint64_t g) -> std::optional<std::string> {
    if (g % 3 == 0) {
      return "";
    }
    if (g % 3 == 1) {
      return std::nullopt;
    }
    return "x";
  };
  RoundTrip(COMPRESSION_DICT_LZ4, {}, 5000, 2048, empties);
  RoundTrip(COMPRESSION_LZ4, {}, 5000, 2048, empties);
}

TEST_F(ColCodecsTest, ChainGroupsOfEmptyStrings) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 128 < 64) {
      return "";
    }
    return "row-" + std::to_string(g);
  };
  for (const auto codec :
       {COMPRESSION_FSST, COMPRESSION_COL_FSST12, COMPRESSION_COL_FSST_PLUS}) {
    SCOPED_TRACE(static_cast<int>(codec));
    RoundTrip(codec, {}, 5000, 2048, value);
  }
}

TEST_F(ColCodecsTest, AllNull) {
  const Value none = [](uint64_t) -> std::optional<std::string> {
    return std::nullopt;
  };
  RoundTrip(COMPRESSION_DICT_LZ4, {}, 3000, 2048, none);
  RoundTrip(COMPRESSION_LZ4, {}, 3000, 2048, none);
}

TEST_F(ColCodecsTest, SingleRow) {
  RoundTrip(COMPRESSION_DICT_LZ4, {}, 1, 2048, kUniqueShort);
  RoundTrip(COMPRESSION_LZ4, {}, 1, 2048, kUniqueShort);
}

namespace {

std::vector<std::unique_ptr<duckdb::Vector>> Chunks(uint64_t rows,
                                                    const Value& value) {
  std::vector<std::unique_ptr<duckdb::Vector>> chunks;
  for (uint64_t pos = 0; pos < rows; pos += STANDARD_VECTOR_SIZE) {
    const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
    auto vec = std::make_unique<duckdb::Vector>(duckdb::LogicalType::VARCHAR,
                                                STANDARD_VECTOR_SIZE);
    auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(*vec);
    auto& validity = duckdb::FlatVector::ValidityMutable(*vec);
    validity.Reset(STANDARD_VECTOR_SIZE);
    for (uint64_t k = 0; k < take; ++k) {
      if (const auto v = value(pos + k)) {
        d[k] = duckdb::StringVector::AddString(*vec, *v);
      } else {
        validity.SetInvalid(k);
      }
    }
    duckdb::FlatVector::SetSize(*vec, take);
    chunks.push_back(std::move(vec));
  }
  return chunks;
}

std::vector<irs::WriteChunk> WriteChunks(
  const std::vector<std::unique_ptr<duckdb::Vector>>& chunks) {
  std::vector<irs::WriteChunk> out;
  for (const auto& c : chunks) {
    out.push_back(irs::RefChunk(*c, c->size()));
  }
  return out;
}

uint64_t RowsOf(std::span<const irs::WriteChunk> chunks) {
  return absl::c_accumulate(chunks, uint64_t{0},
                            [](uint64_t sum, const irs::WriteChunk& chunk) {
                              return sum + chunk.data.size();
                            });
}

std::vector<duckdb::CompressionType> SealAuto(
  duckdb::DatabaseInstance& db, std::span<const irs::WriteChunk> chunks,
  const irs::ColCodecParams& params, irs::codecs::ColumnTuning& tuning,
  const irs::codecs::CodecSet& disabled = {}) {
  tests::WriteScratch scratch{db, TestEnv::MemoryRoot()};
  auto& ctx = scratch.Ctx();
  std::vector<duckdb::CompressionType> types;
  const auto flush = [&](const irs::codecs::Codec& codec,
                         duckdb::BaseStatistics, uint64_t, std::string_view,
                         std::string_view) { types.push_back(codec.type); };
  irs::codecs::ColumnDataCheckpointData checkpoint{
    .type = duckdb::LogicalType::VARCHAR,
    .ctx = &ctx,
    .flush = flush,
    .params = params,
    .tuning = tuning,
    .disabled = disabled,
    .rows = {chunks, RowsOf(chunks)},
  };
  irs::codecs::Compress(COMPRESSION_AUTO, checkpoint);
  return types;
}

bool AllText(const std::vector<duckdb::CompressionType>& types) {
  return absl::c_all_of(types, [](duckdb::CompressionType type) {
    return irs::codecs::IsText(type);
  });
}

const Value kWordSoup = [](uint64_t g) -> std::optional<std::string> {
  static constexpr std::string_view kWords[] = {
    "event",  "completed", "for",   "user",    "on",      "host",
    "status", "ok",        "retry", "queue",   "latency", "ms",
    "region", "eu-west",   "trace", "sampled", "payload", "bytes"};
  std::string s;
  for (uint64_t k = 0; k < 24; ++k) {
    s += kWords[(g * 7 + k * 13) % std::size(kWords)];
    s += ' ';
  }
  s += std::to_string(g);
  return s;
};

const Value kVocabulary = [](uint64_t g) -> std::optional<std::string> {
  std::mt19937_64 rng{g * 0x9E3779B97F4A7C15ULL + 7};
  std::string s;
  for (int k = 0; k < 40; ++k) {
    const auto w = rng() % 3000;
    const auto word = w * w / 3000;
    std::mt19937_64 letters{word + 1};
    for (uint64_t c = 0; c < 3 + word % 8; ++c) {
      s.push_back(static_cast<char>('a' + letters() % 26));
    }
    s.push_back(' ');
  }
  return s;
};

}  // namespace

TEST_F(ColCodecsTest, NamedCodecSealsEverySegment) {
  using irs::codecs::ByteCodec;
  using irs::codecs::Shape;
  struct Choice {
    Shape shape;
    ByteCodec leaf;
  };
  const Choice choices[] = {
    {Shape::Dictionary, ByteCodec::Fsst},
    {Shape::Dictionary, ByteCodec::Lz4},
    {Shape::Dictionary, ByteCodec::Zstd},
    {Shape::Dictionary, ByteCodec::FsstPlus},
    {Shape::Dictionary, ByteCodec::OnPair},
    {Shape::Dictionary, ByteCodec::Fsst12},
    {Shape::Plain, ByteCodec::Fsst},
    {Shape::Plain, ByteCodec::Lz4},
    {Shape::Plain, ByteCodec::Zstd},
    {Shape::Plain, ByteCodec::FsstPlus},
    {Shape::Plain, ByteCodec::OnPair},
    {Shape::Plain, ByteCodec::Fsst12},
  };
  const auto chunks = Chunks(20000, kWordSoup);
  const auto write_chunks = WriteChunks(chunks);
  tests::WriteScratch scratch{Db(), TestEnv::MemoryRoot()};
  auto& ctx = scratch.Ctx();
  for (const auto choice : choices) {
    irs::codecs::ColumnTuning tuning;
    uint64_t segments = 0;
    uint64_t rows = 0;
    const auto flush = [&](const irs::codecs::Codec&, duckdb::BaseStatistics,
                           uint64_t count, std::string_view, std::string_view) {
      ++segments;
      rows += count;
    };
    irs::codecs::ColumnDataCheckpointData checkpoint{
      .type = duckdb::LogicalType::VARCHAR,
      .ctx = &ctx,
      .flush = flush,
      .params = {.segment_target = 16 * 1024},
      .tuning = tuning,
      .rows = {write_chunks, RowsOf(write_chunks)},
    };
    irs::codecs::Compress(irs::codecs::CodecOf(choice.shape, choice.leaf),
                          checkpoint);
    EXPECT_GT(segments, 1u);
    EXPECT_EQ(rows, 20000u);
  }
}

TEST_F(ColCodecsTest, AutoChoosesPerRowGroup) {
  using irs::codecs::Shape;
  constexpr uint64_t kSwitch = 10 * STANDARD_VECTOR_SIZE;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 11 == 0) {
      return std::nullopt;
    }
    if (g < kSwitch) {
      return Pseudo(g, 24);
    }
    return "status-" + std::to_string(g % 4);
  };
  const auto chunks = Chunks(3 * kSwitch, value);
  const auto write_chunks = WriteChunks(chunks);
  irs::codecs::ColumnTuning tuning;
  const auto seal = [&](size_t first, size_t end) {
    const auto types =
      SealAuto(Db(), std::span{write_chunks}.subspan(first, end - first),
               {.segment_target = 16 * 1024}, tuning);
    EXPECT_TRUE(AllText(types));
    std::vector<Shape> shapes;
    for (const auto type : types) {
      if (irs::codecs::IsText(type)) {
        shapes.push_back(irs::codecs::ShapeOf(type));
      }
    }
    return shapes;
  };
  const auto all = [](const std::vector<Shape>& shapes, Shape shape) {
    return !shapes.empty() &&
           absl::c_all_of(shapes, [&](Shape s) { return s == shape; });
  };
  const auto distinct = seal(0, 10);
  EXPECT_GT(distinct.size(), 1u);
  EXPECT_TRUE(all(distinct, Shape::Plain))
    << ::testing::PrintToString(distinct);
  const auto repeated = seal(10, 30);
  EXPECT_TRUE(all(repeated, Shape::Dictionary))
    << ::testing::PrintToString(repeated);
  const auto mixed = seal(2, 12);
  EXPECT_GT(mixed.size(), 1u);
  EXPECT_TRUE(all(mixed, Shape::Plain)) << ::testing::PrintToString(mixed);

  RoundTrip(COMPRESSION_AUTO, {.segment_target = 16 * 1024}, 3 * kSwitch,
            DEFAULT_ROW_GROUP_SIZE, value);
}

TEST_F(ColCodecsTest, AutoLeavesDisabledTextCodecsOut) {
  using irs::codecs::Shape;
  const Value urls = [](uint64_t g) -> std::optional<std::string> {
    const auto page = g % 1500;
    return "https://example.org/section/" + std::to_string(page % 50) +
           "/page?id=" + std::to_string((page * 7919) % 100003);
  };
  const auto chunks = Chunks(4 * STANDARD_VECTOR_SIZE, urls);
  const auto write_chunks = WriteChunks(chunks);
  const auto without =
    [](std::initializer_list<duckdb::CompressionType> types) {
      irs::codecs::CodecSet disabled;
      for (const auto type : types) {
        disabled.set(std::to_underlying(type));
      }
      return disabled;
    };
  const auto seal = [&](irs::codecs::ColumnTuning& tuning,
                        const irs::codecs::CodecSet& disabled) {
    const auto types = SealAuto(Db(), write_chunks, {}, tuning, disabled);
    return std::set<duckdb::CompressionType>{types.begin(), types.end()};
  };

  irs::codecs::ColumnTuning kept;
  const auto all = seal(kept, {});
  ASSERT_EQ(all.size(), 1u);
  const auto first = *all.begin();
  ASSERT_TRUE(irs::codecs::IsText(first))
    << duckdb::CompressionTypeToString(first);
  const auto shape = irs::codecs::ShapeOf(first);

  const auto second = seal(kept, without({first}));
  ASSERT_EQ(second.size(), 1u);
  EXPECT_NE(*second.begin(), first);
  EXPECT_TRUE(irs::codecs::IsText(*second.begin()));
  EXPECT_EQ(irs::codecs::ShapeOf(*second.begin()), shape);

  const auto other = shape == Shape::Plain ? Shape::Dictionary : Shape::Plain;
  irs::codecs::ColumnTuning fresh;
  const auto shaped = seal(
    fresh, without({irs::codecs::CodecOf(shape, irs::codecs::ByteCodec::Fsst),
                    irs::codecs::CodecOf(shape, irs::codecs::ByteCodec::Lz4)}));
  ASSERT_EQ(shaped.size(), 1u);
  ASSERT_TRUE(irs::codecs::IsText(*shaped.begin()));
  EXPECT_EQ(irs::codecs::ShapeOf(*shaped.begin()), other);

  irs::codecs::ColumnTuning none;
  EXPECT_EQ(seal(none, without({COMPRESSION_FSST, COMPRESSION_LZ4,
                                COMPRESSION_DICT_FSST, COMPRESSION_DICT_LZ4})),
            std::set<duckdb::CompressionType>{COMPRESSION_UNCOMPRESSED});
}

TEST_F(ColCodecsTest,
       AutoStoresRepeatingTextWithNullsPlainWhenDictionaryCodecsAreDisabled) {
  constexpr uint64_t kRows = 4096;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 7 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("tenant-", g % 40, "/region-with-a-long-suffix");
  };
  duckdb::DBConfig::GetConfig(Db()).SetDisabledCompressionMethods(
    {duckdb::CompressionType::COMPRESSION_DICT_FSST,
     duckdb::CompressionType::COMPRESSION_DICT_LZ4});
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    SCOPED_TRACE(tier == irs::WriteTier::Merge ? "merge" : "flush");
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_AUTO, {.tier = tier}, kRows, kRows, value);
    {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const auto& block : col->DataBlocks()) {
        ASSERT_TRUE(irs::codecs::IsText(block.codec->type))
          << duckdb::CompressionTypeToString(block.codec->type);
        EXPECT_EQ(irs::codecs::ShapeOf(block.codec->type),
                  irs::codecs::Shape::Plain)
          << duckdb::CompressionTypeToString(block.codec->type);
      }
    }
    Verify(dir, COMPRESSION_AUTO, kRows, value);
  }
}

TEST_F(ColCodecsTest, PointReadsAlternateBlocksOfDifferentCodecs) {
  constexpr uint64_t kRows = 6 * 1024;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if ((g / 1024) % 2 == 0) {
      return absl::StrCat("v", g % 3);
    }
    return absl::StrCat("unique-", g * 7919, "-", g);
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_AUTO, {}, kRows, 1024, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  absl::flat_hash_set<duckdb::CompressionType> codecs;
  for (const auto& block : col->DataBlocks()) {
    codecs.insert(block.codec->type);
  }
  ASSERT_GT(codecs.size(), 1u);

  irs::ColumnReader::PointReader cursor{r, *col};
  duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
  for (uint64_t i = 0; i < kRows; i += 37) {
    for (const auto g : {i, kRows - 1 - i}) {
      duckdb::FlatVector::ValidityMutable(out).Reset();
      EXPECT_TRUE(cursor.FetchRow(g, out, 0)) << "row " << g;
      ExpectRow(out, 0, g, value);
    }
  }
}

TEST_F(ColCodecsTest, BatchedPointReadsKeepTheStringsOfEveryBlock) {
  constexpr uint64_t kRows = 8 * 1024;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return absl::StrCat("uncompressed-row-", g * 7919, "-", g);
  };
  for (const auto codec : {COMPRESSION_UNCOMPRESSED, COMPRESSION_LZ4}) {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, 1024, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    ASSERT_GT(col->DataBlocks().size(), 4u);
    for (const auto& block : col->DataBlocks()) {
      ASSERT_EQ(duckdb::CompressionTypeToString(block.codec->type),
                Written(codec));
    }

    irs::ColumnReader::PointReader cursor{r, *col};
    std::vector<uint32_t> rows;
    for (uint64_t g = 5; g < kRows; g += 13) {
      rows.push_back(g);
    }
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    cursor.FetchRows(rows, 0, out, 0);
    for (size_t k = 0; k < rows.size(); ++k) {
      ExpectRow(out, k, rows[k], value);
    }
  }
}

TEST_F(ColCodecsTest, PointReadsUseTheCachedDictionary) {
  constexpr uint64_t kRows = 20000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 11 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("dictionary-entry-", g % 97);
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, 8192, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().size(), 1u);
  for (int pass = 0; pass < 2; ++pass) {
    auto state = col->InitScan(r.Ctx());
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      const auto take = std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, take);
      out.Flatten();
    }
  }
  auto& cache = Db().GetObjectCache();
  const auto keys = CacheKeys(r, *col);
  for (size_t b = 0; b < keys.size(); ++b) {
    const auto cached = cache.Get<irs::codecs::DecodedDictionary>(keys[b]);
    ASSERT_NE(cached, nullptr) << "block " << b;
    auto& data = cached->Dictionary()->data;
    auto* values = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(data);
    for (duckdb::idx_t i = 1; i < data.size(); ++i) {
      values[i] = duckdb::StringVector::AddString(
        data, absl::StrCat("cached:", values[i].GetString()));
    }
  }
  const Value cached = [&](uint64_t g) -> std::optional<std::string> {
    if (const auto v = value(g)) {
      return absl::StrCat("cached:", *v);
    }
    return std::nullopt;
  };

  irs::ColumnReader::PointReader cursor{r, *col};
  std::vector<uint32_t> rows;
  for (uint64_t g = 3; g < kRows; g += 29) {
    rows.push_back(g);
  }
  duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  cursor.FetchRows(rows, 0, out, 0);
  for (size_t k = 0; k < rows.size(); ++k) {
    ExpectRow(out, k, rows[k], cached);
  }
  duckdb::Vector one{duckdb::LogicalType::VARCHAR, 1};
  for (const auto g : {uint64_t{1}, kRows / 2 + 1, kRows - 1}) {
    duckdb::FlatVector::ValidityMutable(one).Reset();
    cursor.FetchRow(g, one, 0);
    ExpectRow(one, 0, g, cached);
  }
}

TEST_F(ColCodecsTest, BatchedPointReadsCopyTheirValuesWhenTheCacheHasNoRoom) {
  constexpr uint64_t kRows = 8000;
  const Value distinct = [](uint64_t g) -> std::optional<std::string> {
    return absl::StrCat("https://example.org/catalog/", 100000000 + g,
                        "/reviews?page=", g % 7);
  };
  const Value repeating = [&](uint64_t g) -> std::optional<std::string> {
    return distinct(g % 200);
  };
  auto& cache = Db().GetObjectCache();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&] { cache.SetMaxMemory(room); };
  std::vector<uint32_t> rows;
  for (uint64_t g = 7; g < kRows * 6 / 10; g += 79) {
    rows.push_back(g);
  }
  ASSERT_LT(rows.size(), 64u);
  for (const auto codec : {COMPRESSION_DICT_FSST, COMPRESSION_DICT_LZ4}) {
    for (const auto* value : {&distinct, &repeating}) {
      SCOPED_TRACE(absl::StrCat(Written(codec), value == &distinct
                                                  ? ", distinct values"
                                                  : ", repeating values"));
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, {}, kRows, 8192, *value);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      ASSERT_EQ(col->DataBlocks().size(), 1u);
      ASSERT_EQ(
        duckdb::CompressionTypeToString(col->DataBlocks().front().codec->type),
        Written(codec));
      const auto copied_bytes = [&] {
        irs::ColumnReader::PointReader cursor{r, *col};
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        cursor.FetchRows(rows, 0, out, 0);
        for (size_t k = 0; k < rows.size(); ++k) {
          ExpectRow(out, k, rows[k], *value);
        }
        return duckdb::StringVector::GetStringAllocator(out).SizeInBytes();
      };
      cache.SetMaxMemory(cache.GetCurrentMemory());
      if (value == &distinct) {
        EXPECT_GT(copied_bytes(), 0u);
      } else {
        EXPECT_EQ(copied_bytes(), 0u);
      }
      cache.SetMaxMemory(room);
      EXPECT_EQ(copied_bytes(), 0u);
    }
  }
}

TEST_F(ColCodecsTest,
       SelectionsReadADictionaryOfDistinctValuesWithoutCacheRoom) {
  constexpr uint64_t kRows = 40000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 97 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("https://example.org/catalog/", (g * 7919) % 100003,
                        "/item/", g, "/reviews");
  };
  auto& cache = Db().GetObjectCache();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&] { cache.SetMaxMemory(room); };
  for (const auto codec : {COMPRESSION_DICT_FSST, COMPRESSION_COL_DICT_FSST12,
                           COMPRESSION_DICT_LZ4}) {
    SCOPED_TRACE(Written(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, 8192, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    cache.SetMaxMemory(cache.GetCurrentMemory());
    const auto gather = [&](const std::vector<uint64_t>& picked) {
      auto state = col->InitScan(r.Ctx());
      size_t i = 0;
      while (i < picked.size()) {
        const auto take =
          std::min<size_t>(picked.size() - i, STANDARD_VECTOR_SIZE);
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
        irs::column_internal::GatherRows(*col, state, Rows2{&picked[i], take},
                                         out, 0, /*whole_output=*/true);
        out.Flatten();
        for (size_t k = 0; k < take; ++k) {
          ExpectRow(out, k, picked[i + k], value);
        }
        i += take;
      }
    };
    std::vector<uint64_t> every_tenth;
    for (uint64_t g = 1; g < kRows; g += 10) {
      every_tenth.push_back(g);
    }
    gather(every_tenth);
    std::vector<uint64_t> sparse_then_dense;
    for (uint64_t g = 1; g < kRows; g += g < 3000 ? 10 : 1) {
      sparse_then_dense.push_back(g);
    }
    gather(sparse_then_dense);
    std::vector<uint64_t> sparse_then_sparser;
    for (uint64_t g = 1; g < kRows; g += g % 20000 < 5000 ? 10 : 53) {
      sparse_then_sparser.push_back(g);
    }
    gather(sparse_then_sparser);
    cache.SetMaxMemory(room);
  }
}

TEST_F(ColCodecsTest, RowReadsDecodeTheSharedBytesOfEarlierEntries) {
  constexpr uint32_t kRows = 12000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 97 == 0) {
      return std::nullopt;
    }
    std::string v = absl::StrCat(
      "https://example.org/",
      absl::Hex((g / 5) * 2654435761 % 4294967291, absl::kZeroPad8), "/");
    for (uint64_t k = 0; k < 3 + g % 7 * 11; ++k) {
      v.push_back(static_cast<char>(0xC2 + (g * 31 + k * 17) % 30));
      v.push_back(static_cast<char>(0x80 + (g * 7 + k * 13) % 64));
    }
    absl::StrAppend(&v, "/item/", g);
    v.append(g % 13 * 40, static_cast<char>('a' + g % 5));
    return v;
  };
  auto& cache = Db().GetObjectCache();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&] { cache.SetMaxMemory(room); };
  for (const auto codec :
       {COMPRESSION_FSST, COMPRESSION_COL_FSST12, COMPRESSION_DICT_FSST,
        COMPRESSION_COL_DICT_FSST12}) {
    SCOPED_TRACE(Written(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, 8192, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    cache.SetMaxMemory(cache.GetCurrentMemory());
    {
      irs::ColumnReader::PointReader cursor{r, *col};
      for (uint32_t g = 3; g < kRows; g += 41) {
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        cursor.FetchRows(std::span<const uint32_t>{&g, 1}, 0, out, 0);
        ExpectRow(out, 0, g, value);
      }
    }
    {
      irs::ColumnReader::PointReader cursor{r, *col};
      std::vector<uint32_t> rows;
      const auto fetch = [&] {
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        cursor.FetchRows(rows, 0, out, 0);
        for (size_t k = 0; k < rows.size(); ++k) {
          ExpectRow(out, k, rows[k], value);
        }
        rows.clear();
      };
      for (uint32_t g = 1; g < kRows; g += g % 16 < 4 ? 1 : 23) {
        rows.push_back(g);
        if (rows.size() == 48) {
          fetch();
        }
      }
      fetch();
    }
    const auto gather = [&](const std::vector<uint64_t>& picked) {
      auto state = col->InitScan(r.Ctx());
      size_t i = 0;
      while (i < picked.size()) {
        const auto take =
          std::min<size_t>(picked.size() - i, STANDARD_VECTOR_SIZE);
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
        irs::column_internal::GatherRows(*col, state, Rows2{&picked[i], take},
                                         out, 0, /*whole_output=*/true);
        out.Flatten();
        for (size_t k = 0; k < take; ++k) {
          ExpectRow(out, k, picked[i + k], value);
        }
        i += take;
      }
    };
    std::vector<uint64_t> three_of_sixteen;
    for (uint64_t g = 0; g < kRows; ++g) {
      if (g % 16 == 5 || g % 16 == 6 || g % 16 == 11) {
        three_of_sixteen.push_back(g);
      }
    }
    gather(three_of_sixteen);
    std::vector<uint64_t> every_tenth;
    for (uint64_t g = 4; g < kRows; g += 10) {
      every_tenth.push_back(g);
    }
    gather(every_tenth);
    std::vector<uint64_t> few;
    for (uint64_t g = 9; g < kRows; g += 211) {
      few.push_back(g);
    }
    gather(few);
    cache.SetMaxMemory(room);
  }
}

TEST_F(ColCodecsTest, TwelveBitSymbolTablesAreStoredOncePerRowGroup) {
  constexpr uint64_t kRows = 24000;
  constexpr uint32_t kRowGroup = 8192;
  constexpr uint64_t kFirst = 1000;
  constexpr uint64_t kCount = 20000;
  constexpr size_t kGroups = (kRows + kRowGroup - 1) / kRowGroup;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 53 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("https://example.org/", g % 977, "/catalog/",
                        (g * 7919) % 100003, "/item/", g, "?ref=", g % 31);
  };
  const irs::ColCodecParams params{.segment_target = 32 * 1024};
  const auto tables = [](const irs::ColumnReader& col) {
    std::set<uint64_t> offsets;
    for (const auto& block : col.DataBlocks()) {
      if (block.shared_size != 0) {
        offsets.insert(block.shared_offset);
      }
    }
    return offsets.size();
  };
  const auto check = [&](const tests::IndexDir& dir,
                         duckdb::CompressionType codec) {
    const bool shares =
      codec == COMPRESSION_COL_FSST12 || codec == COMPRESSION_COL_DICT_FSST12;
    Write(dir, codec, params, kRows, kRowGroup, value);
    Verify(dir, codec, kRows, value);
    irs::SegmentReader src = irs::tests::OpenColReader(dir, kSeg);
    const auto* source = src.Column(kField);
    ASSERT_NE(source, nullptr);
    ASSERT_GT(source->DataBlocks().size(), 2 * kGroups);
    for (const auto& block : source->DataBlocks()) {
      EXPECT_EQ(block.shared_size != 0, shares);
    }
    EXPECT_EQ(tables(*source), shares ? kGroups : 0);
    {
      irs::ColWriter w{Db(), dir.Tracker("copy"), params.tier};
      auto& cw = w.OpenColumn(kField, duckdb::LogicalType::VARCHAR,
                              {.row_group_size = kRowGroup,
                               .compression = codec,
                               .codec_params = params});
      irs::ColumnSource from{*source, src.Ctx()};
      ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
      ASSERT_TRUE(
        cw.CopyRows(kRows, from, kFirst, kCount, [] { return true; }));
      ASSERT_TRUE(w.Commit(0));
      dir.Seal("copy", *w.TakeReader());
    }
    irs::SegmentReader dst = irs::tests::OpenColReader(dir, "copy");
    const auto* copied = dst.Column(kField);
    ASSERT_NE(copied, nullptr);
    ASSERT_EQ(copied->RowCount(), kRows + kCount);
    for (const auto& block : copied->DataBlocks()) {
      EXPECT_EQ(block.shared_size != 0, shares);
    }
    if (shares) {
      EXPECT_GE(tables(*copied), 2 * kGroups);
    }
    auto state = copied->InitScan(dst.Ctx());
    for (uint64_t pos = 0; pos < kRows + kCount;) {
      const auto take =
        std::min<uint64_t>(kRows + kCount - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      copied->Scan(state, out, take);
      out.Flatten();
      for (duckdb::idx_t k = 0; k < take; ++k) {
        const auto row = pos + k;
        ExpectRow(out, k, row < kRows ? row : kFirst + (row - kRows), value);
      }
      pos += take;
    }
    irs::ColumnReader::PointReader cursor{dst, *copied};
    for (uint32_t row = 5; row < kRows + kCount; row += 997) {
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      cursor.FetchRows(std::span<const uint32_t>{&row, 1}, 0, out, 0);
      ExpectRow(out, 0, row < kRows ? row : kFirst + (row - kRows), value);
    }
  };
  for (const auto codec : {COMPRESSION_COL_FSST12, COMPRESSION_COL_DICT_FSST12,
                           COMPRESSION_FSST, COMPRESSION_DICT_FSST}) {
    SCOPED_TRACE(Written(codec));
    {
      SCOPED_TRACE("memory");
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      check(dir, codec);
    }
    {
      SCOPED_TRACE("files");
      const auto path =
        test_dir() / absl::StrCat("col_codecs_shared_table_", Written(codec));
      std::filesystem::create_directories(path);
      tests::IndexDir dir{Db(), path.string()};
      check(dir, codec);
    }
  }
}

TEST_F(ColCodecsTest, AutoIsNoLargerThanItsCandidates) {
  const duckdb::CompressionType candidates[] = {
    COMPRESSION_DICT_FSST, COMPRESSION_FSST, COMPRESSION_DICT_LZ4,
    COMPRESSION_LZ4};
  struct Corpus {
    const char* name;
    const Value* value;
    uint64_t rows;
  };
  const Corpus corpora[] = {
    {"low-cardinality", &kLowCardinalityWithNulls, 30000},
    {"unique-short", &kUniqueShort, 30000},
    {"word-soup", &kWordSoup, 30000},
    {"long-text", &kLongTextWithNulls, 3000},
  };
  for (const auto& corpus : corpora) {
    tests::IndexDir auto_dir{Db(), TestEnv::MemoryRoot()};
    Write(auto_dir, COMPRESSION_AUTO, {}, corpus.rows, 16384, *corpus.value);
    const auto auto_bytes = ColumnBytes(auto_dir);
    auto best = std::numeric_limits<uint64_t>::max();
    for (const auto codec : candidates) {
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, {}, corpus.rows, 16384, *corpus.value);
      best = std::min(best, ColumnBytes(dir));
    }
    EXPECT_LE(auto_bytes, best + best / 8)
      << corpus.name << " auto " << auto_bytes << " best named " << best;
  }
}

TEST_F(ColCodecsTest, SampledPricesDoNotLoseToTheCandidatesTheyPrice) {
  const Value urls = [](uint64_t g) -> std::optional<std::string> {
    return "https://example.org/section/" + std::to_string(g % 5000) +
           "/page?id=" + std::to_string(g % 97);
  };
  struct Arm {
    const char* name;
    const Value* value;
    uint64_t rows;
    uint32_t segment_target;
    duckdb::CompressionType named;
    uint8_t level;
  };
  const Arm arms[] = {
    {"periodic urls", &urls, 150000, irs::ColCodecParams{}.segment_target,
     COMPRESSION_LZ4, 6},
    {"word soup", &kWordSoup, 60000, 64 * 1024, COMPRESSION_FSST, 0},
  };
  for (const auto& arm : arms) {
    tests::IndexDir auto_dir{Db(), TestEnv::MemoryRoot()};
    Write(auto_dir, COMPRESSION_AUTO, {.segment_target = arm.segment_target},
          arm.rows, DEFAULT_ROW_GROUP_SIZE, *arm.value);
    tests::IndexDir named_dir{Db(), TestEnv::MemoryRoot()};
    Write(
      named_dir, arm.named,
      {.compression_level = arm.level, .segment_target = arm.segment_target},
      arm.rows, DEFAULT_ROW_GROUP_SIZE, *arm.value);
    const auto auto_bytes = ColumnBytes(auto_dir);
    const auto named_bytes = ColumnBytes(named_dir);
    EXPECT_LE(auto_bytes, named_bytes + named_bytes / 100)
      << arm.name << " auto " << auto_bytes << " named " << named_bytes;
    Verify(auto_dir, COMPRESSION_AUTO, arm.rows, *arm.value);
  }
}

TEST_F(ColCodecsTest, AutoLevelsComeFromTheLadders) {
  const std::set<std::string> lz4{"1", "4", "6"};
  const std::pair<const char*, const Value*> corpora[] = {
    {"low-cardinality", &kLowCardinalityWithNulls},
    {"unique-short", &kUniqueShort},
    {"word-soup", &kWordSoup},
    {"long-text", &kLongTextWithNulls},
  };
  for (const auto& [name, value] : corpora) {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_AUTO, {.segment_target = 16 * 1024}, 6000, 2048,
          *value);
    for (const auto& [type, level] : BlockLevels(dir)) {
      const auto label = absl::StrCat(
        name, " ", duckdb::CompressionTypeToString(type), " level ", level);
      switch (type) {
        case COMPRESSION_LZ4:
        case COMPRESSION_DICT_LZ4:
          EXPECT_TRUE(lz4.contains(level)) << label;
          break;
        case COMPRESSION_FSST:
        case COMPRESSION_DICT_FSST:
        case COMPRESSION_COL_FSST_PLUS:
        case COMPRESSION_COL_DICT_FSST_PLUS:
        case COMPRESSION_COL_ONPAIR:
        case COMPRESSION_COL_DICT_ONPAIR:
        case COMPRESSION_COL_FSST12:
        case COMPRESSION_COL_DICT_FSST12:
          EXPECT_EQ(level, "0") << label;
          break;
        default:
          EXPECT_TRUE(type == COMPRESSION_UNCOMPRESSED ||
                      type == COMPRESSION_CONSTANT)
            << label;
      }
    }
  }
}

TEST_F(ColCodecsTest, AutoLevelsFollowTheData) {
  const auto levels = [&](const Value& value, uint64_t rows) {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_AUTO, {.segment_target = 64 * 1024}, rows,
          DEFAULT_ROW_GROUP_SIZE, value);
    std::set<std::string> out;
    for (const auto& [type, level] : BlockLevels(dir)) {
      if (!level.empty() && level != "0") {
        out.insert(
          absl::StrCat(duckdb::CompressionTypeToString(type), ":", level));
      }
    }
    return out;
  };
  const auto top = [](const std::set<std::string>& found) {
    int level = 0;
    for (const auto& s : found) {
      level = std::max(level, std::stoi(s.substr(s.rfind(':') + 1)));
    }
    return level;
  };
  const Value vocabulary = [](uint64_t g) -> std::optional<std::string> {
    return kVocabulary(g % 2000);
  };
  const auto text = levels(vocabulary, 8000);
  ASSERT_FALSE(text.empty());
  EXPECT_GT(top(text), 1) << ::testing::PrintToString(text);
}

TEST_F(ColCodecsTest, AutoTunesLevelsOnTheFirstRowGroupWithData) {
  using Chunked = std::vector<std::unique_ptr<duckdb::Vector>>;
  constexpr uint64_t kRowGroup = 1024;
  const auto seal = [&](const Chunked& chunks,
                        irs::codecs::ColumnTuning& tuning) {
    EXPECT_TRUE(AllText(SealAuto(Db(), WriteChunks(chunks), {}, tuning)));
  };
  const auto seal_constant = [&](const Chunked& chunks,
                                 irs::codecs::ColumnTuning& tuning) {
    EXPECT_TRUE(
      absl::c_all_of(SealAuto(Db(), WriteChunks(chunks), {}, tuning),
                     [](auto type) { return type == COMPRESSION_CONSTANT; }));
  };
  const auto levels = [](const irs::codecs::ColumnTuning& tuning) {
    std::vector<int> out;
    for (const auto type : {COMPRESSION_DICT_LZ4, COMPRESSION_LZ4}) {
      const auto& hint = tuning.hints[irs::codecs::CodecIndex(type)];
      out.push_back(hint.refreshed != 0 ? 1 : 0);
      out.push_back(hint.variant);
    }
    return out;
  };
  const Value constant = [](uint64_t) -> std::optional<std::string> {
    return "n/a";
  };
  const Value vocabulary = [](uint64_t g) -> std::optional<std::string> {
    return kVocabulary(g % (kRowGroup / 4));
  };
  const auto text = Chunks(kRowGroup, vocabulary);
  const auto nulls = Chunks(kRowGroup, kAllNull);
  const auto constants = Chunks(kRowGroup, constant);

  irs::codecs::ColumnTuning untuned;
  seal_constant(nulls, untuned);
  irs::codecs::ColumnTuning tuned;
  seal(text, tuned);
  ASSERT_NE(levels(tuned), levels(untuned));

  const std::pair<const char*, const Chunked*> heads[] = {
    {"all null", &nulls},
    {"constant", &constants},
  };
  for (const auto& [name, head] : heads) {
    for (int groups = 1; groups <= 2; ++groups) {
      SCOPED_TRACE(absl::StrCat(groups, " ", name, " row groups"));
      irs::codecs::ColumnTuning tuning;
      for (int g = 0; g < groups; ++g) {
        seal_constant(*head, tuning);
      }
      seal(text, tuning);
      EXPECT_EQ(levels(tuning), levels(tuned));
    }
  }
}

const std::set<duckdb::CompressionType>& ColumnstoreLeaves() {
  static const std::set<duckdb::CompressionType> leaves{
    COMPRESSION_LZ4,         COMPRESSION_DICT_LZ4, COMPRESSION_FSST,
    COMPRESSION_DICT_FSST,   COMPRESSION_ZSTD,     COMPRESSION_DICT_ZSTD,
    COMPRESSION_UNCOMPRESSED};
  return leaves;
}

TEST_F(ColCodecsTest, AutoPicksColumnstoreLeaves) {
  const auto& leaves = ColumnstoreLeaves();
  struct Corpus {
    const char* name;
    const Value* value;
    uint64_t rows;
  };
  const Corpus corpora[] = {
    {"low-cardinality", &kLowCardinalityWithNulls, 30000},
    {"unique-short", &kUniqueShort, 30000},
    {"word-soup", &kWordSoup, 30000},
    {"long-text", &kLongTextWithNulls, 3000},
  };
  for (const auto& corpus : corpora) {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_AUTO, {}, corpus.rows, 16384, *corpus.value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const auto& block : col->DataBlocks()) {
      EXPECT_TRUE(leaves.contains(block.codec->type))
        << corpus.name << " "
        << duckdb::CompressionTypeToString(block.codec->type);
    }
  }
}

TEST_F(ColCodecsTest, TransactionalCodecsLeaveTextToTheColumnstore) {
  struct Corpus {
    const char* name;
    const Value* value;
    uint64_t rows;
  };
  const Corpus corpora[] = {
    {"low-cardinality", &kLowCardinalityWithNulls, 30000},
    {"long-text", &kLongTextWithNulls, 3000},
  };
  for (const auto forced : {COMPRESSION_RLE, COMPRESSION_BITPACKING}) {
    for (const auto& corpus : corpora) {
      SCOPED_TRACE(absl::StrCat(duckdb::CompressionTypeToString(forced), " ",
                                corpus.name));
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, forced, {}, corpus.rows, 16384, *corpus.value);
      Verify(dir, COMPRESSION_AUTO, corpus.rows, *corpus.value);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const auto& block : col->DataBlocks()) {
        EXPECT_TRUE(ColumnstoreLeaves().contains(block.codec->type))
          << duckdb::CompressionTypeToString(block.codec->type);
      }
    }
  }
}

TEST_F(ColCodecsTest, AScanStartsEveryRowGroupWithADictionaryVector) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return "status-" + std::to_string(g % 37);
  };
  constexpr uint32_t kRowGroup = 2 * STANDARD_VECTOR_SIZE;
  constexpr uint32_t kRows = 3 * kRowGroup;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, kRowGroup, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->DataBlocks().size(), 3u);
  auto state = col->InitScan(r.Ctx());
  for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    ASSERT_EQ(col->Scan(state, out, STANDARD_VECTOR_SIZE),
              duckdb::idx_t{STANDARD_VECTOR_SIZE});
    EXPECT_EQ(out.GetVectorType(), duckdb::VectorType::DICTIONARY_VECTOR)
      << "row " << pos;
    for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; i += 97) {
      EXPECT_EQ(out.GetValue(i).ToString(), *value(pos + i))
        << "row " << pos + i;
    }
  }
}

TEST_F(ColCodecsTest,
       AShortScanIsADictionaryVectorOnlyOverNoMoreEntriesThanRows) {
  constexpr uint32_t kRows = 3 * STANDARD_VECTOR_SIZE;
  constexpr auto kFlat = duckdb::VectorType::FLAT_VECTOR;
  constexpr auto kDictionary = duckdb::VectorType::DICTIONARY_VECTOR;
  for (const uint64_t distinct : {uint64_t{37}, uint64_t{3000}}) {
    SCOPED_TRACE(distinct);
    const Value value = [distinct](uint64_t g) -> std::optional<std::string> {
      return "status-" + std::to_string(g % distinct);
    };
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, kRows, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const auto& key : CacheKeys(r, *col)) {
      Db().GetObjectCache().Delete(key);
    }
    auto state = col->InitScan(r.Ctx());
    uint64_t pos = 0;
    const auto scan = [&](duckdb::idx_t count, duckdb::VectorType type) {
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      ASSERT_EQ(col->Scan(state, out, count), count);
      EXPECT_EQ(out.GetVectorType(), type) << "row " << pos;
      for (duckdb::idx_t i = 0; i < count; i += 7) {
        EXPECT_EQ(out.GetValue(i).ToString(), *value(pos + i))
          << "row " << pos + i;
      }
      pos += count;
    };
    const auto small = distinct < 100 ? kDictionary : kFlat;
    scan(20, kFlat);
    scan(100, small);
    scan(STANDARD_VECTOR_SIZE, kDictionary);
    scan(100, small);
    scan(1500, small);
  }
}

TEST_F(ColCodecsTest, ADictionaryVectorHoldsANullOnlyWhenItsSegmentHasNulls) {
  constexpr uint32_t kRows = 6 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kDistinct = 300;
  const auto text = [](uint64_t k) {
    return absl::StrCat("tenant-", k, "/item");
  };
  absl::flat_hash_set<std::string> held;
  for (uint64_t k = 0; k < kDistinct; ++k) {
    held.emplace(text(k));
  }
  for (const bool nulls : {false, true}) {
    const Value value = [&](uint64_t g) -> std::optional<std::string> {
      if (nulls && g % 13 == 0) {
        return std::nullopt;
      }
      return text((g * 7919) % kDistinct);
    };
    for (const auto codec :
         {COMPRESSION_DICT_FSST, COMPRESSION_COL_DICT_FSST_PLUS,
          COMPRESSION_COL_DICT_ONPAIR, COMPRESSION_COL_DICT_FSST12,
          COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD}) {
      SCOPED_TRACE(absl::StrCat(duckdb::CompressionTypeToString(codec),
                                nulls ? " with NULLs" : " without NULLs"));
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, {}, kRows, kRows, value);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (int pass = 0; pass < 3; ++pass) {
        auto state = col->InitScan(r.Ctx());
        for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
          duckdb::Vector out{duckdb::LogicalType::VARCHAR,
                             STANDARD_VECTOR_SIZE};
          ASSERT_EQ(col->Scan(state, out, STANDARD_VECTOR_SIZE),
                    duckdb::idx_t{STANDARD_VECTOR_SIZE});
          ASSERT_EQ(out.GetVectorType(), duckdb::VectorType::DICTIONARY_VECTOR);
          const auto& entries = duckdb::DictionaryVector::Child(out);
          EXPECT_EQ(duckdb::FlatVector::Validity(entries).CanHaveNull(), nulls)
            << "pass " << pass << " row " << pos;
          const auto entry_count =
            duckdb::DictionaryVector::DictionarySize(out).GetIndex();
          ASSERT_EQ(entry_count, kDistinct + 1);
          for (duckdb::idx_t e = 0; e < entry_count; ++e) {
            const auto entry = entries.GetValue(e);
            ASSERT_EQ(entry.IsNull(), nulls && e == 0) << "entry " << e;
            if (!entry.IsNull()) {
              EXPECT_TRUE(held.contains(entry.ToString())) << "entry " << e;
            }
          }
          for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; i += 97) {
            const auto expected = value(pos + i);
            const auto got = out.GetValue(i);
            ASSERT_EQ(got.IsNull(), !expected) << "row " << pos + i;
            if (expected) {
              EXPECT_EQ(got.ToString(), *expected) << "row " << pos + i;
            }
          }
        }
      }
    }
  }
}

TEST_F(ColCodecsTest, CachedDictionaryKeepsNoScanContext) {
  const auto& value = kLowCardinalityWithNulls;
  constexpr uint32_t kRows = 10 * STANDARD_VECTOR_SIZE;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, kRows, value);
  auto& cache = Db().GetObjectCache();
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  const auto keys = CacheKeys(r, *col);
  for (const auto& key : keys) {
    cache.Delete(key);
  }
  const auto certified = [](const duckdb::Vector& out) {
    const auto& payload =
      out.GetVectorType() == duckdb::VectorType::DICTIONARY_VECTOR
        ? duckdb::DictionaryVector::Child(out)
        : out;
    const auto& aux = payload.GetBufferRef()->GetAuxiliaryData();
    return aux && duckdb::ImmutableStrings::Certified(*aux);
  };
  const auto scan_all = [&] {
    auto ctx = std::make_shared<irs::ReadContext>(r);
    std::weak_ptr<irs::ReadContext> scanned = ctx;
    auto state = col->InitScan(std::move(ctx));
    size_t dictionaries = 0;
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      const auto take = std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, take);
      dictionaries +=
        out.GetVectorType() == duckdb::VectorType::DICTIONARY_VECTOR;
      EXPECT_TRUE(certified(out));
    }
    EXPECT_GT(dictionaries, 0u);
    return scanned;
  };
  EXPECT_TRUE(scan_all().expired());
  EXPECT_TRUE(scan_all().expired());
  for (const auto& key : keys) {
    EXPECT_NE(cache.Get<irs::codecs::DecodedDictionary>(key), nullptr) << key;
  }
  EXPECT_TRUE(scan_all().expired());
}

TEST_F(ColCodecsTest, FetchedStringsOutliveTheReader) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 11 == 0) {
      return std::nullopt;
    }
    return Pseudo(g % 3001, 40 + g % 23);
  };
  constexpr uint32_t kRows = 30000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, kRows, value);
  std::vector<uint32_t> rows;
  for (uint64_t g = 0; g < kRows; g += 3) {
    rows.push_back(g);
  }
  std::vector<std::unique_ptr<duckdb::Vector>> outs;
  {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    irs::ColumnReader::PointReader cursor{r, *col};
    for (size_t i = 0; i < rows.size(); i += STANDARD_VECTOR_SIZE) {
      const auto take = std::min<size_t>(rows.size() - i, STANDARD_VECTOR_SIZE);
      outs.push_back(std::make_unique<duckdb::Vector>(
        duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE));
      cursor.FetchRows(std::span<const uint32_t>{&rows[i], take}, 0,
                       *outs.back(), 0);
    }
    for (const auto& key : CacheKeys(r, *col)) {
      Db().GetObjectCache().Delete(key);
    }
  }
  for (size_t i = 0; i < rows.size(); i += STANDARD_VECTOR_SIZE) {
    const auto take = std::min<size_t>(rows.size() - i, STANDARD_VECTOR_SIZE);
    for (size_t k = 0; k < take; ++k) {
      ExpectRow(*outs[i / STANDARD_VECTOR_SIZE], k, rows[i + k], value);
    }
  }
}

TEST_F(ColCodecsTest, DecodedDictionaryIsCachedAcrossScans) {
  const auto& value = kLowCardinalityWithNulls;
  constexpr uint64_t kRows = 20000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, 8192, value);
  auto& cache = Db().GetObjectCache();
  EXPECT_EQ(cache.GetMaxMemory(),
            duckdb::ObjectCache::DefaultMaxMemory(
              duckdb::DBConfig::GetConfig(Db()).options.maximum_memory));
  std::vector<std::string> keys;
  const auto cached = [&](const std::string& key) {
    return cache.Get<irs::codecs::DecodedDictionary>(key) != nullptr;
  };
  const auto scan_all = [&](irs::SegmentReader& r,
                            const irs::ColumnReader& col) {
    auto state = col.InitScan(r.Ctx());
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take = std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      col.Scan(state, out, take);
      out.Flatten();
      for (duckdb::idx_t k = 0; k < take; ++k) {
        ExpectRow(out, k, pos + k, value);
      }
      pos += take;
    }
  };
  {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    ASSERT_GT(col->DataBlocks().size(), 1u);
    keys = CacheKeys(r, *col);
    for (const auto& key : keys) {
      EXPECT_FALSE(cached(key));
    }
    scan_all(r, *col);
    for (const auto& key : keys) {
      EXPECT_FALSE(cached(key)) << key;
    }
    scan_all(r, *col);
    for (const auto& key : keys) {
      EXPECT_TRUE(cached(key)) << key;
    }
    scan_all(r, *col);
    {
      auto state = col->InitScan(r.Ctx());
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, STANDARD_VECTOR_SIZE);
      for (const auto& key : keys) {
        cache.Delete(key);
      }
      irs::SegmentReader other = irs::tests::OpenColReader(dir, kSeg);
      scan_all(other, *other.Column(kField));
      out.Flatten();
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        ExpectRow(out, k, k, value);
      }
      uint64_t pos = STANDARD_VECTOR_SIZE;
      while (pos < kRows) {
        const auto take = std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector next{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        col->Scan(state, next, take);
        next.Flatten();
        for (duckdb::idx_t k = 0; k < take; ++k) {
          ExpectRow(next, k, pos + k, value);
        }
        pos += take;
      }
    }
    {
      std::vector<uint64_t> picked;
      for (uint64_t g = 3; g < kRows; g += 41) {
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
    scan_all(r, *col);
    for (const auto& key : keys) {
      EXPECT_TRUE(cached(key)) << key;
    }
  }
  irs::SegmentReader reopened = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = reopened.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->DataBlocks().size(), keys.size());
  scan_all(reopened, *col);
}

TEST_F(ColCodecsTest, ScanAdoptsTheDictionaryCachedAfterItOpenedTheBlock) {
  const auto& value = kLowCardinalityWithNulls;
  constexpr uint64_t kRows = 20000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, 8192, value);
  auto& cache = Db().GetObjectCache();
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  const auto key = CacheKeys(r, *col).front();
  const auto scan = [&](irs::ColumnReader::ScanState& state, uint64_t pos,
                        duckdb::idx_t count, duckdb::Vector& out) {
    col->Scan(state, out, count);
    duckdb::Vector flat{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    flat.Reference(out);
    flat.Flatten();
    for (duckdb::idx_t k = 0; k < count; ++k) {
      ExpectRow(flat, k, pos + k, value);
    }
  };
  {
    auto first = col->InitScan(r.Ctx());
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    scan(first, 0, STANDARD_VECTOR_SIZE, out);
  }
  auto late = col->InitScan(r.Ctx());
  {
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    scan(late, 0, 1, out);
  }
  ASSERT_EQ(cache.Get<irs::codecs::DecodedDictionary>(key), nullptr);
  {
    auto second = col->InitScan(r.Ctx());
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    scan(second, 0, STANDARD_VECTOR_SIZE, out);
  }
  const auto cached = cache.Get<irs::codecs::DecodedDictionary>(key);
  ASSERT_NE(cached, nullptr);
  duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
  scan(late, 1, STANDARD_VECTOR_SIZE, out);
  ASSERT_EQ(out.GetVectorType(), duckdb::VectorType::DICTIONARY_VECTOR);
  EXPECT_EQ(
    duckdb::FlatVector::GetData<duckdb::string_t>(
      duckdb::DictionaryVector::Child(out)),
    duckdb::FlatVector::GetData<duckdb::string_t>(cached->Dictionary()->data));
}

TEST_F(ColCodecsTest, DictionaryCompletedByPartialScansIsCached) {
  const auto& value = kLowCardinalityWithNulls;
  constexpr uint64_t kRows = 20000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_FSST, {}, kRows, 8192, value);
  auto& cache = Db().GetObjectCache();
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().size(), 1u);
  const auto keys = CacheKeys(r, *col);
  const auto cached = [&](const std::string& key) {
    return cache.Get<irs::codecs::DecodedDictionary>(key) != nullptr;
  };
  const auto scan_partial = [&] {
    auto state = col->InitScan(r.Ctx());
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take = std::min<uint64_t>(kRows - pos, 700);
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      duckdb::FlatVector::ValidityMutable(out).Reset(STANDARD_VECTOR_SIZE);
      col->ScanCount(state, out, take, 0);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        ExpectRow(out, k, pos + k, value);
      }
      pos += take;
    }
  };
  scan_partial();
  for (const auto& key : keys) {
    EXPECT_FALSE(cached(key)) << key;
  }
  scan_partial();
  for (const auto& key : keys) {
    EXPECT_TRUE(cached(key)) << key;
  }
}

TEST_F(ColCodecsTest, GatherFilterReleasesPassedSegments) {
  const auto& value = kLowCardinalityWithNulls;
  constexpr uint64_t kRows = 40000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, 4096, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().size(), 4u);
  auto expr = std::make_unique<duckdb::BoundOperatorExpression>(
    duckdb::ExpressionType::OPERATOR_IS_NOT_NULL, duckdb::LogicalType::BOOLEAN);
  expr->GetChildrenMutable().push_back(
    std::make_unique<duckdb::BoundReferenceExpression>(
      duckdb::LogicalType::VARCHAR, 0));
  const duckdb::ExpressionFilter filter{std::move(expr)};
  duckdb::Connection con{_db};
  auto filter_state =
    duckdb::TableFilterState::Initialize(*con.context, filter);
  auto state = col->InitScan(r.Ctx());
  uint64_t kept = 0;
  for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
    const auto span = std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i < span; ++i) {
      sel.set_index(i, i);
    }
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    kept += col->GatherFilter(state, anchor, span, sel, span, filter,
                              *filter_state, irs::NullCheckKind::None, out);
    EXPECT_LE(state.segments.size(), 2u) << "window at row " << anchor;
    EXPECT_LE(state.st.previous_states.size(), 1u)
      << "window at row " << anchor;
  }
  uint64_t expected = 0;
  for (uint64_t g = 0; g < kRows; ++g) {
    expected += value(g).has_value() ? 1 : 0;
  }
  EXPECT_EQ(kept, expected);
}

TEST_F(ColCodecsTest, AFrameDictionaryIsSortedWhenThatMakesItSmaller) {
  const Value clustered = [](uint64_t g) -> std::optional<std::string> {
    return Clustered(Scattered(g, 4000));
  };
  const Value repeating = [](uint64_t g) -> std::optional<std::string> {
    return absl::StrCat("tenant-", (g * 7919) % 3000, "/item");
  };
  const Value few = [](uint64_t g) -> std::optional<std::string> {
    return absl::StrCat("status-", (g * 7919) % 40);
  };
  const Value ids = [](uint64_t g) -> std::optional<std::string> {
    return Pseudo(Scattered(g, 3000), 32);
  };
  constexpr uint64_t kRows = 30000;
  for (const auto codec : {COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD}) {
    for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
      SCOPED_TRACE(
        absl::StrCat(duckdb::CompressionTypeToString(codec),
                     tier == irs::WriteTier::Merge ? " merge" : " flush"));
      for (const auto& [value, sorted] :
           {std::pair<const Value&, std::string_view>{clustered, "true"},
            std::pair<const Value&, std::string_view>{repeating, "false"},
            std::pair<const Value&, std::string_view>{few, "false"},
            std::pair<const Value&, std::string_view>{ids, "false"}}) {
        tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
        Write(dir, codec, {.tier = tier}, kRows, kRows, value);
        Verify(dir, codec, kRows, value);
        const auto flags = SegmentInfo(dir, "sorted");
        ASSERT_FALSE(flags.empty());
        EXPECT_TRUE(absl::c_all_of(
          flags, [&](const std::string& flag) { return flag == sorted; }))
          << ::testing::PrintToString(flags);
      }
    }
  }
}

TEST_F(ColCodecsTest, ARowGroupOfOneTextValueIsStoredConstantUnderAnyCodec) {
  constexpr uint32_t kRowGroup = 4096;
  constexpr uint64_t kRows = 3 * kRowGroup;
  const std::string texts[] = {"", "ok", std::string(40, 'x') + "/tail"};
  for (const auto& text : texts) {
    SCOPED_TRACE(text.size());
    const Value value = [&](uint64_t) -> std::optional<std::string> {
      return text;
    };
    for (const auto codec : {COMPRESSION_AUTO, COMPRESSION_DICT_FSST,
                             COMPRESSION_DICT_LZ4, COMPRESSION_LZ4}) {
      SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
      for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
        tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
        Write(dir, codec, {.tier = tier}, kRows, kRowGroup, value);
        {
          irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
          const auto* col = r.Column(kField);
          ASSERT_NE(col, nullptr);
          ASSERT_EQ(col->DataBlocks().size(), kRows / kRowGroup);
          for (const auto& block : col->DataBlocks()) {
            EXPECT_EQ(block.codec->type, COMPRESSION_CONSTANT);
            EXPECT_EQ(block.byte_size, text.size());
          }
        }
        Verify(dir, codec, kRows, value);
      }
    }
  }
}

TEST_F(ColCodecsTest, ARowGroupOfTextNullsIsStoredConstantWithoutValidity) {
  constexpr uint32_t kRowGroup = 4096;
  constexpr uint64_t kRows = 4 * kRowGroup;
  const Value every_null = [](uint64_t) -> std::optional<std::string> {
    return std::nullopt;
  };
  const Value between_text = [](uint64_t g) -> std::optional<std::string> {
    if (g / kRowGroup % 2 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("value-", g % 50);
  };
  for (const auto codec : {COMPRESSION_AUTO, COMPRESSION_DICT_FSST,
                           COMPRESSION_DICT_LZ4, COMPRESSION_LZ4}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
      for (const auto* value : {&every_null, &between_text}) {
        tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
        Write(dir, codec, {.tier = tier}, kRows, kRowGroup, *value);
        {
          irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
          const auto* col = r.Column(kField);
          ASSERT_NE(col, nullptr);
          EXPECT_FALSE(col->HasValidity());
          uint64_t row = 0;
          for (const auto& block : col->DataBlocks()) {
            if ((*value)(row)) {
              EXPECT_NE(block.codec->type, COMPRESSION_CONSTANT);
            } else {
              EXPECT_EQ(block.codec->type, COMPRESSION_CONSTANT);
              EXPECT_EQ(block.byte_size, 0U);
            }
            row += block.tuple_count;
          }
          EXPECT_EQ(row, kRows);
        }
        Verify(dir, codec, kRows, *value);
      }
    }
  }
}

TEST_F(ColCodecsTest, ACompactionCopiesConstantRowGroupsUnderANamedCodec) {
  constexpr uint32_t kRowGroup = 4096;
  constexpr uint64_t kRows = 3 * kRowGroup;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return g / kRowGroup == 1 ? absl::StrCat("value-", g % 50)
                              : "the row groups around hold this value";
  };
  for (const auto codec : {COMPRESSION_DICT_LZ4, COMPRESSION_FSST}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, kRowGroup, value);
    irs::SegmentReader src = irs::tests::OpenColReader(dir, kSeg);
    const auto* source = src.Column(kField);
    ASSERT_NE(source, nullptr);
    const auto blocks = source->DataBlocks();
    ASSERT_GE(blocks.size(), 3U);
    EXPECT_EQ(blocks.front().codec->type, COMPRESSION_CONSTANT);
    EXPECT_EQ(blocks[1].codec->type, codec);
    EXPECT_EQ(blocks.back().codec->type, COMPRESSION_CONSTANT);
    {
      irs::ColWriter w{Db(), dir.Tracker("copy")};
      auto& cw =
        w.OpenColumn(kField, duckdb::LogicalType::VARCHAR,
                     {.row_group_size = kRowGroup, .compression = codec});
      irs::ColumnSource from{*source, src.Ctx()};
      ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
      ASSERT_TRUE(w.Commit(0));
      dir.Seal("copy", *w.TakeReader());
    }
    irs::SegmentReader dst = irs::tests::OpenColReader(dir, "copy");
    const auto* copied = dst.Column(kField);
    ASSERT_NE(copied, nullptr);
    ASSERT_EQ(copied->RowCount(), kRows);
    const auto copied_blocks = copied->DataBlocks();
    ASSERT_EQ(copied_blocks.size(), blocks.size());
    for (size_t i = 0; i < blocks.size(); ++i) {
      EXPECT_EQ(copied_blocks[i].codec->type, blocks[i].codec->type);
      EXPECT_EQ(copied_blocks[i].byte_size, blocks[i].byte_size);
    }
    auto state = copied->InitScan(dst.Ctx());
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      copied->Scan(state, out, STANDARD_VECTOR_SIZE);
      out.Flatten();
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        ExpectRow(out, k, pos + k, value);
      }
    }
  }
}

TEST_F(ColCodecsTest, ARowGroupWithANullOrASecondTextValueIsNotConstant) {
  constexpr uint32_t kRowGroup = 4096;
  const Value with_null = [](uint64_t g) -> std::optional<std::string> {
    if (g == 100) {
      return std::nullopt;
    }
    return "same";
  };
  const Value with_other = [](uint64_t g) -> std::optional<std::string> {
    return g == 4000 ? "other" : "same";
  };
  const Value null_first = [](uint64_t g) -> std::optional<std::string> {
    if (g % kRowGroup == 0) {
      return std::nullopt;
    }
    return "same";
  };
  for (const auto& value : {with_null, with_other, null_first}) {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_AUTO, {}, kRowGroup, kRowGroup, value);
    {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const auto& block : col->DataBlocks()) {
        EXPECT_NE(block.codec->type, COMPRESSION_CONSTANT);
      }
    }
    Verify(dir, COMPRESSION_AUTO, kRowGroup, value);
  }
  const Value then_varied = [](uint64_t g) -> std::optional<std::string> {
    return g < 2 * kRowGroup ? "the first two row groups hold this value"
                             : absl::StrCat("value-", g % 50);
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_AUTO, {}, 4 * kRowGroup, kRowGroup, then_varied);
  {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    const auto blocks = col->DataBlocks();
    ASSERT_GE(blocks.size(), 4U);
    EXPECT_EQ(blocks[0].codec->type, COMPRESSION_CONSTANT);
    EXPECT_EQ(blocks[1].codec->type, COMPRESSION_CONSTANT);
    EXPECT_NE(blocks[2].codec->type, COMPRESSION_CONSTANT);
  }
  Verify(dir, COMPRESSION_AUTO, 4 * kRowGroup, then_varied);
}

TEST_F(ColCodecsTest, ADictionarySegmentEndsOnAVectorBoundary) {
  constexpr uint32_t kRowGroup = 75 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 2 * kRowGroup;
  const Value repeating = [](uint64_t g) -> std::optional<std::string> {
    return Pseudo(Scattered(g, 500), 24);
  };
  const Value long_pairs = [](uint64_t g) -> std::optional<std::string> {
    return Pseudo(g / 2, 600);
  };
  const irs::ColCodecParams params{.segment_target = 64 * 1024};
  for (const auto codec :
       {COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD, COMPRESSION_DICT_FSST,
        COMPRESSION_COL_DICT_FSST_PLUS, COMPRESSION_COL_DICT_ONPAIR,
        COMPRESSION_COL_DICT_FSST12}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    {
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, params, kRows, kRowGroup, repeating);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      ASSERT_GT(col->DataBlocks().size(), 2 * kRows / kRowGroup);
      uint64_t row = 0;
      for (const auto& block : col->DataBlocks()) {
        row += block.tuple_count;
        EXPECT_EQ(row % STANDARD_VECTOR_SIZE, 0U) << row;
      }
      Verify(dir, codec, kRows, repeating);
    }
    {
      constexpr uint64_t kLongRows = 6 * STANDARD_VECTOR_SIZE;
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, params, kLongRows, kLongRows, long_pairs);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const auto& block : col->DataBlocks()) {
        EXPECT_LT(block.tuple_count, STANDARD_VECTOR_SIZE);
      }
      Verify(dir, codec, kLongRows, long_pairs);
    }
  }
}

TEST_F(ColCodecsTest, AutoMeasuresTheSortedOrderOfAnLz4Dictionary) {
  constexpr uint64_t kRows = 30000;
  duckdb::DBConfig::GetConfig(Db()).SetDisabledCompressionMethods(
    {duckdb::CompressionType::COMPRESSION_FSST,
     duckdb::CompressionType::COMPRESSION_DICT_FSST});
  const auto sorted = [&](const Value& value, irs::WriteTier tier) {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_AUTO, {.tier = tier}, kRows, kRows, value);
    {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      EXPECT_NE(col, nullptr);
      if (!col) {
        return false;
      }
      for (const auto& block : col->DataBlocks()) {
        EXPECT_EQ(block.codec->type, COMPRESSION_DICT_LZ4)
          << duckdb::CompressionTypeToString(block.codec->type);
      }
    }
    const auto orders = SegmentInfo(dir, "sorted");
    return !orders.empty() && absl::c_all_of(orders, [](const std::string& s) {
      return s == "true";
    });
  };
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    SCOPED_TRACE(tier == irs::WriteTier::Merge ? "merge" : "flush");
    EXPECT_TRUE(sorted(
      [](uint64_t g) -> std::optional<std::string> {
        return Clustered(Scattered(g, 4000));
      },
      tier));
    EXPECT_FALSE(sorted(
      [](uint64_t g) -> std::optional<std::string> {
        return absl::StrCat("tenant-", (g * 7919) % 3000, "/item");
      },
      tier));
  }
}

TEST_F(ColCodecsTest, DictionaryFiltersMatchTheValues) {
  struct Case {
    Value value;
    std::vector<std::string> keys;
  };
  const Case cases[] = {
    {[](uint64_t g) -> std::optional<std::string> {
       if (g % 13 == 0) {
         return std::nullopt;
       }
       char buf[48];
       std::snprintf(buf, sizeof buf, "tenant-%05llu/item",
                     static_cast<unsigned long long>((g * 7919) % 3000));
       return std::string{buf};
     },
     {"tenant-00000/item", "tenant-01499/item", "tenant-01499/itex",
      "tenant-02999/item", "a", "z"}},
    {[](uint64_t g) -> std::optional<std::string> {
       if (g % 13 == 0) {
         return std::nullopt;
       }
       const auto k = (g * 7919) % 600;
       std::string nested(k % 40, 'a');
       nested.append(k % 3, '\0');
       if (k % 5 == 0) {
         nested.append("tail-").append(std::to_string(k % 7));
       }
       return nested;
     },
     {"", "a", std::string(8, 'a'), std::string(9, 'a'),
      std::string(16, 'a') + std::string(1, '\0'),
      std::string(8, 'a') + std::string(2, '\0'), "aaaaaaaatail-3", "b"}},
    {[](uint64_t g) -> std::optional<std::string> {
       if (g % 13 == 0) {
         return std::nullopt;
       }
       return absl::StrCat("status-", (g * 7919) % 40);
     },
     {"status-0", "status-17", "status-39", "status-4", "status-40", "", "z"}},
    {[](uint64_t g) -> std::optional<std::string> {
       if (g % 13 == 0) {
         return std::nullopt;
       }
       return Clustered(Scattered(g, 4000));
     },
     {Clustered(0), Clustered(1), Clustered(2001), Clustered(3999),
      Clustered(0) + "x", Pseudo(7, 200), "", "~"}},
  };
  constexpr uint64_t kRows = 30000;
  for (const auto& [value, keys] : cases) {
    for (const auto codec :
         {COMPRESSION_DICT_FSST, COMPRESSION_COL_DICT_FSST_PLUS,
          COMPRESSION_COL_DICT_ONPAIR, COMPRESSION_COL_DICT_FSST12,
          COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD}) {
      SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, {}, kRows, 8192, value);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      duckdb::Connection con{_db};
      using Cmp = duckdb::ExpressionType;
      const auto holds = [](Cmp cmp, std::string_view v, std::string_view key) {
        switch (cmp) {
          case Cmp::COMPARE_EQUAL:
            return v == key;
          case Cmp::COMPARE_NOTEQUAL:
            return v != key;
          case Cmp::COMPARE_LESSTHAN:
            return v < key;
          case Cmp::COMPARE_LESSTHANOREQUALTO:
            return v <= key;
          case Cmp::COMPARE_GREATERTHAN:
            return v > key;
          default:
            return v >= key;
        }
      };
      for (const std::string& key : keys) {
        for (const auto cmp :
             {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
              Cmp::COMPARE_LESSTHANOREQUALTO, Cmp::COMPARE_GREATERTHAN,
              Cmp::COMPARE_GREATERTHANOREQUALTO}) {
          const duckdb::ExpressionFilter filter{
            duckdb::BoundComparisonExpression::Create(
              cmp,
              std::make_unique<duckdb::BoundReferenceExpression>(
                duckdb::LogicalType::VARCHAR, 0),
              std::make_unique<duckdb::BoundConstantExpression>(
                duckdb::Value{key}))};
          auto filter_state =
            duckdb::TableFilterState::Initialize(*con.context, filter);
          auto state = col->InitScan(r.Ctx());
          for (uint64_t anchor = 0; anchor < kRows;
               anchor += STANDARD_VECTOR_SIZE) {
            const auto span =
              std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
            duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
            for (duckdb::idx_t i = 0; i < span; ++i) {
              sel.set_index(i, i);
            }
            duckdb::Vector out{duckdb::LogicalType::VARCHAR,
                               STANDARD_VECTOR_SIZE};
            const auto kept =
              col->GatherFilter(state, anchor, span, sel, span, filter,
                                *filter_state, irs::NullCheckKind::None, out);
            duckdb::idx_t next = 0;
            for (duckdb::idx_t i = 0; i < span; ++i) {
              const auto v = value(anchor + i);
              const bool expected = v && holds(cmp, *v, key);
              const bool got = next < kept && sel.get_index(next) == i;
              next += got ? 1 : 0;
              ASSERT_EQ(got, expected) << "row " << anchor + i << " key " << key
                                       << " cmp " << magic_enum::enum_name(cmp);
            }
          }
        }
      }
    }
  }
}

constexpr uint64_t kOutputRows = 30000;
constexpr uint64_t kOutputRowGroup = 8192;

std::vector<Value> OutputValues() {
  constexpr uint64_t kRowGroup = kOutputRowGroup;
  return {
    [](uint64_t g) -> std::optional<std::string> {
      if (g % 13 == 0) {
        return std::nullopt;
      }
      if (g % 7 == 0) {
        return std::string{};
      }
      const auto k = (g * 7919) % 900;
      auto v = absl::StrCat(k % 3 == 0 ? "значение-" : "value-", k);
      v.append(k % 23, 'x');
      if (k % 5 == 0) {
        v.append("ü");
      }
      return v;
    },
    [](uint64_t g) -> std::optional<std::string> {
      if (g % 13 == 0) {
        return std::nullopt;
      }
      const auto k = (g * 7919) % 700;
      return absl::StrCat("ascii-", k, std::string(k % 19, 'y'));
    },
    [](uint64_t g) -> std::optional<std::string> {
      if (g % 11 == 0) {
        return std::nullopt;
      }
      auto v = absl::StrCat(g % 4 == 0 ? "ключ-" : "key-", g);
      v.append(g % 17, 'z');
      return v;
    },
    [](uint64_t g) -> std::optional<std::string> {
      if (g / kRowGroup == 1) {
        return "одно значение на всю группу";
      }
      if (g / kRowGroup == 2) {
        return std::nullopt;
      }
      return absl::StrCat("v", g % 300, std::string(g % 5, 'w'));
    },
    [](uint64_t g) -> std::optional<std::string> {
      if (g % 9 == 0) {
        return std::string{};
      }
      std::string v;
      for (uint64_t i = 0; i < (g % 5 == 0 ? 120 : 3); ++i) {
        absl::StrAppend(&v, (g * 31 + i * 7919) % 100003, ",");
      }
      if (g % 61 == 0) {
        v.push_back('\x01');
      }
      return v;
    },
  };
}

struct BoundFilter {
  const duckdb::TableFilter& Input(const duckdb::TableFilter& filter) const {
    return split.filter ? *split.filter : filter;
  }
  duckdb::TableFilterState& InputState() const {
    return split_state ? *split_state : *state;
  }

  irs::ScanFilter split;
  std::unique_ptr<duckdb::TableFilterState> state;
  std::unique_ptr<duckdb::TableFilterState> split_state;
};

BoundFilter BindFilter(duckdb::ClientContext& context,
                       const irs::ColumnReader& col,
                       irs::ColumnReader::ScanState& scan,
                       irs::ScanColumn output,
                       const duckdb::TableFilter& filter) {
  BoundFilter bound{
    .split = irs::ScanFilter::Of(*filter.Cast<duckdb::ExpressionFilter>().expr),
    .state = duckdb::TableFilterState::Initialize(context, filter),
  };
  if (bound.split.filter) {
    bound.split_state =
      duckdb::TableFilterState::Initialize(context, *bound.split.filter);
  }
  col.SetOutput(scan, std::move(output),
                bound.split.filter ? bound.split.input
                                   : irs::ScanColumn::Values(col.Type()));
  return bound;
}

TEST_F(ColCodecsTest, OutputsMatchTheValues) {
  constexpr uint64_t kRows = kOutputRows;
  constexpr uint64_t kRowGroup = kOutputRowGroup;
  const auto values = OutputValues();
  const auto named = [](const duckdb::ScalarFunctionSet& set) {
    auto fn = *set.GetFunctionByOffset(0);
    fn.SetName(set.name);
    return fn;
  };
  const auto length_fn = named(duckdb::LengthFun::GetFunctions());
  const auto octet_fn = named(duckdb::OctetLengthFun::GetFunctions());
  const auto call = [](const auto& fn) {
    std::vector<std::unique_ptr<duckdb::Expression>> children;
    children.push_back(std::make_unique<duckdb::BoundReferenceExpression>(
      duckdb::LogicalType::VARCHAR, 0));
    return std::make_unique<duckdb::BoundFunctionExpression>(
      duckdb::BoundScalarFunction(fn), std::move(children), nullptr);
  };
  using Cmp = duckdb::ExpressionType;
  const auto holds = [](Cmp cmp, int64_t v, int64_t c) {
    switch (cmp) {
      case Cmp::COMPARE_EQUAL:
        return v == c;
      case Cmp::COMPARE_NOTEQUAL:
        return v != c;
      case Cmp::COMPARE_LESSTHAN:
        return v < c;
      case Cmp::COMPARE_LESSTHANOREQUALTO:
        return v <= c;
      case Cmp::COMPARE_GREATERTHAN:
        return v > c;
      default:
        return v >= c;
    }
  };
  const auto expected_of = [](irs::ColumnOutput output, const std::string& v) {
    return output == irs::ColumnOutput::OctetLength
             ? static_cast<int64_t>(v.size())
             : static_cast<int64_t>(
                 duckdb::Utf8CharacterCount(v.data(), v.size()));
  };
  const auto expect_row = [&](const duckdb::Vector& out, duckdb::idx_t count,
                              duckdb::idx_t at, irs::ColumnOutput length,
                              const std::optional<std::string>& v,
                              uint64_t row) {
    duckdb::UnifiedVectorFormat format;
    out.ToUnifiedFormat(format);
    const auto idx = format.sel->get_index(at);
    ASSERT_EQ(format.validity.RowIsValid(idx), static_cast<bool>(v))
      << "row " << row;
    if (v) {
      ASSERT_EQ(duckdb::UnifiedVectorFormat::GetData<int64_t>(format)[idx],
                expected_of(length, *v))
        << "row " << row;
    }
  };
  const auto selected = [](duckdb::SelectionVector& sel, duckdb::idx_t span,
                           duckdb::idx_t stride, bool on = true) {
    duckdb::idx_t count = 0;
    for (duckdb::idx_t i = 0; i < span; ++i) {
      if ((i % stride == 0) == on) {
        sel.set_index(count++, i);
      }
    }
    return count;
  };
  for (const auto& value : values) {
    for (const auto codec :
         {COMPRESSION_DICT_FSST, COMPRESSION_COL_DICT_FSST_PLUS,
          COMPRESSION_COL_DICT_ONPAIR, COMPRESSION_COL_DICT_FSST12,
          COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD, COMPRESSION_FSST,
          COMPRESSION_COL_FSST_PLUS, COMPRESSION_COL_ONPAIR,
          COMPRESSION_COL_FSST12, COMPRESSION_LZ4, COMPRESSION_ZSTD,
          COMPRESSION_UNCOMPRESSED}) {
      SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, {}, kRows, kRowGroup, value);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      duckdb::Connection con{_db};
      for (const auto& fn : {length_fn, octet_fn}) {
        const auto length = irs::ScanColumn::Of(*call(fn)).Output();
        ASSERT_TRUE(irs::ScanColumn::IsLength(length));
        SCOPED_TRACE(static_cast<int>(length));
        for (const auto [stride, on] : {std::pair<duckdb::idx_t, bool>{1, true},
                                        {3, true},
                                        {7, true},
                                        {7, false},
                                        {97, true}}) {
          SCOPED_TRACE(absl::StrCat("stride ", stride, on ? " on" : " off"));
          auto state = col->InitScan(r.Ctx());
          col->SetOutput(state,
                         irs::ScanColumn{length, duckdb::LogicalType::BIGINT});
          for (uint64_t anchor = 0; anchor < kRows;
               anchor += STANDARD_VECTOR_SIZE) {
            const auto span =
              std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
            duckdb::Vector out{duckdb::LogicalType::BIGINT,
                               STANDARD_VECTOR_SIZE};
            if (stride == 1) {
              col->Scan(state, out, span);
              for (duckdb::idx_t i = 0; i < span; ++i) {
                expect_row(out, span, i, length, value(anchor + i), anchor + i);
              }
              continue;
            }
            duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
            const auto hits = selected(sel, span, stride, on);
            col->GatherDense(state, anchor, sel, hits, span, out);
            for (duckdb::idx_t k = 0; k < hits; ++k) {
              const auto row = anchor + sel.get_index(k);
              expect_row(out, hits, k, length, value(row), row);
            }
          }
        }
        {
          irs::ColumnReader::PointReader point{
            r, *col, false,
            irs::ScanColumn{length, duckdb::LogicalType::BIGINT}};
          duckdb::Vector one{duckdb::LogicalType::BIGINT, 1};
          for (uint64_t g = 0; g < kRows; g += 101) {
            duckdb::FlatVector::ValidityMutable(one).Reset();
            EXPECT_EQ(point.FetchRow(g, one, 0), static_cast<bool>(value(g)))
              << "row " << g;
            expect_row(one, 1, 0, length, value(g), g);
          }
        }
        const auto check_filter = [&](const duckdb::ExpressionFilter& filter,
                                      auto&& expected, irs::ColumnOutput output,
                                      duckdb::idx_t stride) {
          SCOPED_TRACE(static_cast<int>(output));
          const bool lengths = irs::ScanColumn::IsLength(output);
          const auto type = lengths || output == irs::ColumnOutput::FilterOnly
                              ? duckdb::LogicalType::BIGINT
                              : duckdb::LogicalType::VARCHAR;
          auto state = col->InitScan(r.Ctx());
          const auto bound = BindFilter(*con.context, *col, state,
                                        output == irs::ColumnOutput::FilterOnly
                                          ? irs::ScanColumn::FilterOnly()
                                          : irs::ScanColumn{output, type},
                                        filter);
          for (uint64_t anchor = 0; anchor < kRows;
               anchor += STANDARD_VECTOR_SIZE) {
            const auto span =
              std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
            duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
            const auto offered = selected(sel, span, stride);
            duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
            const auto kept = col->GatherFilter(
              state, anchor, span, sel, offered, bound.Input(filter),
              bound.InputState(), irs::NullCheckKind::None, out);
            duckdb::idx_t next = 0;
            for (duckdb::idx_t i = 0; i < span; i += stride) {
              const auto v = value(anchor + i);
              const bool got = next < kept && sel.get_index(next) == i;
              ASSERT_EQ(got, expected(v)) << "row " << anchor + i;
              if (got && lengths) {
                expect_row(out, span, i, output, v, anchor + i);
              }
              next += got ? 1 : 0;
            }
            ASSERT_EQ(next, kept);
          }
        };
        const irs::ColumnOutput outputs[] = {
          irs::ColumnOutput::Values, irs::ColumnOutput::FilterOnly, length};
        for (const int64_t constant : {0, 1, 9, 12, 20}) {
          for (const auto cmp :
               {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL,
                Cmp::COMPARE_LESSTHAN, Cmp::COMPARE_LESSTHANOREQUALTO,
                Cmp::COMPARE_GREATERTHAN, Cmp::COMPARE_GREATERTHANOREQUALTO}) {
            SCOPED_TRACE(
              absl::StrCat(magic_enum::enum_name(cmp), " ", constant));
            const duckdb::ExpressionFilter filter{
              duckdb::BoundComparisonExpression::Create(
                cmp, call(fn),
                std::make_unique<duckdb::BoundConstantExpression>(
                  duckdb::Value::BIGINT(constant)))};
            const auto expected = [&](const std::optional<std::string>& v) {
              return v && holds(cmp, expected_of(length, *v), constant);
            };
            for (const duckdb::idx_t stride : {1, 8}) {
              for (const auto output : outputs) {
                check_filter(filter, expected, output, stride);
              }
            }
          }
        }
        const duckdb::ExpressionFilter not_empty{
          duckdb::BoundComparisonExpression::Create(
            Cmp::COMPARE_NOTEQUAL,
            std::make_unique<duckdb::BoundReferenceExpression>(
              duckdb::LogicalType::VARCHAR, 0),
            std::make_unique<duckdb::BoundConstantExpression>(
              duckdb::Value{""}))};
        for (const duckdb::idx_t stride : {1, 8}) {
          for (const auto output : outputs) {
            check_filter(
              not_empty,
              [](const std::optional<std::string>& v) {
                return v && !v->empty();
              },
              output, stride);
          }
        }
      }
    }
  }
}

TEST_F(ColCodecsTest, LengthFiltersSkipBlocksOfNullsWithoutLengthStatistics) {
  duckdb::Connection con{_db};
  auto nulls = duckdb::StringStats::CreateUnknown(duckdb::LogicalType::VARCHAR);
  nulls.Set(duckdb::StatsInfo::CANNOT_HAVE_VALID_VALUES);
  const duckdb::ScalarFunctionSet sets[] = {
    duckdb::OctetLengthFun::GetFunctions(), duckdb::LengthFun::GetFunctions()};
  for (size_t i = 0; i < std::size(sets); ++i) {
    SCOPED_TRACE(i);
    auto set = sets[i];
    auto fn =
      *set.GetFunctionByArguments(*con.context, {duckdb::LogicalType::VARCHAR});
    fn.SetName(set.name);
    std::vector<std::unique_ptr<duckdb::Expression>> children;
    children.push_back(std::make_unique<duckdb::BoundReferenceExpression>(
      duckdb::LogicalType::VARCHAR, 0));
    const duckdb::ExpressionFilter filter{
      duckdb::BoundComparisonExpression::Create(
        duckdb::ExpressionType::COMPARE_GREATERTHAN,
        std::make_unique<duckdb::BoundFunctionExpression>(
          duckdb::BoundScalarFunction(fn), std::move(children), nullptr),
        std::make_unique<duckdb::BoundConstantExpression>(
          duckdb::Value::BIGINT(0)))};
    const auto state =
      duckdb::TableFilterState::Initialize(*con.context, filter);
    EXPECT_EQ(filter.CheckStatistics(nulls, *state),
              duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE);
  }
}

TEST_F(ColCodecsTest, SubstringsMatchTheValues) {
  using Cmp = duckdb::ExpressionType;
  const auto values = OutputValues();
  duckdb::Vector oracle{duckdb::LogicalType::VARCHAR, 1};
  const auto expected_of = [&](const std::string& v, irs::OutputArgs args) {
    const auto slice = duckdb::SubstringUnicode(
      oracle, duckdb::string_t{v.data(), static_cast<uint32_t>(v.size())},
      int64_t{args.skip} + 1, args.take);
    return std::string{slice.GetData(), slice.GetSize()};
  };
  const auto expect_row = [&](const duckdb::Vector& out, duckdb::idx_t count,
                              duckdb::idx_t at, irs::OutputArgs args,
                              const std::optional<std::string>& v,
                              uint64_t row) {
    duckdb::UnifiedVectorFormat format;
    out.ToUnifiedFormat(format);
    const auto idx = format.sel->get_index(at);
    ASSERT_EQ(format.validity.RowIsValid(idx), static_cast<bool>(v))
      << "row " << row;
    if (v) {
      const auto got =
        duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format)[idx];
      ASSERT_EQ(got.GetString(), expected_of(*v, args)) << "row " << row;
    }
  };
  const auto selected = [](duckdb::SelectionVector& sel, duckdb::idx_t span,
                           duckdb::idx_t stride, bool on) {
    duckdb::idx_t count = 0;
    for (duckdb::idx_t i = 0; i < span; ++i) {
      if ((i % stride == 0) == on) {
        sel.set_index(count++, i);
      }
    }
    return count;
  };
  const irs::OutputArgs slices[] = {
    {.skip = 0, .take = 0},  {.skip = 0, .take = 1},  {.skip = 0, .take = 8},
    {.skip = 3, .take = 14}, {.skip = 7, .take = 40}, {.skip = 60, .take = 3},
  };
  for (const auto& value : values) {
    for (const auto codec :
         {COMPRESSION_DICT_FSST, COMPRESSION_COL_DICT_FSST_PLUS,
          COMPRESSION_COL_DICT_ONPAIR, COMPRESSION_COL_DICT_FSST12,
          COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD, COMPRESSION_FSST,
          COMPRESSION_COL_FSST_PLUS, COMPRESSION_COL_ONPAIR,
          COMPRESSION_COL_FSST12, COMPRESSION_LZ4, COMPRESSION_ZSTD,
          COMPRESSION_UNCOMPRESSED}) {
      SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, {}, kOutputRows, kOutputRowGroup, value);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      duckdb::Connection con{_db};
      for (const auto args : slices) {
        SCOPED_TRACE(absl::StrCat("skip ", args.skip, " take ", args.take));
        const irs::ScanColumn spec{irs::ColumnOutput::Substring,
                                   duckdb::LogicalType::VARCHAR, args};
        for (const auto [stride, on] : {std::pair<duckdb::idx_t, bool>{1, true},
                                        {3, true},
                                        {7, true},
                                        {7, false},
                                        {97, true}}) {
          SCOPED_TRACE(absl::StrCat("stride ", stride, on ? " on" : " off"));
          auto state = col->InitScan(r.Ctx());
          col->SetOutput(state, spec);
          for (uint64_t anchor = 0; anchor < kOutputRows;
               anchor += STANDARD_VECTOR_SIZE) {
            const auto span =
              std::min<uint64_t>(kOutputRows - anchor, STANDARD_VECTOR_SIZE);
            duckdb::Vector out{duckdb::LogicalType::VARCHAR,
                               STANDARD_VECTOR_SIZE};
            if (stride == 1) {
              col->Scan(state, out, span);
              for (duckdb::idx_t i = 0; i < span; ++i) {
                expect_row(out, span, i, args, value(anchor + i), anchor + i);
              }
              continue;
            }
            duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
            const auto hits = selected(sel, span, stride, on);
            col->GatherDense(state, anchor, sel, hits, span, out);
            for (duckdb::idx_t k = 0; k < hits; ++k) {
              const auto row = anchor + sel.get_index(k);
              expect_row(out, hits, k, args, value(row), row);
            }
          }
        }
        {
          irs::ColumnReader::PointReader point{r, *col, false, spec};
          duckdb::Vector one{duckdb::LogicalType::VARCHAR, 1};
          for (uint64_t g = 0; g < kOutputRows; g += 101) {
            duckdb::FlatVector::ValidityMutable(one).Reset();
            EXPECT_EQ(point.FetchRow(g, one, 0), static_cast<bool>(value(g)))
              << "row " << g;
            expect_row(one, 1, 0, args, value(g), g);
          }
        }
        const duckdb::ExpressionFilter filters[] = {
          duckdb::ExpressionFilter{duckdb::BoundComparisonExpression::Create(
            Cmp::COMPARE_NOTEQUAL,
            std::make_unique<duckdb::BoundReferenceExpression>(
              duckdb::LogicalType::VARCHAR, 0),
            std::make_unique<duckdb::BoundConstantExpression>(
              duckdb::Value{""}))},
          duckdb::ExpressionFilter{duckdb::BoundComparisonExpression::Create(
            Cmp::COMPARE_GREATERTHANOREQUALTO,
            std::make_unique<duckdb::BoundReferenceExpression>(
              duckdb::LogicalType::VARCHAR, 0),
            std::make_unique<duckdb::BoundConstantExpression>(
              duckdb::Value{"key-2"}))},
        };
        const std::function<bool(const std::string&)> passes[] = {
          [](const std::string& v) { return !v.empty(); },
          [](const std::string& v) { return v >= "key-2"; },
        };
        for (size_t f = 0; f < std::size(filters); ++f) {
          for (const duckdb::idx_t stride : {1, 8}) {
            auto state = col->InitScan(r.Ctx());
            const auto bound =
              BindFilter(*con.context, *col, state, spec, filters[f]);
            for (uint64_t anchor = 0; anchor < kOutputRows;
                 anchor += STANDARD_VECTOR_SIZE) {
              const auto span =
                std::min<uint64_t>(kOutputRows - anchor, STANDARD_VECTOR_SIZE);
              duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
              const auto offered = selected(sel, span, stride, true);
              duckdb::Vector out{duckdb::LogicalType::VARCHAR,
                                 STANDARD_VECTOR_SIZE};
              const auto kept = col->GatherFilter(
                state, anchor, span, sel, offered, bound.Input(filters[f]),
                bound.InputState(), irs::NullCheckKind::None, out);
              duckdb::idx_t next = 0;
              for (duckdb::idx_t i = 0; i < span; i += stride) {
                const auto v = value(anchor + i);
                const bool got = next < kept && sel.get_index(next) == i;
                ASSERT_EQ(got, v && passes[f](*v)) << "row " << anchor + i;
                if (got) {
                  expect_row(out, span, i, args, v, anchor + i);
                }
                next += got ? 1 : 0;
              }
              ASSERT_EQ(next, kept);
            }
          }
        }
      }
    }
  }
}

TEST_F(ColCodecsTest, SortedDictionariesFollowAMovingTopNBound) {
  constexpr uint64_t kRows = 9 * STANDARD_VECTOR_SIZE + 100;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 11 == 0) {
      return std::nullopt;
    }
    if (g % 7 == 0) {
      return std::string{};
    }
    return absl::StrCat("phrase-", (g * 7919) % 5000);
  };
  using Cmp = duckdb::ExpressionType;
  const auto column = [] {
    return std::make_unique<duckdb::BoundReferenceExpression>(
      duckdb::LogicalType::VARCHAR, 0);
  };
  const auto not_empty = [&] {
    return duckdb::BoundComparisonExpression::Create(
      Cmp::COMPARE_NOTEQUAL, column(),
      std::make_unique<duckdb::BoundConstantExpression>(duckdb::Value{""}));
  };
  const auto optional = [](std::unique_ptr<duckdb::Expression> dynamic) {
    return duckdb::CreateSelectivityOptionalFilterExpression(
      std::move(dynamic), duckdb::LogicalType::VARCHAR, 1, 1);
  };
  enum class Shape : uint8_t {
    Bound,
    OverAConstant,
    IntegerBound,
    BoundFirst,
  };
  for (const auto shape : {Shape::Bound, Shape::OverAConstant,
                           Shape::IntegerBound, Shape::BoundFirst}) {
    for (const auto cmp :
         {Cmp::COMPARE_LESSTHANOREQUALTO, Cmp::COMPARE_LESSTHAN,
          Cmp::COMPARE_GREATERTHAN, Cmp::COMPARE_GREATERTHANOREQUALTO}) {
      std::vector<std::string> bounds = {
        "phrase-4", "phrase-3",  "phrase-3", "phrase-2999",
        "phrase-1", "phrase-00", "phrase-0", "a",
      };
      const bool ascending = cmp == Cmp::COMPARE_GREATERTHAN ||
                             cmp == Cmp::COMPARE_GREATERTHANOREQUALTO;
      if (ascending) {
        absl::c_reverse(bounds);
      }
      for (const auto codec :
           {COMPRESSION_DICT_FSST, COMPRESSION_COL_DICT_FSST12,
            COMPRESSION_COL_DICT_FSST_PLUS, COMPRESSION_COL_DICT_ONPAIR,
            COMPRESSION_DICT_LZ4}) {
        SCOPED_TRACE(absl::StrCat(duckdb::CompressionTypeToString(codec), " ",
                                  magic_enum::enum_name(cmp), " shape ",
                                  static_cast<int>(shape)));
        tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
        Write(dir, codec, {}, kRows, 4 * STANDARD_VECTOR_SIZE, value);
        irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
        const auto* col = r.Column(kField);
        ASSERT_NE(col, nullptr);
        auto bound = std::make_shared<duckdb::DynamicFilterData>(
          cmp, shape == Shape::IntegerBound ? duckdb::Value::INTEGER(0)
                                            : duckdb::Value{""});
        auto dynamic = shape == Shape::OverAConstant
                         ? duckdb::CreateDynamicFilterExpression(
                             bound, duckdb::LogicalType::VARCHAR,
                             std::make_unique<duckdb::BoundConstantExpression>(
                               duckdb::Value{"phrase-2"}))
                         : duckdb::CreateDynamicFilterExpression(
                             bound, duckdb::LogicalType::VARCHAR);
        auto expr = shape == Shape::BoundFirst
                      ? std::make_unique<duckdb::BoundConjunctionExpression>(
                          Cmp::CONJUNCTION_AND, optional(std::move(dynamic)),
                          duckdb::BoundComparisonExpression::Create(
                            Cmp::COMPARE_EQUAL, column(), column()))
                      : std::make_unique<duckdb::BoundConjunctionExpression>(
                          Cmp::CONJUNCTION_AND, not_empty(),
                          optional(std::move(dynamic)));
        const duckdb::ExpressionFilter filter{std::move(expr)};
        duckdb::Connection con{_db};
        auto filter_state =
          duckdb::TableFilterState::Initialize(*con.context, filter);
        auto state = col->InitScan(r.Ctx());
        const bool exact = shape == Shape::Bound &&
                           irs::codecs::Sorted(irs::codecs::LeafOf(codec));
        for (uint64_t anchor = 0; anchor < kRows;
             anchor += STANDARD_VECTOR_SIZE) {
          const auto vector = anchor / STANDARD_VECTOR_SIZE;
          if (vector != 0) {
            const auto& next = bounds[(vector - 1) % bounds.size()];
            bound->SetValue(
              shape == Shape::IntegerBound
                ? duckdb::Value::INTEGER(static_cast<int32_t>(next.size()))
                : duckdb::Value{next});
          }
          const auto key = shape == Shape::IntegerBound
                             ? std::string{}
                             : duckdb::StringValue::Get(bound->constant);
          const auto span =
            std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
          duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
          for (duckdb::idx_t i = 0; i < span; ++i) {
            sel.set_index(i, i);
          }
          duckdb::Vector out{duckdb::LogicalType::VARCHAR,
                             STANDARD_VECTOR_SIZE};
          const auto kept =
            col->GatherFilter(state, anchor, span, sel, span, filter,
                              *filter_state, irs::NullCheckKind::None, out);
          duckdb::idx_t next = 0;
          for (duckdb::idx_t i = 0; i < span; ++i) {
            const auto v = value(anchor + i);
            const bool candidate =
              v && (shape == Shape::BoundFirst || !v->empty());
            bool within = candidate && vector != 0;
            switch (cmp) {
              case Cmp::COMPARE_LESSTHANOREQUALTO:
                within = within && *v <= key;
                break;
              case Cmp::COMPARE_LESSTHAN:
                within = within && *v < key;
                break;
              case Cmp::COMPARE_GREATERTHAN:
                within = within && *v > key;
                break;
              default:
                within = within && *v >= key;
                break;
            }
            const bool got = next < kept && sel.get_index(next) == i;
            next += got ? 1 : 0;
            ASSERT_TRUE(!got || candidate) << "row " << anchor + i;
            if (exact) {
              ASSERT_EQ(got, vector == 0 ? candidate : within)
                << "row " << anchor + i << " bound " << key;
            } else if (shape != Shape::OverAConstant &&
                       shape != Shape::IntegerBound) {
              ASSERT_TRUE(!within || got) << "row " << anchor + i;
            }
          }
          ASSERT_EQ(next, kept);
        }
      }
    }
  }
}

TEST_F(ColCodecsTest, SortedLeafDictionariesFollowAMovingTopNBound) {
  constexpr uint64_t kRows = 30000;
  const Value clustered = [](uint64_t g) -> std::optional<std::string> {
    return Clustered(Scattered(g, 4000));
  };
  using Cmp = duckdb::ExpressionType;
  const auto column = [] {
    return std::make_unique<duckdb::BoundReferenceExpression>(
      duckdb::LogicalType::VARCHAR, 0);
  };
  for (const auto codec : {COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD}) {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, kRows, clustered);
    const auto sorted = SegmentInfo(dir, "sorted");
    ASSERT_FALSE(sorted.empty());
    ASSERT_TRUE(absl::c_all_of(
      sorted, [](const std::string& flag) { return flag == "true"; }))
      << duckdb::CompressionTypeToString(codec) << " "
      << ::testing::PrintToString(sorted);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const auto cmp :
         {Cmp::COMPARE_LESSTHANOREQUALTO, Cmp::COMPARE_GREATERTHAN}) {
      SCOPED_TRACE(absl::StrCat(duckdb::CompressionTypeToString(codec), " ",
                                magic_enum::enum_name(cmp)));
      std::vector<std::string> bounds = {
        Clustered(3999), Clustered(2001), Clustered(2001),
        Clustered(17),   Clustered(4),    "",
      };
      if (cmp == Cmp::COMPARE_GREATERTHAN) {
        absl::c_reverse(bounds);
      }
      auto bound =
        std::make_shared<duckdb::DynamicFilterData>(cmp, duckdb::Value{""});
      const duckdb::ExpressionFilter filter{
        std::make_unique<duckdb::BoundConjunctionExpression>(
          Cmp::CONJUNCTION_AND,
          duckdb::BoundComparisonExpression::Create(
            Cmp::COMPARE_NOTEQUAL, column(),
            std::make_unique<duckdb::BoundConstantExpression>(
              duckdb::Value{""})),
          duckdb::CreateSelectivityOptionalFilterExpression(
            duckdb::CreateDynamicFilterExpression(bound,
                                                  duckdb::LogicalType::VARCHAR),
            duckdb::LogicalType::VARCHAR, 1, 1))};
      duckdb::Connection con{_db};
      auto filter_state =
        duckdb::TableFilterState::Initialize(*con.context, filter);
      auto state = col->InitScan(r.Ctx());
      for (uint64_t anchor = 0; anchor < kRows;
           anchor += STANDARD_VECTOR_SIZE) {
        const auto vector = anchor / STANDARD_VECTOR_SIZE;
        if (vector != 0) {
          bound->SetValue(duckdb::Value{bounds[(vector - 1) % bounds.size()]});
        }
        const auto key = duckdb::StringValue::Get(bound->constant);
        const auto span =
          std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        for (duckdb::idx_t i = 0; i < span; ++i) {
          sel.set_index(i, i);
        }
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        const auto kept =
          col->GatherFilter(state, anchor, span, sel, span, filter,
                            *filter_state, irs::NullCheckKind::None, out);
        duckdb::idx_t next = 0;
        for (duckdb::idx_t i = 0; i < span; ++i) {
          const auto v = *clustered(anchor + i);
          const bool expected =
            vector == 0 ||
            (cmp == Cmp::COMPARE_LESSTHANOREQUALTO ? v <= key : v > key);
          const bool got = next < kept && sel.get_index(next) == i;
          next += got ? 1 : 0;
          ASSERT_EQ(got, expected) << "row " << anchor + i << " bound " << key;
        }
        ASSERT_EQ(next, kept);
      }
    }
  }
}

TEST_F(ColCodecsTest, FiltersOnAConstantTextRowGroupMatchItsValue) {
  constexpr uint64_t kRows = 3 * STANDARD_VECTOR_SIZE + 100;
  const std::string text = "a value longer than twelve bytes";
  const Value value = [&](uint64_t) -> std::optional<std::string> {
    return text;
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_AUTO, {}, kRows, 4096, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  for (const auto& block : col->DataBlocks()) {
    ASSERT_EQ(block.codec->type, COMPRESSION_CONSTANT);
  }
  duckdb::Connection con{_db};
  using Cmp = duckdb::ExpressionType;
  for (const std::string& key :
       {text, std::string{"a value"}, text + "!", std::string{}}) {
    for (const auto cmp :
         {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
          Cmp::COMPARE_GREATERTHANOREQUALTO}) {
      const bool expected = cmp == Cmp::COMPARE_EQUAL      ? text == key
                            : cmp == Cmp::COMPARE_NOTEQUAL ? text != key
                            : cmp == Cmp::COMPARE_LESSTHAN ? text < key
                                                           : text >= key;
      const duckdb::ExpressionFilter filter{
        duckdb::BoundComparisonExpression::Create(
          cmp,
          std::make_unique<duckdb::BoundReferenceExpression>(
            duckdb::LogicalType::VARCHAR, 0),
          std::make_unique<duckdb::BoundConstantExpression>(
            duckdb::Value{key}))};
      auto filter_state =
        duckdb::TableFilterState::Initialize(*con.context, filter);
      auto state = col->InitScan(r.Ctx());
      for (uint64_t anchor = 0; anchor < kRows;
           anchor += STANDARD_VECTOR_SIZE) {
        const auto span =
          std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        duckdb::idx_t offered = 0;
        for (duckdb::idx_t i = 0; i < span; i += 3) {
          sel.set_index(offered++, i);
        }
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        const auto kept =
          col->GatherFilter(state, anchor, span, sel, offered, filter,
                            *filter_state, irs::NullCheckKind::None, out);
        ASSERT_EQ(kept, expected ? offered : 0)
          << key << " " << magic_enum::enum_name(cmp);
        for (duckdb::idx_t k = 0; k < kept; ++k) {
          ASSERT_EQ(sel.get_index(k), 3 * k);
          ASSERT_EQ(out.GetValue(sel.get_index(k)).ToString(), text);
        }
      }
    }
  }
}

TEST_F(ColCodecsTest, SparseSelectionsFilterOnlyTheirEntries) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 17 == 0) {
      return std::nullopt;
    }
    char buf[32];
    std::snprintf(buf, sizeof buf, "key-%06llu",
                  static_cast<unsigned long long>((g * 7919) % 20000));
    return std::string{buf};
  };
  constexpr uint64_t kRows = 60000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, 65536, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  duckdb::Connection con{_db};
  for (const auto cmp : {duckdb::ExpressionType::COMPARE_EQUAL,
                         duckdb::ExpressionType::COMPARE_NOTEQUAL}) {
    for (const uint64_t stride : {uint64_t{9}, uint64_t{1}}) {
      const std::string key = "key-012345";
      const duckdb::ExpressionFilter filter{
        duckdb::BoundComparisonExpression::Create(
          cmp,
          std::make_unique<duckdb::BoundReferenceExpression>(
            duckdb::LogicalType::VARCHAR, 0),
          std::make_unique<duckdb::BoundConstantExpression>(
            duckdb::Value{key}))};
      auto filter_state =
        duckdb::TableFilterState::Initialize(*con.context, filter);
      auto state = col->InitScan(r.Ctx());
      for (uint64_t anchor = 0; anchor < kRows;
           anchor += STANDARD_VECTOR_SIZE) {
        const auto span =
          std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        duckdb::idx_t offered = 0;
        for (duckdb::idx_t i = 0; i < span; ++i) {
          if ((anchor + i) % stride == 0) {
            sel.set_index(offered++, i);
          }
        }
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        const auto kept =
          col->GatherFilter(state, anchor, span, sel, offered, filter,
                            *filter_state, irs::NullCheckKind::None, out);
        duckdb::idx_t next = 0;
        for (duckdb::idx_t i = 0; i < span; ++i) {
          const auto g = anchor + i;
          const auto v = value(g);
          const bool expected =
            g % stride == 0 && v &&
            (cmp == duckdb::ExpressionType::COMPARE_EQUAL ? *v == key
                                                          : *v != key);
          const bool got = next < kept && sel.get_index(next) == i;
          if (got) {
            EXPECT_EQ(out.GetValue(i).ToString(), *v) << "row " << g;
          }
          next += got ? 1 : 0;
          ASSERT_EQ(got, expected) << "row " << g << " stride " << stride;
        }
      }
    }
  }
}

TEST_F(ColCodecsTest,
       FiltersThatKeepMostEntriesDecodeTheDictionaryOnlyForRowsThatNeedIt) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 17 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("https://example.org/catalog/",
                        absl::Dec((g * 7919) % 20000, absl::kZeroPad6),
                        "/reviews");
  };
  constexpr uint64_t kRows = 60000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_FSST, {}, kRows, 65536, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  std::vector<uint64_t> segment_ends;
  for (uint64_t end = 0; const auto& block : col->DataBlocks()) {
    end += block.tuple_count;
    segment_ends.push_back(end);
  }
  duckdb::Connection con{_db};
  static constexpr std::string_view kKey =
    "https://example.org/catalog/012345/reviews";
  static constexpr std::string_view kPiece = "catalog/01";
  const auto column = [] {
    return std::make_unique<duckdb::BoundReferenceExpression>(
      duckdb::LogicalType::VARCHAR, 0);
  };
  const duckdb::ExpressionFilter differs{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_NOTEQUAL, column(),
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value{std::string{kKey}}))};
  std::vector<std::unique_ptr<duckdb::Expression>> args;
  args.push_back(column());
  args.push_back(std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value{std::string{kPiece}}));
  const duckdb::ExpressionFilter contains{
    std::make_unique<duckdb::BoundFunctionExpression>(
      duckdb::BoundScalarFunction(
        duckdb::ContainsFun::GetFunctions().GetFunctionByOffset(0)),
      std::move(args), nullptr)};
  auto& cache = Db().GetObjectCache();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&] { cache.SetMaxMemory(room); };
  struct Kind {
    const char* name;
    const duckdb::ExpressionFilter* filter;
    bool (*passes)(std::string_view);
    duckdb::VectorType thinned_with_room;
  };
  struct Pass {
    bool room;
    uint64_t stride;
    duckdb::VectorType type;
  };
  const Kind kinds[] = {
    {"answered by ranges", &differs,
     [](std::string_view v) { return v != kKey; },
     duckdb::VectorType::DICTIONARY_VECTOR},
    {"evaluated per entry", &contains,
     [](std::string_view v) { return v.find(kPiece) != v.npos; },
     duckdb::VectorType::FLAT_VECTOR},
  };
  for (const auto& kind : kinds) {
    const auto& filter = *kind.filter;
    for (const auto& pass :
         {Pass{false, 97, duckdb::VectorType::FLAT_VECTOR},
          Pass{false, 1, duckdb::VectorType::DICTIONARY_VECTOR},
          Pass{true, 97, kind.thinned_with_room}}) {
      SCOPED_TRACE(absl::StrCat(kind.name, ", ", pass.room ? "room" : "no room",
                                ", every ", pass.stride, " rows"));
      for (const auto& cached : CacheKeys(r, *col)) {
        cache.Delete(cached);
      }
      cache.SetMaxMemory(pass.room ? room : cache.GetCurrentMemory());
      auto filter_state =
        duckdb::TableFilterState::Initialize(*con.context, filter);
      auto state = col->InitScan(r.Ctx());
      for (uint64_t anchor = 0; anchor < kRows;
           anchor += STANDARD_VECTOR_SIZE) {
        const auto span =
          std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        duckdb::idx_t offered = 0;
        for (duckdb::idx_t i = 0; i < span; ++i) {
          if ((anchor + i) % pass.stride == 0) {
            sel.set_index(offered++, i);
          }
        }
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        const auto kept =
          col->GatherFilter(state, anchor, span, sel, offered, filter,
                            *filter_state, irs::NullCheckKind::None, out);
        if (span == STANDARD_VECTOR_SIZE &&
            anchor + span <= *absl::c_upper_bound(segment_ends, anchor)) {
          EXPECT_EQ(out.GetVectorType(), pass.type) << "anchor " << anchor;
        }
        duckdb::idx_t next = 0;
        for (duckdb::idx_t i = 0; i < span; ++i) {
          const auto g = anchor + i;
          const auto v = value(g);
          const bool expected = g % pass.stride == 0 && v && kind.passes(*v);
          const bool got = next < kept && sel.get_index(next) == i;
          if (got) {
            EXPECT_EQ(out.GetValue(i).ToString(), *v) << "row " << g;
          }
          next += got ? 1 : 0;
          ASSERT_EQ(got, expected) << "row " << g;
        }
      }
    }
  }
}

TEST_F(ColCodecsTest, DenseSelectionsAfterSparseOnesFilterOnTheDictionary) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    char buf[32];
    std::snprintf(buf, sizeof buf, "key-%06llu",
                  static_cast<unsigned long long>((g * 7919) % 20000));
    return std::string{buf};
  };
  constexpr uint64_t kRows = 60000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, 65536, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  duckdb::Connection con{_db};
  const std::string key = "key-012345";
  const duckdb::ExpressionFilter filter{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_NOTEQUAL,
      std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::VARCHAR, 0),
      std::make_unique<duckdb::BoundConstantExpression>(duckdb::Value{key}))};
  auto filter_state =
    duckdb::TableFilterState::Initialize(*con.context, filter);
  auto state = col->InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < 4 * STANDARD_VECTOR_SIZE;
       anchor += STANDARD_VECTOR_SIZE) {
    const uint64_t stride = anchor == 0 ? 9 : 1;
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    duckdb::idx_t offered = 0;
    for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
      if ((anchor + i) % stride == 0) {
        sel.set_index(offered++, i);
      }
    }
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    const auto kept =
      col->GatherFilter(state, anchor, STANDARD_VECTOR_SIZE, sel, offered,
                        filter, *filter_state, irs::NullCheckKind::None, out);
    if (stride == 1) {
      EXPECT_EQ(out.GetVectorType(), duckdb::VectorType::DICTIONARY_VECTOR)
        << "anchor " << anchor;
    }
    duckdb::idx_t next = 0;
    for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
      const auto g = anchor + i;
      const auto v = value(g);
      const bool expected = g % stride == 0 && *v != key;
      const bool got = next < kept && sel.get_index(next) == i;
      if (got) {
        EXPECT_EQ(out.GetValue(i).ToString(), *v) << "row " << g;
      }
      next += got ? 1 : 0;
      ASSERT_EQ(got, expected) << "row " << g;
    }
  }
}

TEST_F(ColCodecsTest, SelectionsOfLz4FramesMatchTheValues) {
  struct Shape {
    const char* name;
    uint64_t rows;
    Value value;
  };
  const std::vector<Shape> shapes{
    {"short", 40000,
     [](uint64_t g) -> std::optional<std::string> {
       if (g % 13 == 0) {
         return std::nullopt;
       }
       return g % 5 == 0 ? std::string{} : Pseudo(g, 1 + g % 12);
     }},
    {"medium", 40000,
     [](uint64_t g) -> std::optional<std::string> {
       return "row " + std::to_string(g) + " " + Pseudo(g % 977, 30 + g % 60);
     }},
    {"long", 6000,
     [](uint64_t g) -> std::optional<std::string> {
       if (g % 17 == 0) {
         return std::nullopt;
       }
       return Pseudo(g % 211, 300 + g % 900) + std::to_string(g);
     }},
  };
  size_t trained = 0;
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    for (const auto& shape : shapes) {
      SCOPED_TRACE(testing::Message()
                   << shape.name << " tier " << static_cast<int>(tier));
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, COMPRESSION_LZ4, {.tier = tier}, shape.rows, 16384,
            shape.value);
      trained += absl::c_count(SegmentInfo(dir, "dictionary"), "local");
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const uint64_t stride : {2, 3, 7, 41, 250, 1000}) {
        for (const bool appending : {false, true}) {
          SCOPED_TRACE(testing::Message()
                       << "stride " << stride << " appending " << appending);
          std::vector<uint64_t> picked;
          for (uint64_t g = stride / 2; g < shape.rows; g += stride) {
            picked.push_back(g);
          }
          if (picked.back() != shape.rows - 1) {
            picked.push_back(shape.rows - 1);
          }
          auto state = col->InitScan(r.Ctx());
          constexpr size_t kBatch = STANDARD_VECTOR_SIZE / 2;
          std::unique_ptr<duckdb::Vector> out;
          for (size_t i = 0; i < picked.size(); i += kBatch) {
            const auto take = std::min(picked.size() - i, kBatch);
            const duckdb::idx_t at = appending ? (i / kBatch % 2) * kBatch : 0;
            if (at == 0) {
              out = std::make_unique<duckdb::Vector>(
                duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE);
              duckdb::FlatVector::ValidityMutable(*out).Reset(
                STANDARD_VECTOR_SIZE);
            }
            irs::column_internal::GatherRows(
              *col, state, Rows2{&picked[i], take}, *out, at, !appending);
            if (!appending) {
              out->Flatten();
            }
            for (size_t k = 0; k < take; ++k) {
              ExpectRow(*out, at + k, picked[i + k], shape.value);
            }
            if (HasFatalFailure()) {
              return;
            }
          }
        }
      }
    }
  }
  EXPECT_GT(trained, 0u);
}

TEST_F(ColCodecsTest, DictionarySegmentsCountEveryRowInTotalStringLength) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 11 == 0) {
      return std::nullopt;
    }
    return "status-" + std::to_string(g % 5);
  };
  constexpr uint64_t kRows = 20000;
  uint64_t expected = 0;
  for (uint64_t g = 0; g < kRows; ++g) {
    expected += value(g).value_or("").size();
  }
  for (const auto codec : {COMPRESSION_DICT_LZ4, COMPRESSION_DICT_FSST}) {
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, 4096, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    uint64_t total = 0;
    for (const auto& block : col->DataBlocks()) {
      const auto length =
        duckdb::StringStats::TotalStringLength(block.statistics);
      ASSERT_TRUE(length.IsValid());
      total += length.GetIndex();
    }
    EXPECT_EQ(total, expected) << duckdb::CompressionTypeToString(codec);
  }
}

TEST_F(ColCodecsTest, MappedFileAlignedBlocks) {
  const auto path = test_dir() / "col_codecs_mmap";
  std::filesystem::create_directories(path);
  tests::IndexDir dir{Db(), path.string()};
  struct Arm {
    duckdb::CompressionType codec;
    const Value* value;
  };
  const Arm arms[] = {
    {COMPRESSION_DICT_LZ4, &kLowCardinalityWithNulls},
    {COMPRESSION_DICT_ZSTD, &kUniqueShort},
    {COMPRESSION_LZ4, &kLongTextWithNulls},
    {COMPRESSION_DICT_FSST, &kLowCardinalityWithNulls},
    {COMPRESSION_FSST, &kLongTextWithNulls},
    {COMPRESSION_UNCOMPRESSED, &kUniqueShort},
  };
  for (const auto& arm : arms) {
    Write(dir, arm.codec, {}, 5000, 2048, *arm.value);
    {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const auto& block : col->DataBlocks()) {
        EXPECT_EQ(block.file_offset % 8, 0u)
          << duckdb::CompressionTypeToString(arm.codec);
      }
    }
    Verify(dir, arm.codec, 5000, *arm.value);
    dir.Remove(irs::FileName(kSeg, irs::kColFile));
  }
}

TEST_F(ColCodecsTest, MappedFileNumericCodecs) {
  const auto path = test_dir() / "col_codecs_mmap_numeric";
  std::filesystem::create_directories(path);
  tests::IndexDir dir{Db(), path.string()};
  constexpr uint64_t kRows = 20000;
  constexpr irs::field_id kRle = 1;
  constexpr irs::field_id kBitpacking = 2;
  constexpr irs::field_id kAlp = 3;
  constexpr irs::field_id kBool = 4;
  {
    irs::ColWriter w{Db(), dir.Tracker(kSeg)};
    auto& rle =
      w.OpenColumn(kRle, duckdb::LogicalType::BIGINT,
                   {.row_group_size = 4096, .compression = COMPRESSION_RLE});
    auto& bp = w.OpenColumn(
      kBitpacking, duckdb::LogicalType::INTEGER,
      {.row_group_size = 4096, .compression = COMPRESSION_BITPACKING});
    auto& alp =
      w.OpenColumn(kAlp, duckdb::LogicalType::DOUBLE,
                   {.row_group_size = 4096, .compression = COMPRESSION_ALP});
    auto& bools = w.OpenColumn(
      kBool, duckdb::LogicalType::BOOLEAN,
      {.row_group_size = 4096, .compression = COMPRESSION_ROARING});
    uint64_t pos = 0;
    while (pos < kRows) {
      const auto take = std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v_rle{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      duckdb::Vector v_bp{duckdb::LogicalType::INTEGER, STANDARD_VECTOR_SIZE};
      duckdb::Vector v_alp{duckdb::LogicalType::DOUBLE, STANDARD_VECTOR_SIZE};
      duckdb::Vector v_bool{duckdb::LogicalType::BOOLEAN, STANDARD_VECTOR_SIZE};
      auto* d_rle = duckdb::FlatVector::GetDataMutable<int64_t>(v_rle);
      auto* d_bp = duckdb::FlatVector::GetDataMutable<int32_t>(v_bp);
      auto* d_alp = duckdb::FlatVector::GetDataMutable<double>(v_alp);
      auto* d_bool = duckdb::FlatVector::GetDataMutable<bool>(v_bool);
      auto& val_bp = duckdb::FlatVector::ValidityMutable(v_bp);
      val_bp.Reset(STANDARD_VECTOR_SIZE);
      for (uint64_t k = 0; k < take; ++k) {
        const auto g = pos + k;
        d_rle[k] = static_cast<int64_t>(g / 50);
        d_bp[k] = static_cast<int32_t>(g % 1000);
        if (g % 6 == 0) {
          val_bp.SetInvalid(k);
        }
        d_alp[k] = static_cast<double>(g) / 100.0;
        d_bool[k] = g % 3 == 0;
      }
      for (auto* v : {&v_rle, &v_bp, &v_alp, &v_bool}) {
        duckdb::FlatVector::SetSize(*v, take);
      }
      rle.Append(v_rle, take);
      bp.Append(v_bp, take);
      alp.Append(v_alp, take);
      bools.Append(v_bool, take);
      pos += take;
    }
    ASSERT_TRUE(w.Commit(0));
    dir.Seal(kSeg, *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* c_rle = r.Column(kRle);
  const auto* c_bp = r.Column(kBitpacking);
  const auto* c_alp = r.Column(kAlp);
  const auto* c_bool = r.Column(kBool);
  ASSERT_NE(c_rle, nullptr);
  ASSERT_NE(c_bp, nullptr);
  ASSERT_NE(c_alp, nullptr);
  ASSERT_NE(c_bool, nullptr);
  EXPECT_EQ(c_rle->DataBlocks().front().codec->type, COMPRESSION_RLE);
  EXPECT_EQ(c_bp->DataBlocks().front().codec->type, COMPRESSION_BITPACKING);
  EXPECT_EQ(c_alp->DataBlocks().front().codec->type, COMPRESSION_ALP);
  EXPECT_EQ(c_bool->DataBlocks().front().codec->type, COMPRESSION_ROARING);

  auto s_rle = c_rle->InitScan(r.Ctx());
  auto s_bp = c_bp->InitScan(r.Ctx());
  auto s_alp = c_alp->InitScan(r.Ctx());
  auto s_bool = c_bool->InitScan(r.Ctx());
  uint64_t pos = 0;
  while (pos < kRows) {
    const auto take = std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector v_rle{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    duckdb::Vector v_bp{duckdb::LogicalType::INTEGER, STANDARD_VECTOR_SIZE};
    duckdb::Vector v_alp{duckdb::LogicalType::DOUBLE, STANDARD_VECTOR_SIZE};
    duckdb::Vector v_bool{duckdb::LogicalType::BOOLEAN, STANDARD_VECTOR_SIZE};
    c_rle->Scan(s_rle, v_rle, take);
    c_bp->Scan(s_bp, v_bp, take);
    c_alp->Scan(s_alp, v_alp, take);
    c_bool->Scan(s_bool, v_bool, take);
    for (auto* v : {&v_rle, &v_bp, &v_alp, &v_bool}) {
      v->Flatten();
    }
    const auto* d_rle = duckdb::FlatVector::GetData<int64_t>(v_rle);
    const auto* d_bp = duckdb::FlatVector::GetData<int32_t>(v_bp);
    const auto* d_alp = duckdb::FlatVector::GetData<double>(v_alp);
    const auto* d_bool = duckdb::FlatVector::GetData<bool>(v_bool);
    const auto& val_bp = duckdb::FlatVector::Validity(v_bp);
    for (uint64_t k = 0; k < take; ++k) {
      const auto g = pos + k;
      EXPECT_EQ(d_rle[k], static_cast<int64_t>(g / 50)) << g;
      if (g % 6 == 0) {
        EXPECT_FALSE(val_bp.RowIsValid(k)) << g;
      } else {
        ASSERT_TRUE(val_bp.RowIsValid(k)) << g;
        EXPECT_EQ(d_bp[k], static_cast<int32_t>(g % 1000)) << g;
      }
      EXPECT_DOUBLE_EQ(d_alp[k], static_cast<double>(g) / 100.0) << g;
      EXPECT_EQ(d_bool[k], g % 3 == 0) << g;
    }
    pos += take;
  }
  irs::ColumnReader::PointReader p_rle{r, *c_rle};
  irs::ColumnReader::PointReader p_bp{r, *c_bp};
  duckdb::Vector o_rle{duckdb::LogicalType::BIGINT, 1};
  duckdb::Vector o_bp{duckdb::LogicalType::INTEGER, 1};
  for (uint64_t g = 1; g < kRows; g += 333) {
    duckdb::FlatVector::ValidityMutable(o_rle).Reset();
    duckdb::FlatVector::ValidityMutable(o_bp).Reset();
    ASSERT_TRUE(p_rle.FetchRow(g, o_rle, 0));
    EXPECT_EQ(duckdb::FlatVector::GetData<int64_t>(o_rle)[0],
              static_cast<int64_t>(g / 50));
    EXPECT_EQ(p_bp.FetchRow(g, o_bp, 0), g % 6 != 0);
  }
}

TEST_F(ColCodecsTest, RleLookupsInEveryOrder) {
  constexpr uint64_t kRows = 40000;
  constexpr irs::field_id kRle = 1;
  constexpr irs::field_id kNumeric = 2;
  const auto rle_value = [](uint64_t g) {
    return static_cast<int64_t>(g * g / 1000003);
  };
  const auto numeric_value = [](uint64_t g) {
    return static_cast<int64_t>(1'700'000'000'000'000LL + (g / 4) * 1000 +
                                (g / 4) * 2654435761ULL % 3 * 100);
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{Db(), dir.Tracker(kSeg)};
    auto& rle =
      w.OpenColumn(kRle, duckdb::LogicalType::BIGINT,
                   {.row_group_size = 4096, .compression = COMPRESSION_RLE});
    auto& numeric = w.OpenColumn(kNumeric, duckdb::LogicalType::BIGINT,
                                 {.row_group_size = 16384});
    for (uint64_t pos = 0; pos < kRows;) {
      const auto take = std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector v_rle{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      duckdb::Vector v_num{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
      auto* d_rle = duckdb::FlatVector::GetDataMutable<int64_t>(v_rle);
      auto* d_num = duckdb::FlatVector::GetDataMutable<int64_t>(v_num);
      for (uint64_t k = 0; k < take; ++k) {
        d_rle[k] = rle_value(pos + k);
        d_num[k] = numeric_value(pos + k);
      }
      duckdb::FlatVector::SetSize(v_rle, take);
      duckdb::FlatVector::SetSize(v_num, take);
      rle.Append(v_rle, take);
      numeric.Append(v_num, take);
      pos += take;
    }
    ASSERT_TRUE(w.Commit(0));
    dir.Seal(kSeg, *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* c_rle = r.Column(kRle);
  const auto* c_num = r.Column(kNumeric);
  ASSERT_NE(c_rle, nullptr);
  ASSERT_NE(c_num, nullptr);
  ASSERT_GT(c_rle->DataBlocks().size(), 5);
  for (const auto& block : c_rle->DataBlocks()) {
    ASSERT_EQ(block.codec->type, COMPRESSION_RLE);
  }
  ASSERT_TRUE(irs::codecs::IsNumeric(c_num->DataBlocks().front().codec->type));

  std::vector<std::vector<uint64_t>> orders(5);
  for (uint64_t g = 0; g < kRows; g += 7) {
    orders[0].push_back(g);
  }
  for (uint64_t g = kRows; g-- > 0;) {
    if (g % 13 == 0) {
      orders[1].push_back(g);
    }
  }
  std::mt19937_64 rng{5};
  for (int i = 0; i < 3000; ++i) {
    orders[2].push_back(rng() % kRows);
  }
  for (uint64_t g = 100; g < kRows; g += 977) {
    orders[3].insert(orders[3].end(), {g, g, g + 1, g - 1, g + 2});
  }
  for (uint64_t g = 0; g < 4096; g += 61) {
    orders[4].insert(orders[4].end(), {g, kRows - 1 - g});
  }
  duckdb::Vector out{duckdb::LogicalType::BIGINT, 1};
  for (const auto& order : orders) {
    irs::ColumnReader::PointReader cursor{r, *c_rle};
    for (const auto g : order) {
      duckdb::FlatVector::ValidityMutable(out).Reset();
      ASSERT_TRUE(cursor.FetchRow(g, out, 0)) << g;
      ASSERT_EQ(duckdb::FlatVector::GetData<int64_t>(out)[0], rle_value(g))
        << g;
    }
  }

  irs::ReadContext ctx{r};
  auto rle_segment = c_rle->OpenSegment(0, ctx);
  auto numeric_segment = c_num->OpenSegment(0, ctx);
  irs::codecs::ColumnFetchState rle_state;
  irs::codecs::ColumnFetchState numeric_state;
  const auto fetch = [&](const irs::codecs::ColumnSegment& segment,
                         irs::codecs::ColumnFetchState& state, uint64_t g) {
    const duckdb::idx_t row = g;
    segment.function.fetch_rows(
      segment, state, &row, 1, out,
      *duckdb::FlatVector::IncrementalSelectionVector(), 0);
    return duckdb::FlatVector::GetData<int64_t>(out)[0];
  };
  for (uint64_t g = 0; g < 4096; g += 37) {
    ASSERT_EQ(fetch(*rle_segment, rle_state, g), rle_value(g)) << g;
    ASSERT_EQ(fetch(*numeric_segment, numeric_state, g), numeric_value(g)) << g;
  }
}

TEST_F(ColCodecsTest, CachedDictionariesUnderConcurrentReadersAndEviction) {
  constexpr uint64_t kRows = 120000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 97 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("https://example.org/item/", (g * 7919) % 3001,
                        "/page");
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, 8192, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  const auto keys = CacheKeys(r, *col);
  ASSERT_GT(keys.size(), 8);
  auto& cache = Db().GetObjectCache();
  const auto matches = [&](duckdb::Vector& out, duckdb::idx_t k, uint64_t g) {
    const auto expected = value(g);
    const auto& validity = duckdb::FlatVector::Validity(out);
    if (!expected) {
      return !validity.RowIsValid(k);
    }
    return validity.RowIsValid(k) &&
           duckdb::FlatVector::GetData<duckdb::string_t>(out)[k].GetString() ==
             *expected;
  };
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> mismatches{0};
  std::vector<std::thread> readers;
  for (uint64_t t = 0; t < 8; ++t) {
    readers.emplace_back([&, t] {
      std::mt19937_64 rng{t};
      for (int round = 0; round < 6; ++round) {
        irs::ReadContext ctx{r};
        auto state = col->InitScan(ctx);
        for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
          const auto take =
            std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
          duckdb::Vector out{duckdb::LogicalType::VARCHAR,
                             STANDARD_VECTOR_SIZE};
          col->Scan(state, out, take);
          out.Flatten();
          for (duckdb::idx_t k = 0; k < take; ++k) {
            mismatches += !matches(out, k, pos + k);
          }
        }
        irs::ColumnReader::PointReader cursor{r, *col};
        duckdb::Vector one{duckdb::LogicalType::VARCHAR, 1};
        for (int i = 0; i < 2000; ++i) {
          const auto g = rng() % kRows;
          duckdb::FlatVector::ValidityMutable(one).Reset();
          cursor.FetchRow(g, one, 0);
          mismatches += !matches(one, 0, g);
        }
      }
    });
  }
  std::thread evictor{[&] {
    while (!stop.load()) {
      for (const auto& key : keys) {
        cache.Delete(key);
      }
      std::this_thread::yield();
    }
  }};
  for (auto& reader : readers) {
    reader.join();
  }
  stop.store(true);
  evictor.join();
  EXPECT_EQ(0, mismatches.load());
}

TEST(ColCodecNames, ColumnstoreCompressionTypesRoundTrip) {
  const std::pair<duckdb::CompressionType, std::string_view> names[] = {
    {duckdb::CompressionType::COMPRESSION_DICT_LZ4, "DICT_LZ4"},
    {duckdb::CompressionType::COMPRESSION_DICT_ZSTD, "DICT_ZSTD"},
    {duckdb::CompressionType::COMPRESSION_LZ4, "LZ4"},
    {duckdb::CompressionType::COMPRESSION_COL_DICT_FSST_PLUS, "DICT_FSST_PLUS"},
    {duckdb::CompressionType::COMPRESSION_COL_FSST_PLUS, "FSST_PLUS"},
    {duckdb::CompressionType::COMPRESSION_COL_DICT_ONPAIR, "DICT_ONPAIR"},
    {duckdb::CompressionType::COMPRESSION_COL_ONPAIR, "ONPAIR"},
    {duckdb::CompressionType::COMPRESSION_COL_DICT_FSST12, "DICT_FSST12"},
    {duckdb::CompressionType::COMPRESSION_COL_FSST12, "FSST12"},
    {duckdb::CompressionType::COMPRESSION_COL_DELTA, "DELTA"},
    {duckdb::CompressionType::COMPRESSION_COL_DICT, "DICT"},
    {duckdb::CompressionType::COMPRESSION_COL_DELTA_LZ4, "DELTA_LZ4"},
    {duckdb::CompressionType::COMPRESSION_COL_RLE_LZ4, "RLE_LZ4"},
    {duckdb::CompressionType::COMPRESSION_COL_DELTA_ZSTD, "DELTA_ZSTD"},
    {duckdb::CompressionType::COMPRESSION_COL_RLE_ZSTD, "RLE_ZSTD"},
  };
  EXPECT_EQ(
    static_cast<size_t>(duckdb::CompressionType::COMPRESSION_SERENEDB_COUNT) -
      static_cast<size_t>(duckdb::CompressionType::COMPRESSION_DICT_LZ4),
    std::size(names));
  for (const auto& [type, name] : names) {
    SCOPED_TRACE(name);
    EXPECT_TRUE(duckdb::IsSereneDBCompressionType(type));
    EXPECT_EQ(magic_enum::enum_name(type), name);
    EXPECT_EQ(duckdb::CompressionTypeToString(type), name);
    EXPECT_TRUE(irs::codecs::IsCodec(type));
  }
  for (const auto type : {duckdb::CompressionType::COMPRESSION_AUTO,
                          duckdb::CompressionType::COMPRESSION_UNCOMPRESSED,
                          duckdb::CompressionType::COMPRESSION_RLE,
                          duckdb::CompressionType::COMPRESSION_BITPACKING,
                          duckdb::CompressionType::COMPRESSION_ALP,
                          duckdb::CompressionType::COMPRESSION_ALPRD,
                          duckdb::CompressionType::COMPRESSION_ROARING,
                          duckdb::CompressionType::COMPRESSION_CONSTANT,
                          duckdb::CompressionType::COMPRESSION_EMPTY,
                          duckdb::CompressionType::COMPRESSION_FSST,
                          duckdb::CompressionType::COMPRESSION_DICT_FSST,
                          duckdb::CompressionType::COMPRESSION_ZSTD}) {
    EXPECT_TRUE(irs::codecs::IsCodec(type))
      << duckdb::CompressionTypeToString(type);
  }
  for (const auto type :
       {duckdb::CompressionType::COMPRESSION_DICTIONARY,
        duckdb::CompressionType::COMPRESSION_PFOR_DELTA,
        duckdb::CompressionType::COMPRESSION_CHIMP,
        duckdb::CompressionType::COMPRESSION_PATAS,
        duckdb::CompressionType::ENUM_SIZE,
        duckdb::CompressionType::COMPRESSION_SERENEDB_COUNT}) {
    EXPECT_FALSE(irs::codecs::IsCodec(type)) << static_cast<int>(type);
  }
  size_t codecs = 0;
  for (uint32_t value = 0; value <= std::numeric_limits<uint8_t>::max();
       ++value) {
    const auto type = static_cast<duckdb::CompressionType>(value);
    if (irs::codecs::IsCodec(type)) {
      ++codecs;
      EXPECT_EQ(irs::codecs::kCodecTypes[irs::codecs::CodecIndex(type)], type)
        << value;
    }
  }
  EXPECT_EQ(codecs, irs::codecs::kCodecCount);
  const std::pair<std::string_view, duckdb::CompressionType> parsed[] = {
    {"dict_lz4", duckdb::CompressionType::COMPRESSION_DICT_LZ4},
    {"dict_zstd", duckdb::CompressionType::COMPRESSION_DICT_ZSTD},
    {"lz4", duckdb::CompressionType::COMPRESSION_LZ4},
    {"dict_fsst", duckdb::CompressionType::COMPRESSION_DICT_FSST},
    {"fsst", duckdb::CompressionType::COMPRESSION_FSST},
    {"zstd", duckdb::CompressionType::COMPRESSION_ZSTD},
    {"dict_fsst_plus", duckdb::CompressionType::COMPRESSION_COL_DICT_FSST_PLUS},
    {"fsst_plus", duckdb::CompressionType::COMPRESSION_COL_FSST_PLUS},
    {"dict_onpair", duckdb::CompressionType::COMPRESSION_COL_DICT_ONPAIR},
    {"onpair", duckdb::CompressionType::COMPRESSION_COL_ONPAIR},
    {"dict_fsst12", duckdb::CompressionType::COMPRESSION_COL_DICT_FSST12},
    {"fsst12", duckdb::CompressionType::COMPRESSION_COL_FSST12},
    {"bitpacking", duckdb::CompressionType::COMPRESSION_BITPACKING},
    {"delta", duckdb::CompressionType::COMPRESSION_COL_DELTA},
    {"rle", duckdb::CompressionType::COMPRESSION_RLE},
    {"dict", duckdb::CompressionType::COMPRESSION_COL_DICT},
    {"delta_lz4", duckdb::CompressionType::COMPRESSION_COL_DELTA_LZ4},
    {"rle_lz4", duckdb::CompressionType::COMPRESSION_COL_RLE_LZ4},
    {"delta_zstd", duckdb::CompressionType::COMPRESSION_COL_DELTA_ZSTD},
    {"rle_zstd", duckdb::CompressionType::COMPRESSION_COL_RLE_ZSTD},
  };
  for (const auto& [name, type] : parsed) {
    SCOPED_TRACE(name);
    EXPECT_EQ(duckdb::EnumFromString<duckdb::CompressionType>(name), type);
    EXPECT_TRUE(irs::codecs::IsCodec(type));
    EXPECT_TRUE(
      absl::EqualsIgnoreCase(duckdb::CompressionTypeToString(type), name));
  }
}

TEST(ColCodecNames, SetColumnCompressionAlterTypeRoundTrips) {
  constexpr auto kType = duckdb::AlterTableType::SET_COLUMN_COMPRESSION;
  const std::string_view name = magic_enum::enum_name(kType);
  EXPECT_EQ(name, "SET_COLUMN_COMPRESSION");
  EXPECT_EQ(duckdb::EnumFromString<duckdb::AlterTableType>(name), kType);
}

TEST_F(ColCodecsTest, CorruptedDictionaryCodesAreRejected) {
  const auto path = test_dir() / "col_codecs_corrupt_codes";
  std::filesystem::create_directories(path);
  const Value random_codes = [](uint64_t g) -> std::optional<std::string> {
    if (g % 9 == 0) {
      return std::nullopt;
    }
    return "value-" + std::to_string((g * 0x9E3779B97F4A7C15ULL >> 40) % 1000);
  };
  uint64_t offset = 0;
  uint64_t size = 0;
  duckdb::CompressionType block_codec = COMPRESSION_AUTO;
  {
    tests::IndexDir dir{Db(), path.string()};
    Write(dir, COMPRESSION_DICT_LZ4, {}, 5000, 2048, random_codes);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    ASSERT_FALSE(col->DataBlocks().empty());
    offset = col->DataBlocks().front().file_offset;
    size = col->DataBlocks().front().byte_size;
    block_codec = col->DataBlocks().front().codec->type;
  }
  const auto file = path / irs::FileName(kSeg, irs::kColFile);
  std::string bytes;
  {
    std::ifstream in{file, std::ios::binary};
    bytes.assign(std::istreambuf_iterator<char>{in}, {});
  }
  ASSERT_LE(offset + size, bytes.size());
  auto* block = reinterpret_cast<duckdb::data_ptr_t>(bytes.data() + offset);
  const auto h = irs::codecs::Header::Parse(block, size, block_codec);
  ASSERT_EQ(irs::codecs::ShapeOf(block_codec), irs::codecs::Shape::Dictionary);
  auto* codes = block + h.off_codes;
  const auto frames = irs::codecs::ParseFrames(
    codes, h.off_symtab - h.off_codes, h.row_count, h.codes);
  ASSERT_EQ(irs::codecs::TransformName(irs::codecs::ShapeOf(h.codes), frames),
            "bitpacking");
  auto* bounds = codes + frames.off_frames + sizeof(uint32_t) + frames.width;
  for (auto* bound : {bounds, bounds + frames.width}) {
    uint64_t value = 0;
    std::memcpy(&value, bound, frames.width);
    value += h.entry_count;
    std::memcpy(bound, &value, frames.width);
  }
  {
    std::ofstream out{file, std::ios::binary | std::ios::trunc};
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  }
  tests::IndexDir dir{Db(), path.string()};
  const auto scan = [&] {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    auto state = col->InitScan(r.Ctx());
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    col->Scan(state, out, STANDARD_VECTOR_SIZE);
  };
  ExpectCorrupted(scan,
                  "Corrupted text segment: dictionary code is out of range");
}

TEST_F(ColCodecsTest, CorruptedSegmentSizesAreRejected) {
  struct Case {
    std::string_view name;
    void (*corrupt)(irs::codecs::Header&);
    const char* error;
    duckdb::CompressionType codec = COMPRESSION_DICT_LZ4;
  };
  const Case cases[] = {
    {"frames", [](irs::codecs::Header& h) { h.off_frames = 0; },
     "Corrupted text segment: header is inconsistent"},
    {"entries",
     [](irs::codecs::Header& h) {
       h.length_width = 0;
       h.entry_count = h.row_count + 2;
     },
     "Corrupted text segment: header is inconsistent"},
    {"raw_bytes",
     [](irs::codecs::Header& h) { h.raw_bytes = uint64_t{1} << 46; },
     "Corrupted text segment: frame table is inconsistent"},
    {"misaligned_lengths",
     [](irs::codecs::Header& h) {
       ++h.off_lengths;
       --h.length_width;
     },
     "Corrupted text segment: header is inconsistent"},
    {"misaligned_lcps",
     [](irs::codecs::Header& h) {
       ++h.off_lcps;
       --h.lcp_width;
     },
     "Corrupted text segment: header is inconsistent", COMPRESSION_DICT_FSST},
  };
  const Value values = [](uint64_t g) -> std::optional<std::string> {
    return "value-" + std::to_string((g * 0x9E3779B97F4A7C15ULL >> 40) % 1000);
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    const auto path =
      test_dir() / ("col_codecs_corrupt_sizes_" + std::string{c.name});
    std::filesystem::create_directories(path);
    uint64_t offset = 0;
    uint64_t size = 0;
    duckdb::CompressionType block_codec = COMPRESSION_AUTO;
    {
      tests::IndexDir dir{Db(), path.string()};
      Write(dir, c.codec, {}, 5000, 2048, values);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      offset = col->DataBlocks().front().file_offset;
      size = col->DataBlocks().front().byte_size;
      block_codec = col->DataBlocks().front().codec->type;
    }
    const auto file = path / irs::FileName(kSeg, irs::kColFile);
    std::string bytes;
    {
      std::ifstream in{file, std::ios::binary};
      bytes.assign(std::istreambuf_iterator<char>{in}, {});
    }
    ASSERT_LE(offset + size, bytes.size());
    auto* block = reinterpret_cast<duckdb::data_ptr_t>(bytes.data() + offset);
    auto h = irs::codecs::Header::Parse(block, size, block_codec);
    c.corrupt(h);
    duckdb::Store(h, block);
    {
      std::ofstream out{file, std::ios::binary | std::ios::trunc};
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    tests::IndexDir dir{Db(), path.string()};
    const auto scan = [&] {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      auto state = col->InitScan(r.Ctx());
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, STANDARD_VECTOR_SIZE);
    };
    ExpectCorrupted(scan, c.error);
  }
}

TEST_F(ColCodecsTest, CorruptedSegmentDictionariesAreRejected) {
  struct Case {
    std::string_view name;
    void (*corrupt)(irs::codecs::Header&, duckdb::data_ptr_t);
    const char* error;
  };
  const Case cases[] = {
    {"size",
     [](irs::codecs::Header& h, duckdb::data_ptr_t) {
       h.dictionary_size = irs::codecs::kMaxDictionaryBytes + 1;
     },
     "Corrupted text segment: header is inconsistent"},
    {"bytes",
     [](irs::codecs::Header& h, duckdb::data_ptr_t block) {
       std::memset(block + h.off_symtab, 0xFF, h.symtab_size);
     },
     "Corrupted text segment: dictionary is inconsistent"},
  };
  std::vector<std::string> templates;
  for (uint64_t t = 0; t < 200; ++t) {
    templates.emplace_back(Pseudo(t, 100));
  }
  const Value values = [&](uint64_t g) -> std::optional<std::string> {
    return templates[(g * 0x9E3779B97F4A7C15ULL >> 40) % templates.size()] +
           std::to_string(g);
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    const auto path =
      test_dir() / ("col_codecs_corrupt_dictionary_" + std::string{c.name});
    std::filesystem::create_directories(path);
    uint64_t offset = 0;
    uint64_t size = 0;
    duckdb::CompressionType block_codec = COMPRESSION_AUTO;
    {
      tests::IndexDir dir{Db(), path.string()};
      Write(dir, COMPRESSION_LZ4, {}, 20000, DEFAULT_ROW_GROUP_SIZE, values);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      offset = col->DataBlocks().front().file_offset;
      size = col->DataBlocks().front().byte_size;
      block_codec = col->DataBlocks().front().codec->type;
    }
    const auto file = path / irs::FileName(kSeg, irs::kColFile);
    std::string bytes;
    {
      std::ifstream in{file, std::ios::binary};
      bytes.assign(std::istreambuf_iterator<char>{in}, {});
    }
    ASSERT_LE(offset + size, bytes.size());
    auto* block = reinterpret_cast<duckdb::data_ptr_t>(bytes.data() + offset);
    auto h = irs::codecs::Header::Parse(block, size, block_codec);
    ASSERT_EQ(h.flags, irs::codecs::FrameDictionary::Local);
    c.corrupt(h, block);
    duckdb::Store(h, block);
    {
      std::ofstream out{file, std::ios::binary | std::ios::trunc};
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    tests::IndexDir dir{Db(), path.string()};
    const auto scan = [&] {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      auto state = col->InitScan(r.Ctx());
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, STANDARD_VECTOR_SIZE);
    };
    const auto fetch = [&] {
      auto meta = dir.ReadMeta(kSeg);
      irs::SegmentReader r{
        Db(),
        irs::format_utils::OpenInput(dir.Fs(), dir.Root(),
                                     irs::FileName(kSeg, irs::kColFile),
                                     dir.Written(kSeg).Size(irs::kColFile),
                                     duckdb::MappedFileAccess::RANDOM),
        std::move(meta)};
      const auto* col = r.Column(kField);
      irs::ColumnReader::PointReader cursor{r, *col};
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
      cursor.FetchRow(7, out, 0);
    };
    ExpectCorrupted(scan, c.error);
    ExpectCorrupted(fetch, c.error);
  }
}

TEST_F(ColCodecsTest, CorruptedFsstPlusPrefixesAreRejected) {
  struct Case {
    std::string_view name;
    void (*corrupt)(irs::codecs::Header&, duckdb::data_ptr_t);
    const char* error;
  };
  static constexpr auto kPrefixes =
    +[](irs::codecs::Header& h, duckdb::data_ptr_t block) {
      return block + h.off_symtab + h.dictionary_size;
    };
  const Case cases[] = {
    {"table size",
     [](irs::codecs::Header& h, duckdb::data_ptr_t) {
       h.dictionary_size = h.symtab_size;
     },
     "Corrupted text segment: header is inconsistent"},
    {"prefix count",
     [](irs::codecs::Header& h, duckdb::data_ptr_t block) {
       duckdb::Store<uint32_t>(h.symtab_size, kPrefixes(h, block));
     },
     "Corrupted text segment: symbol table is inconsistent"},
    {"prefix end",
     [](irs::codecs::Header& h, duckdb::data_ptr_t block) {
       duckdb::Store<uint32_t>(0, kPrefixes(h, block) + sizeof(uint32_t));
     },
     "Corrupted text segment: symbol table is inconsistent"},
  };
  const Value values = [](uint64_t g) -> std::optional<std::string> {
    return "https://example.org/users/" + std::to_string(g % 5000) + "/profile";
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    const auto path =
      test_dir() / ("col_codecs_corrupt_fsst_plus_" + std::string{c.name});
    std::filesystem::create_directories(path);
    uint64_t offset = 0;
    uint64_t size = 0;
    duckdb::CompressionType block_codec = COMPRESSION_AUTO;
    {
      tests::IndexDir dir{Db(), path.string()};
      Write(dir, COMPRESSION_COL_FSST_PLUS, {}, 20000, DEFAULT_ROW_GROUP_SIZE,
            values);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      offset = col->DataBlocks().front().file_offset;
      size = col->DataBlocks().front().byte_size;
      block_codec = col->DataBlocks().front().codec->type;
    }
    const auto file = path / irs::FileName(kSeg, irs::kColFile);
    std::string bytes;
    {
      std::ifstream in{file, std::ios::binary};
      bytes.assign(std::istreambuf_iterator<char>{in}, {});
    }
    ASSERT_LE(offset + size, bytes.size());
    auto* block = reinterpret_cast<duckdb::data_ptr_t>(bytes.data() + offset);
    auto h = irs::codecs::Header::Parse(block, size, block_codec);
    ASSERT_EQ(irs::codecs::LeafOf(block_codec),
              irs::codecs::ByteCodec::FsstPlus);
    ASSERT_GT(duckdb::Load<uint32_t>(kPrefixes(h, block)), 0u);
    c.corrupt(h, block);
    duckdb::Store(h, block);
    {
      std::ofstream out{file, std::ios::binary | std::ios::trunc};
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    tests::IndexDir dir{Db(), path.string()};
    const auto scan = [&] {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      auto state = col->InitScan(r.Ctx());
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, STANDARD_VECTOR_SIZE);
    };
    const auto fetch = [&] {
      auto meta = dir.ReadMeta(kSeg);
      irs::SegmentReader r{
        Db(),
        irs::format_utils::OpenInput(dir.Fs(), dir.Root(),
                                     irs::FileName(kSeg, irs::kColFile),
                                     dir.Written(kSeg).Size(irs::kColFile),
                                     duckdb::MappedFileAccess::RANDOM),
        std::move(meta)};
      const auto* col = r.Column(kField);
      irs::ColumnReader::PointReader cursor{r, *col};
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
      cursor.FetchRow(7, out, 0);
    };
    ExpectCorrupted(scan, c.error);
    ExpectCorrupted(fetch, c.error);
  }
}

TEST_F(ColCodecsTest, CorruptedOnPairDictionariesAreRejected) {
  struct Case {
    std::string_view name;
    void (*corrupt)(irs::codecs::Header&, duckdb::data_ptr_t);
    const char* error;
  };
  const Case cases[] = {
    {"code width",
     [](irs::codecs::Header& h, duckdb::data_ptr_t block) {
       block[h.off_symtab] = 17;
     },
     "Corrupted text segment: symbol table is inconsistent"},
    {"token count",
     [](irs::codecs::Header& h, duckdb::data_ptr_t block) {
       duckdb::Store<uint32_t>(0, block + h.off_symtab + sizeof(uint32_t));
     },
     "Corrupted text segment: symbol table is inconsistent"},
    {"token count beyond the code width",
     [](irs::codecs::Header& h, duckdb::data_ptr_t block) {
       block[h.off_symtab] = 2;
       duckdb::Store<uint32_t>(5, block + h.off_symtab + sizeof(uint32_t));
     },
     "Corrupted text segment: symbol table is inconsistent"},
    {"table shorter than its header",
     [](irs::codecs::Header& h, duckdb::data_ptr_t) {
       h.symtab_size = irs::codecs::text::onpair::kSymbolTableHeader - 1;
     },
     "Corrupted text segment: symbol table is inconsistent"},
    {"token lengths",
     [](irs::codecs::Header& h, duckdb::data_ptr_t block) {
       block[h.off_symtab + irs::codecs::text::onpair::kSymbolTableHeader] ^=
         0x0F;
     },
     "Corrupted text segment: symbol table is inconsistent"},
  };
  const Value values = [](uint64_t g) -> std::optional<std::string> {
    return "https://example.org/users/" + std::to_string(g % 5000) + "/profile";
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    const auto path =
      test_dir() / ("col_codecs_corrupt_onpair_" + std::string{c.name});
    std::filesystem::create_directories(path);
    uint64_t offset = 0;
    uint64_t size = 0;
    duckdb::CompressionType block_codec = COMPRESSION_AUTO;
    {
      tests::IndexDir dir{Db(), path.string()};
      Write(dir, COMPRESSION_COL_ONPAIR, {}, 20000, DEFAULT_ROW_GROUP_SIZE,
            values);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      offset = col->DataBlocks().front().file_offset;
      size = col->DataBlocks().front().byte_size;
      block_codec = col->DataBlocks().front().codec->type;
    }
    const auto file = path / irs::FileName(kSeg, irs::kColFile);
    std::string bytes;
    {
      std::ifstream in{file, std::ios::binary};
      bytes.assign(std::istreambuf_iterator<char>{in}, {});
    }
    ASSERT_LE(offset + size, bytes.size());
    auto* block = reinterpret_cast<duckdb::data_ptr_t>(bytes.data() + offset);
    auto h = irs::codecs::Header::Parse(block, size, block_codec);
    ASSERT_EQ(irs::codecs::LeafOf(block_codec), irs::codecs::ByteCodec::OnPair);
    c.corrupt(h, block);
    duckdb::Store(h, block);
    {
      std::ofstream out{file, std::ios::binary | std::ios::trunc};
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    tests::IndexDir dir{Db(), path.string()};
    const auto scan = [&] {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      auto state = col->InitScan(r.Ctx());
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, STANDARD_VECTOR_SIZE);
    };
    const auto fetch = [&] {
      auto meta = dir.ReadMeta(kSeg);
      irs::SegmentReader r{
        Db(),
        irs::format_utils::OpenInput(dir.Fs(), dir.Root(),
                                     irs::FileName(kSeg, irs::kColFile),
                                     dir.Written(kSeg).Size(irs::kColFile),
                                     duckdb::MappedFileAccess::RANDOM),
        std::move(meta)};
      const auto* col = r.Column(kField);
      irs::ColumnReader::PointReader cursor{r, *col};
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
      cursor.FetchRow(7, out, 0);
    };
    ExpectCorrupted(scan, c.error);
    ExpectCorrupted(fetch, c.error);
  }
}

TEST_F(ColCodecsTest, OnPairCodesPastTheTokenTableAreRejected) {
  namespace onpair = irs::codecs::text::onpair;
  std::string table(onpair::kSymbolTableHeader, '\0');
  table[0] = 2;
  duckdb::Store<uint32_t>(
    3, duckdb::data_ptr_cast(table.data() + sizeof(uint32_t)));
  table.append(2, '\0');
  table.append("abc");
  onpair::Table tokens;
  ASSERT_TRUE(tokens.Open(table));
  constexpr uint64_t kCodes = 64;
  std::vector<uint8_t> stream(
    kCodes * 2 / 8 + onpair::kPadding + sizeof(uint64_t), 0);
  std::string expected;
  for (uint64_t k = 0; k < kCodes; ++k) {
    stream[k * 2 / 8] |= static_cast<uint8_t>((k % 3) << (k * 2 % 8));
    expected += "abc"[k % 3];
  }
  std::string out(kCodes * onpair::kMaxToken, '\0');
  ASSERT_EQ(tokens.Decode(stream.data(), 0, kCodes, out.data(), out.size()),
            kCodes);
  EXPECT_EQ(out.substr(0, kCodes), expected);
  stream[3] = 0xFF;
  ExpectCorrupted(
    [&] { tokens.Decode(stream.data(), 0, kCodes, out.data(), out.size()); },
    "Corrupted text segment: entry is inconsistent");
}

TEST_F(ColCodecsTest, OnPairTrainingStopsOnceItsTokenTableIsFull) {
  namespace onpair = irs::codecs::text::onpair;
  constexpr uint64_t kMotifs = 3851;
  constexpr uint64_t kRows = 1'500'000;
  std::vector<std::string> motifs;
  for (uint64_t m = 0; m < kMotifs; ++m) {
    motifs.push_back(
      {static_cast<char>('!' + m % 90), static_cast<char>('!' + m / 90 % 90)});
  }
  std::vector<duckdb::string_t> entries;
  uint64_t raw = 0;
  for (uint64_t r = 0; r < kRows; ++r) {
    const auto& motif = motifs[r % kMotifs];
    entries.emplace_back(motif.data(), static_cast<uint32_t>(motif.size()));
    raw += motif.size();
  }
  onpair::Codec codec;
  codec.Train(entries, raw);
  std::string exported;
  codec.Export(exported);
  ASSERT_GE(exported.size(), onpair::kSymbolTableHeader);
  EXPECT_EQ(duckdb::Load<uint32_t>(
              duckdb::const_data_ptr_cast(exported.data() + sizeof(uint32_t))),
            uint32_t{1} << onpair::kDictionaryBits);
  onpair::Table table;
  ASSERT_TRUE(table.Open(exported));
  ASSERT_EQ(table.Bits(), codec.Bits());
  const std::span<const duckdb::string_t> probe{entries.data(), kMotifs};
  uint64_t probe_raw = 0;
  for (const auto& entry : probe) {
    probe_raw += entry.GetSize();
  }
  std::vector<uint16_t> codes(probe_raw);
  std::vector<uint32_t> counts(probe.size());
  codec.Encode(probe, codes, counts);
  uint64_t at = 0;
  for (size_t e = 0; e < probe.size(); ++e) {
    const auto bits = table.Bits();
    std::vector<uint8_t> stream(
      (counts[e] * bits + 7) / 8 + onpair::kPadding + sizeof(uint64_t), 0);
    for (uint32_t k = 0; k < counts[e]; ++k) {
      for (uint32_t b = 0; b < bits; ++b) {
        if (codes[at + k] >> b & 1) {
          const auto bit = uint64_t{k} * bits + b;
          stream[bit / 8] |= static_cast<uint8_t>(1U << bit % 8);
        }
      }
    }
    std::string out(uint64_t{counts[e]} * onpair::kMaxToken, '\0');
    const auto n =
      table.Decode(stream.data(), 0, counts[e], out.data(), out.size());
    ASSERT_EQ(out.substr(0, n), probe[e].GetString()) << "entry " << e;
    at += probe[e].GetSize();
  }
}

TEST_F(ColCodecsTest, CorruptedFsst12TablesAreRejected) {
  struct Case {
    std::string_view name;
    void (*corrupt)(duckdb::data_ptr_t);
  };
  const Case cases[] = {
    {"version",
     [](duckdb::data_ptr_t table) { duckdb::Store<uint64_t>(0, table); }},
    {"symbol count",
     [](duckdb::data_ptr_t table) {
       duckdb::Store<uint16_t>(0xFFFF, table + 8);
     }},
    {"symbol length", [](duckdb::data_ptr_t table) { table[24] = 9; }},
  };
  const Value values = [](uint64_t g) -> std::optional<std::string> {
    return "https://example.org/users/" + std::to_string(g % 5000) + "/profile";
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    const auto path =
      test_dir() / ("col_codecs_corrupt_fsst12_" + std::string{c.name});
    std::filesystem::create_directories(path);
    uint64_t offset = 0;
    uint64_t size = 0;
    duckdb::CompressionType block_codec = COMPRESSION_AUTO;
    {
      tests::IndexDir dir{Db(), path.string()};
      Write(dir, COMPRESSION_COL_FSST12, {}, 20000, DEFAULT_ROW_GROUP_SIZE,
            values);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      offset = col->DataBlocks().front().shared_offset;
      size = col->DataBlocks().front().shared_size;
      block_codec = col->DataBlocks().front().codec->type;
    }
    const auto file = path / irs::FileName(kSeg, irs::kColFile);
    std::string bytes;
    {
      std::ifstream in{file, std::ios::binary};
      bytes.assign(std::istreambuf_iterator<char>{in}, {});
    }
    ASSERT_LE(offset + size, bytes.size());
    ASSERT_EQ(irs::codecs::LeafOf(block_codec), irs::codecs::ByteCodec::Fsst12);
    ASSERT_GT(size, 24u);
    c.corrupt(reinterpret_cast<duckdb::data_ptr_t>(bytes.data() + offset));
    {
      std::ofstream out{file, std::ios::binary | std::ios::trunc};
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    tests::IndexDir dir{Db(), path.string()};
    const auto scan = [&] {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      auto state = col->InitScan(r.Ctx());
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, STANDARD_VECTOR_SIZE);
    };
    const auto fetch = [&] {
      auto meta = dir.ReadMeta(kSeg);
      irs::SegmentReader r{
        Db(),
        irs::format_utils::OpenInput(dir.Fs(), dir.Root(),
                                     irs::FileName(kSeg, irs::kColFile),
                                     dir.Written(kSeg).Size(irs::kColFile),
                                     duckdb::MappedFileAccess::RANDOM),
        std::move(meta)};
      const auto* col = r.Column(kField);
      irs::ColumnReader::PointReader cursor{r, *col};
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
      cursor.FetchRow(7, out, 0);
    };
    ExpectCorrupted(scan,
                    "Corrupted text segment: symbol table is inconsistent");
    ExpectCorrupted(fetch,
                    "Corrupted text segment: symbol table is inconsistent");
  }
}

TEST_F(ColCodecsTest, CorruptedFrameRangesAreRejectedByPointReads) {
  const Value values = [](uint64_t g) -> std::optional<std::string> {
    return "https://example.org/users/" + std::to_string(g % 5000) + "/profile";
  };
  for (const auto codec :
       {COMPRESSION_COL_FSST_PLUS, COMPRESSION_COL_DICT_FSST_PLUS,
        COMPRESSION_COL_ONPAIR, COMPRESSION_COL_DICT_ONPAIR, COMPRESSION_FSST,
        COMPRESSION_DICT_FSST, COMPRESSION_COL_FSST12, COMPRESSION_LZ4,
        COMPRESSION_DICT_LZ4}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    const auto path =
      test_dir() / absl::StrCat("col_codecs_corrupt_frame_",
                                duckdb::CompressionTypeToString(codec));
    std::filesystem::create_directories(path);
    uint64_t offset = 0;
    uint64_t size = 0;
    duckdb::CompressionType block_codec = COMPRESSION_AUTO;
    {
      tests::IndexDir dir{Db(), path.string()};
      Write(dir, codec, {}, 20000, DEFAULT_ROW_GROUP_SIZE, values);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      const auto& block = col->DataBlocks().front();
      ASSERT_EQ(duckdb::CompressionTypeToString(block.codec->type),
                duckdb::CompressionTypeToString(codec));
      offset = block.file_offset;
      size = block.byte_size;
      block_codec = block.codec->type;
    }
    const auto file = path / irs::FileName(kSeg, irs::kColFile);
    std::string bytes;
    {
      std::ifstream in{file, std::ios::binary};
      bytes.assign(std::istreambuf_iterator<char>{in}, {});
    }
    ASSERT_LE(offset + size, bytes.size());
    auto* block = reinterpret_cast<duckdb::data_ptr_t>(bytes.data() + offset);
    const auto h = irs::codecs::Header::Parse(block, size, block_codec);
    ASSERT_NE(h.frame_count, 0u);
    for (uint32_t f = 0; f < h.frame_count; ++f) {
      auto* at = block + h.off_frames + f * irs::codecs::kFrameMetaSize;
      auto frame = duckdb::Load<irs::codecs::FrameMeta>(at);
      ASSERT_NE(frame.comp_len, 0u);
      frame.comp_off = h.data_size;
      duckdb::Store(frame, at);
    }
    {
      std::ofstream out{file, std::ios::binary | std::ios::trunc};
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    tests::IndexDir dir{Db(), path.string()};
    const auto fetch = [&] {
      auto meta = dir.ReadMeta(kSeg);
      irs::SegmentReader r{
        Db(),
        irs::format_utils::OpenInput(dir.Fs(), dir.Root(),
                                     irs::FileName(kSeg, irs::kColFile),
                                     dir.Written(kSeg).Size(irs::kColFile),
                                     duckdb::MappedFileAccess::RANDOM),
        std::move(meta)};
      const auto* col = r.Column(kField);
      irs::ColumnReader::PointReader cursor{r, *col};
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
      cursor.FetchRow(7, out, 0);
    };
    ExpectCorrupted(fetch,
                    "Corrupted text segment: frame table is inconsistent");
  }
}

TEST_F(ColCodecsTest, CorruptedSegmentCountsAreRejectedByPointReads) {
  struct Case {
    std::string_view name;
    duckdb::CompressionType codec;
    void (*corrupt)(irs::codecs::Header&);
  };
  const Case cases[] = {
    {"dedup_entries", COMPRESSION_DICT_LZ4,
     [](irs::codecs::Header& h) {
       h.length_width = 0;
       h.entry_count = h.row_count + 2;
     }},
    {"plain_entries", COMPRESSION_LZ4,
     [](irs::codecs::Header& h) { h.entry_count = 0; }},
    {"rows", COMPRESSION_DICT_LZ4,
     [](irs::codecs::Header& h) { ++h.row_count; }},
  };
  const Value values = [](uint64_t g) -> std::optional<std::string> {
    return "value-" + std::to_string(g * 0x9E3779B97F4A7C15ULL >> 40);
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    const auto path =
      test_dir() / ("col_codecs_corrupt_counts_" + std::string{c.name});
    std::filesystem::create_directories(path);
    uint64_t offset = 0;
    uint64_t size = 0;
    duckdb::CompressionType block_codec = COMPRESSION_AUTO;
    {
      tests::IndexDir dir{Db(), path.string()};
      Write(dir, c.codec, {}, 5000, 2048, values);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      offset = col->DataBlocks().front().file_offset;
      size = col->DataBlocks().front().byte_size;
      block_codec = col->DataBlocks().front().codec->type;
    }
    const auto file = path / irs::FileName(kSeg, irs::kColFile);
    std::string bytes;
    {
      std::ifstream in{file, std::ios::binary};
      bytes.assign(std::istreambuf_iterator<char>{in}, {});
    }
    ASSERT_LE(offset + size, bytes.size());
    auto* block = reinterpret_cast<duckdb::data_ptr_t>(bytes.data() + offset);
    auto h = irs::codecs::Header::Parse(block, size, block_codec);
    c.corrupt(h);
    duckdb::Store(h, block);
    {
      std::ofstream out{file, std::ios::binary | std::ios::trunc};
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    tests::IndexDir dir{Db(), path.string()};
    const auto fetch = [&] {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      irs::ColumnReader::PointReader cursor{r, *col};
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
      cursor.FetchRow(0, out, 0);
    };
    ExpectCorrupted(fetch, "Corrupted text segment: header is inconsistent");
  }
}

const Value kTripledValues = [](uint64_t g) -> std::optional<std::string> {
  return "v" + std::to_string(g / 3);
};

TEST_F(ColCodecsTest, DictionaryCodesUseTheNumericCodec) {
  for (const auto codec :
       {COMPRESSION_AUTO, COMPRESSION_DICT_FSST, COMPRESSION_DICT_LZ4}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, 60000, 16384, kTripledValues);
    Verify(dir, codec, 60000, kTripledValues);
    const auto transforms = SegmentInfo(dir, "codes_transform");
    EXPECT_TRUE(std::ranges::any_of(
      transforms, [](const auto& transform) { return !transform.empty(); }))
      << ::testing::PrintToString(transforms);
  }
}

const Value kShortCodeRuns = [](uint64_t g) -> std::optional<std::string> {
  return "s" + std::to_string(std::mt19937_64{g / 2}() % 16);
};

TEST_F(ColCodecsTest, CodesInShortRunsAreNotRunPacked) {
  constexpr uint64_t kRows = 60000;
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    SCOPED_TRACE(static_cast<int>(tier));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_DICT_LZ4, {.tier = tier}, kRows, 16384,
          kShortCodeRuns);
    Verify(dir, COMPRESSION_DICT_LZ4, kRows, kShortCodeRuns);
    for (const auto& transform : SegmentInfo(dir, "codes_transform")) {
      EXPECT_NE(transform, "rle_bitpacking");
    }
  }
}

TEST_F(ColCodecsTest, CodesAreRunLengthCodedOnlyWhenThatIsClearlySmaller) {
  constexpr uint64_t kRows = 60000;
  struct Runs {
    uint64_t rows;
    uint64_t runs;
    bool coded;
  };
  for (const auto codec : {COMPRESSION_DICT_FSST, COMPRESSION_DICT_LZ4}) {
    for (const auto& [rows, runs, coded] :
         {Runs{2, 1, false}, Runs{7, 3, false}, Runs{8, 1, true}}) {
      SCOPED_TRACE(absl::StrCat(duckdb::CompressionTypeToString(codec), " ",
                                runs, " runs in ", rows, " rows"));
      const Value value = [rows,
                           runs](uint64_t g) -> std::optional<std::string> {
        return "v" + std::to_string(std::mt19937_64{g * runs / rows}() % 10000);
      };
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, {}, kRows, 16384, value);
      Verify(dir, codec, kRows, value);
      const auto transforms = SegmentInfo(dir, "codes_transform");
      ASSERT_FALSE(transforms.empty());
      for (const auto& transform : transforms) {
        EXPECT_EQ(transform.starts_with("rle"), coded) << transform;
      }
    }
  }
}

TEST_F(ColCodecsTest, CodesThatTurnIntoRunsAreRunPacked) {
  constexpr uint64_t kSwitch = 400000;
  constexpr uint64_t kRows = 600000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    const auto key = g < kSwitch ? g : g / 128;
    return "v" + std::to_string(std::mt19937_64{key}() % 1000);
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {.segment_target = 16 * 1024}, kRows, 65536,
        value);
  Verify(dir, COMPRESSION_DICT_LZ4, kRows, value);
  const auto transforms = SegmentInfo(dir, "codes_transform");
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->DataBlocks().size(), transforms.size());
  uint64_t row = 0;
  size_t runs = 0;
  for (size_t b = 0; b < transforms.size(); ++b) {
    if (row >= kSwitch) {
      ++runs;
      EXPECT_TRUE(transforms[b].starts_with("rle"))
        << "block at row " << row << ": " << transforms[b];
    }
    row += col->DataBlocks()[b].tuple_count;
  }
  EXPECT_GT(runs, 0u);
}

TEST_F(ColCodecsTest, NumericCodesFilterTheValues) {
  constexpr uint64_t kRows = 30000;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, 8192, kTripledValues);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  duckdb::Connection con{_db};
  for (const std::string key : {"v0", "v7", "v4000", "v9999", "zz"}) {
    for (const auto cmp : {duckdb::ExpressionType::COMPARE_EQUAL,
                           duckdb::ExpressionType::COMPARE_NOTEQUAL}) {
      const duckdb::ExpressionFilter filter{
        duckdb::BoundComparisonExpression::Create(
          cmp,
          std::make_unique<duckdb::BoundReferenceExpression>(
            duckdb::LogicalType::VARCHAR, 0),
          std::make_unique<duckdb::BoundConstantExpression>(
            duckdb::Value{key}))};
      auto filter_state =
        duckdb::TableFilterState::Initialize(*con.context, filter);
      auto state = col->InitScan(r.Ctx());
      for (uint64_t anchor = 0; anchor < kRows;
           anchor += STANDARD_VECTOR_SIZE) {
        const auto span =
          std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        for (duckdb::idx_t i = 0; i < span; ++i) {
          sel.set_index(i, i);
        }
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        const auto kept =
          col->GatherFilter(state, anchor, span, sel, span, filter,
                            *filter_state, irs::NullCheckKind::None, out);
        duckdb::idx_t next = 0;
        for (duckdb::idx_t i = 0; i < span; ++i) {
          const auto v = kTripledValues(anchor + i);
          const bool expected =
            v && (cmp == duckdb::ExpressionType::COMPARE_EQUAL ? *v == key
                                                               : *v != key);
          const bool got = next < kept && sel.get_index(next) == i;
          next += got ? 1 : 0;
          ASSERT_EQ(got, expected) << "row " << anchor + i << " key " << key;
        }
      }
    }
  }
}

TEST_F(ColCodecsTest, CorruptedNumericCodesAreRejected) {
  for (const bool codes_codec : {false, true}) {
    SCOPED_TRACE(codes_codec ? "codes codec" : "row count");
    const auto path =
      test_dir() / (codes_codec ? "col_codecs_corrupt_codes_codec"
                                : "col_codecs_corrupt_codes_rows");
    std::filesystem::create_directories(path);
    uint64_t offset = 0;
    uint64_t size = 0;
    duckdb::CompressionType block_codec = COMPRESSION_AUTO;
    {
      tests::IndexDir dir{Db(), path.string()};
      Write(dir, COMPRESSION_DICT_LZ4, {}, 30000, 30000, kTripledValues);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      offset = col->DataBlocks().front().file_offset;
      size = col->DataBlocks().front().byte_size;
      block_codec = col->DataBlocks().front().codec->type;
    }
    const auto file = path / irs::FileName(kSeg, irs::kColFile);
    std::string bytes;
    {
      std::ifstream in{file, std::ios::binary};
      bytes.assign(std::istreambuf_iterator<char>{in}, {});
    }
    ASSERT_LE(offset + size, bytes.size());
    auto* block = reinterpret_cast<duckdb::data_ptr_t>(bytes.data() + offset);
    const auto h = irs::codecs::Header::Parse(block, size, block_codec);
    ASSERT_EQ(irs::codecs::ShapeOf(block_codec),
              irs::codecs::Shape::Dictionary);
    if (codes_codec) {
      auto corrupted = h;
      corrupted.codes = COMPRESSION_DICT_LZ4;
      duckdb::Store(corrupted, block);
    } else {
      duckdb::Store<uint32_t>(h.row_count + 1, block + h.off_codes + 8);
    }
    {
      std::ofstream out{file, std::ios::binary | std::ios::trunc};
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    tests::IndexDir dir{Db(), path.string()};
    const auto scan = [&] {
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      auto state = col->InitScan(r.Ctx());
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, STANDARD_VECTOR_SIZE);
    };
    if (!codes_codec) {
      ExpectCorrupted(scan,
                      "Corrupted numeric segment: header is inconsistent");
      continue;
    }
    ExpectCorrupted(scan, "Corrupted text segment: header is inconsistent");
  }
}

TEST_F(ColCodecsTest, AlpRdSplitsDoublesWhereTheFewestBitsRemain) {
  struct Case {
    std::string_view name;
    std::span<const uint64_t> leading;
    uint64_t frequent;
    uint64_t rare_percent;
    uint64_t random_bits;
  };
  constexpr uint64_t kRows = 8 * STANDARD_VECTOR_SIZE;
  constexpr uint64_t kLeadingBits = 16;
  constexpr uint64_t kDictionaryBits = 3;
  constexpr uint64_t kExceptionBytes = 4;
  constexpr uint64_t kLeading[] = {0x0123, 0x1234, 0x2345, 0x3456,
                                   0x4567, 0x5678, 0x6789, 0x789A,
                                   0x0127, 0x1230, 0x2341, 0x3452};
  constexpr uint64_t kPrefixes[] = {0b000'0000001, 0b001'0101010, 0b010'0110011,
                                    0b100'0001111, 0b110'1100110};
  const Case cases[] = {
    {"sixteen leading bits", std::span{kLeading}.first(5), 5, 0, 0},
    {"ten leading bits", kPrefixes, 5, 0, 6},
    {"frequent leading bits", kLeading, 8, 4, 0},
  };
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    std::mt19937_64 random{42};
    std::vector<double> expected;
    expected.reserve(kRows);
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    {
      irs::ColWriter w{Db(), dir.Tracker(kSeg)};
      auto& cw = w.OpenColumn(kField, duckdb::LogicalType::DOUBLE,
                              {.compression = COMPRESSION_ALPRD});
      for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
        duckdb::Vector v{duckdb::LogicalType::DOUBLE, STANDARD_VECTOR_SIZE};
        auto* values = duckdb::FlatVector::GetDataMutable<double>(v);
        for (uint64_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
          const auto index =
            random() % 100 < c.rare_percent
              ? c.frequent + random() % (c.leading.size() - c.frequent)
              : random() % c.frequent;
          const auto leading = c.leading[index] << c.random_bits |
                               random() % (uint64_t{1} << c.random_bits);
          values[k] = std::bit_cast<double>(leading << (64 - kLeadingBits) |
                                            random() >> kLeadingBits);
          expected.push_back(values[k]);
        }
        duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
        cw.Append(v, STANDARD_VECTOR_SIZE);
      }
      ASSERT_TRUE(w.Commit(0));
      dir.Seal(kSeg, *w.TakeReader());
    }
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    uint64_t stored = 0;
    for (const auto& block : col->DataBlocks()) {
      ASSERT_EQ(block.codec->type, COMPRESSION_ALPRD);
      stored += block.byte_size;
    }
    const auto packed =
      kRows * (64 - kLeadingBits + c.random_bits + kDictionaryBits) / 8;
    const auto exceptions =
      c.rare_percent ? kRows * (c.rare_percent + 1) / 100 * kExceptionBytes : 0;
    EXPECT_GE(stored, packed);
    EXPECT_LT(stored, packed + exceptions + kRows / 16);
    auto state = col->InitScan(r.Ctx());
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector out{duckdb::LogicalType::DOUBLE, STANDARD_VECTOR_SIZE};
      ASSERT_EQ(col->Scan(state, out, STANDARD_VECTOR_SIZE),
                STANDARD_VECTOR_SIZE);
      out.Flatten();
      const auto* values = duckdb::FlatVector::GetData<double>(out);
      for (uint64_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        ASSERT_EQ(std::bit_cast<uint64_t>(values[k]),
                  std::bit_cast<uint64_t>(expected[pos + k]))
          << "row " << pos + k;
      }
    }
  }
}

TEST_F(ColCodecsTest, CorruptedSegmentHeadersAreIndexCorruption) {
  struct Case {
    std::string_view name;
    duckdb::LogicalType type;
    duckdb::CompressionType codec;
  };
  const Case cases[] = {
    {"rle", duckdb::LogicalType::BIGINT, COMPRESSION_RLE},
    {"bitpacking", duckdb::LogicalType::INTEGER, COMPRESSION_BITPACKING},
    {"alp", duckdb::LogicalType::DOUBLE, COMPRESSION_ALP},
    {"alprd", duckdb::LogicalType::DOUBLE, COMPRESSION_ALPRD},
    {"roaring", duckdb::LogicalType::BOOLEAN, COMPRESSION_ROARING},
    {"uncompressed", duckdb::LogicalType::VARCHAR, COMPRESSION_UNCOMPRESSED},
  };
  constexpr uint64_t kRows = 5000;
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    const auto path =
      test_dir() / absl::StrCat("col_codecs_corrupt_header_", c.name);
    std::filesystem::create_directories(path);
    uint64_t offset = 0;
    uint64_t size = 0;
    {
      tests::IndexDir dir{Db(), path.string()};
      irs::ColWriter w{Db(), dir.Tracker(kSeg)};
      auto& cw = w.OpenColumn(kField, c.type,
                              {.row_group_size = 4096, .compression = c.codec});
      for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
        const auto take = std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector v{c.type, STANDARD_VECTOR_SIZE};
        for (uint64_t k = 0; k < take; ++k) {
          const auto g = static_cast<int64_t>(pos + k);
          v.SetValue(k, c.type.id() == duckdb::LogicalTypeId::VARCHAR
                          ? duckdb::Value{absl::StrCat("row-", g % 97)}
                          : duckdb::Value::BIGINT(g / 7).DefaultCastAs(c.type));
        }
        duckdb::FlatVector::SetSize(v, take);
        cw.Append(v, take);
      }
      ASSERT_TRUE(w.Commit(0));
      dir.Seal(kSeg, *w.TakeReader());
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      const auto& block = col->DataBlocks().front();
      ASSERT_EQ(duckdb::CompressionTypeToString(block.codec->type),
                duckdb::CompressionTypeToString(c.codec));
      offset = block.file_offset;
      size = block.byte_size;
    }
    const auto file = path / irs::FileName(kSeg, irs::kColFile);
    std::string bytes;
    {
      std::ifstream in{file, std::ios::binary};
      bytes.assign(std::istreambuf_iterator<char>{in}, {});
    }
    ASSERT_GE(size, sizeof(uint64_t));
    ASSERT_LE(offset + size, bytes.size());
    std::memset(bytes.data() + offset, 0xFF, sizeof(uint64_t));
    {
      std::ofstream out{file, std::ios::binary | std::ios::trunc};
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    tests::IndexDir dir{Db(), path.string()};
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    try {
      auto state = col->InitScan(r.Ctx());
      duckdb::Vector out{c.type, STANDARD_VECTOR_SIZE};
      col->Scan(state, out, STANDARD_VECTOR_SIZE);
      ADD_FAILURE() << "the scan accepted a corrupted segment";
    } catch (const irs::SqlException& e) {
      EXPECT_EQ(e.error().errcode, ERRCODE_INDEX_CORRUPTED) << e.what();
    }
  }
}

TEST_F(ColCodecsTest, CorruptedSegmentBodiesAreIndexCorruption) {
  struct Case {
    std::string_view name;
    duckdb::LogicalType type;
    duckdb::CompressionType codec;
    std::function<duckdb::Value(int64_t)> value;
    std::function<void(std::string&, uint64_t, uint64_t)> corrupt;
    std::string_view error;
  };
  const auto store32 = [](std::string& bytes, uint64_t at, uint32_t v) {
    absl::little_endian::Store32(bytes.data() + at, v);
  };
  const auto store64 = [](std::string& bytes, uint64_t at, uint64_t v) {
    absl::little_endian::Store64(bytes.data() + at, v);
  };
  const auto sparse = [](int64_t g) {
    return duckdb::Value::BOOLEAN(g % 100 == 0);
  };
  const std::string long_text(5000, 'q');
  const auto overflowing = [&](int64_t g) {
    return duckdb::Value{absl::StrCat("row-", g, "-", long_text)};
  };
  const Case cases[] = {
    {"roaring metadata offset", duckdb::LogicalType::BOOLEAN,
     COMPRESSION_ROARING, sparse,
     [&](std::string& b, uint64_t at, uint64_t size) {
       store64(b, at, size - sizeof(uint64_t) + 1);
     },
     "Corrupted roaring segment: metadata offset exceeds the segment"},
    {"roaring short metadata", duckdb::LogicalType::BOOLEAN,
     COMPRESSION_ROARING, sparse,
     [&](std::string& b, uint64_t at, uint64_t size) {
       store64(b, at, size - sizeof(uint64_t) - 2);
     },
     "Corrupted roaring segment: container metadata extends past the segment"},
    {"roaring container data", duckdb::LogicalType::BOOLEAN,
     COMPRESSION_ROARING, sparse,
     [&](std::string& b, uint64_t at, uint64_t size) {
       b[at + size - 1] = static_cast<char>(250);
     },
     "Corrupted roaring segment: container data extends into the metadata"},
    {"overflow string length", duckdb::LogicalType::VARCHAR,
     COMPRESSION_UNCOMPRESSED, overflowing,
     [&](std::string& b, uint64_t, uint64_t) {
       const auto at = b.find(absl::StrCat("row-0-", long_text));
       ASSERT_NE(at, std::string::npos);
       store32(b, at - sizeof(uint32_t), 0xFFFFFFF0);
     },
     "Corrupted uncompressed string segment: overflow string runs past the end "
     "of the file"},
  };
  constexpr uint64_t kRows = 4096;
  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    const auto path =
      test_dir() / absl::StrCat("col_codecs_corrupt_body_", &c - cases);
    std::filesystem::create_directories(path);
    uint64_t offset = 0;
    uint64_t size = 0;
    {
      tests::IndexDir dir{Db(), path.string()};
      irs::ColWriter w{Db(), dir.Tracker(kSeg)};
      auto& cw = w.OpenColumn(kField, c.type,
                              {.row_group_size = 4096, .compression = c.codec});
      for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
        duckdb::Vector v{c.type, STANDARD_VECTOR_SIZE};
        for (uint64_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
          v.SetValue(k, c.value(static_cast<int64_t>(pos + k)));
        }
        duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
        cw.Append(v, STANDARD_VECTOR_SIZE);
      }
      ASSERT_TRUE(w.Commit(0));
      dir.Seal(kSeg, *w.TakeReader());
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      const auto& block = col->DataBlocks().front();
      ASSERT_EQ(duckdb::CompressionTypeToString(block.codec->type),
                duckdb::CompressionTypeToString(c.codec));
      offset = block.file_offset;
      size = block.byte_size;
    }
    const auto file = path / irs::FileName(kSeg, irs::kColFile);
    std::string bytes;
    {
      std::ifstream in{file, std::ios::binary};
      bytes.assign(std::istreambuf_iterator<char>{in}, {});
    }
    ASSERT_LE(offset + size, bytes.size());
    c.corrupt(bytes, offset, size);
    {
      std::ofstream out{file, std::ios::binary | std::ios::trunc};
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }
    tests::IndexDir dir{Db(), path.string()};
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    try {
      auto state = col->InitScan(r.Ctx());
      for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
        duckdb::Vector out{c.type, STANDARD_VECTOR_SIZE};
        col->Scan(state, out, STANDARD_VECTOR_SIZE);
      }
      ADD_FAILURE() << "the scan accepted a corrupted segment";
    } catch (const irs::SqlException& e) {
      EXPECT_EQ(e.error().errcode, ERRCODE_INDEX_CORRUPTED) << e.what();
      EXPECT_EQ(e.message(), c.error);
    }
  }
}

TEST_F(ColCodecsTest, RoaringBooleanSegmentsCarryTheirOwnStats) {
  constexpr uint64_t kChunk = STANDARD_VECTOR_SIZE;
  const auto& fn =
    *irs::codecs::GetCodec(COMPRESSION_ROARING, duckdb::PhysicalType::BOOL);
  struct Flushed {
    duckdb::BaseStatistics stats;
    uint64_t rows;
  };
  const auto value = [](uint64_t g) -> bool {
    return ((g * 0x9E3779B97F4A7C15ULL) >> 61) & 1;
  };
  const auto seal = [&](std::span<const uint64_t> chunk_ends,
                        const auto& value) {
    tests::WriteScratch scratch{Db(), TestEnv::MemoryRoot()};
    auto& ctx = scratch.Ctx();
    std::vector<duckdb::Vector> chunks;
    uint64_t pos = 0;
    for (const auto end : chunk_ends) {
      auto& v = chunks.emplace_back(duckdb::LogicalType::BOOLEAN, end - pos);
      auto* data = duckdb::FlatVector::GetDataMutable<bool>(v);
      for (uint64_t g = pos; g < end; ++g) {
        data[g - pos] = value(g);
      }
      duckdb::FlatVector::SetSize(v, end - pos);
      pos = end;
    }
    std::vector<irs::WriteChunk> rows;
    for (const auto& v : chunks) {
      rows.push_back(irs::RefChunk(v, v.size()));
    }
    std::vector<Flushed> flushed;
    const auto flush = [&](const irs::codecs::Codec&,
                           duckdb::BaseStatistics stats, uint64_t n,
                           std::string_view, std::string_view) {
      flushed.push_back({std::move(stats), n});
    };
    irs::codecs::ColumnTuning tuning;
    irs::codecs::ColumnDataCheckpointData checkpoint{
      .type = duckdb::LogicalType::BOOLEAN,
      .ctx = &ctx,
      .flush = flush,
      .tuning = tuning,
      .rows = {rows, RowsOf(rows)},
    };
    irs::codecs::Compress(fn.type, checkpoint);
    return flushed;
  };
  std::vector<uint64_t> ends;
  for (uint64_t end = kChunk; end <= 3'000'000; end += kChunk) {
    ends.push_back(end);
  }
  const auto probe = seal(ends, value);
  ASSERT_GE(probe.size(), 2u);
  const uint64_t first = probe.front().rows;
  constexpr uint64_t kBefore = 5;
  ends.clear();
  for (uint64_t end = kChunk; end < first - kBefore; end += kChunk) {
    ends.push_back(end);
  }
  ends.push_back(first - kBefore);
  ends.push_back(first - kBefore + kChunk);
  const auto flushed = seal(ends, value);
  ASSERT_EQ(flushed.size(), 2u);
  ASSERT_EQ(flushed[0].rows, first);
  ASSERT_EQ(flushed[1].rows, kChunk - kBefore);
  uint64_t begin = 0;
  for (const auto& [stats, rows] : flushed) {
    bool any_true = false;
    bool any_false = false;
    for (uint64_t g = begin; g < begin + rows; ++g) {
      any_true |= value(g);
      any_false |= !value(g);
    }
    SCOPED_TRACE(begin);
    EXPECT_EQ(duckdb::NumericStats::Max(stats).GetValue<bool>(), any_true);
    EXPECT_EQ(duckdb::NumericStats::Min(stats).GetValue<bool>(), !any_false);
    EXPECT_EQ(stats.IsConstant(), !(any_true && any_false));
    begin += rows;
  }
  const auto runs = [](uint64_t g) -> bool { return g / 300 % 2 == 0; };
  constexpr uint64_t kSizes[] = {1, 37, 64, 100, 5, kChunk, 1000, 63, 300, 2};
  ends.clear();
  for (uint64_t end = 0, i = 0; end < 40'000; ++i) {
    end += kSizes[i % std::size(kSizes)];
    ends.push_back(end);
  }
  begin = 0;
  for (const auto& [stats, rows] : seal(ends, runs)) {
    bool any_true = false;
    bool any_false = false;
    for (uint64_t g = begin; g < begin + rows; ++g) {
      any_true |= runs(g);
      any_false |= !runs(g);
    }
    SCOPED_TRACE(begin);
    EXPECT_EQ(duckdb::NumericStats::Max(stats).GetValue<bool>(), any_true);
    EXPECT_EQ(duckdb::NumericStats::Min(stats).GetValue<bool>(), !any_false);
    begin += rows;
  }
  EXPECT_EQ(begin, ends.back());
}

TEST_F(ColCodecsTest, WideRowsStayNearTheSegmentTarget) {
  constexpr uint32_t kTarget = 16384;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_LZ4, {.segment_target = kTarget}, 3000, 4096,
        kLongTextWithNulls);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().size(), 10u);
  for (const auto& block : col->DataBlocks()) {
    EXPECT_LE(block.byte_size, kTarget * 3 / 2);
  }
  Verify(dir, COMPRESSION_LZ4, 3000, kLongTextWithNulls);
}

TEST_F(ColCodecsTest, CodesHeavyDictionarySegmentsStayNearTheSegmentTarget) {
  constexpr uint32_t kTarget = 16384;
  constexpr uint64_t kRows = 200000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return "v" + std::to_string(std::mt19937_64{g}() % 200);
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {.segment_target = kTarget}, kRows,
        DEFAULT_ROW_GROUP_SIZE, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  for (const auto& block : col->DataBlocks()) {
    EXPECT_LE(block.byte_size, kTarget * 3 / 2);
  }
  EXPECT_GT(col->DataBlocks().size(), 6u);
  Verify(dir, COMPRESSION_DICT_LZ4, kRows, value);
}

TEST_F(ColCodecsTest,
       AutoAsksEveryVariantOfLz4AgainWhenARowGroupBringsMoreText) {
  const auto seal = [&](const std::vector<std::unique_ptr<duckdb::Vector>>& in,
                        irs::codecs::ColumnTuning& tuning) {
    EXPECT_TRUE(AllText(SealAuto(Db(), WriteChunks(in), {}, tuning)));
  };
  const Value brief = [](uint64_t g) -> std::optional<std::string> {
    return "id-" + std::to_string(g % 50);
  };
  const Value similar = [](uint64_t g) -> std::optional<std::string> {
    return "key-" + std::to_string(g % 60);
  };
  const Value wordy = [](uint64_t g) -> std::optional<std::string> {
    return kVocabulary(g % 60);
  };
  const auto small = Chunks(4096, brief);
  const auto alike = Chunks(4096, similar);
  const auto large = Chunks(4096, wordy);
  irs::codecs::ColumnTuning tuning;
  const auto& hint =
    tuning.hints[irs::codecs::CodecIndex(COMPRESSION_DICT_LZ4)];
  seal(small, tuning);
  ASSERT_NE(hint.forced, 0u);
  const auto first = hint.refreshed;
  EXPECT_NE(first, 0u);
  const auto brief_bytes = hint.input;
  EXPECT_NE(brief_bytes, 0u);
  for (int rg = 0; rg < 4; ++rg) {
    seal(alike, tuning);
    EXPECT_EQ(hint.refreshed, first);
    EXPECT_EQ(hint.input, brief_bytes);
  }
  seal(large, tuning);
  const auto grown = hint.refreshed;
  EXPECT_GT(grown, first);
  EXPECT_GE(hint.input, irs::codecs::kMoreInput * brief_bytes);
  const auto wordy_bytes = hint.input;
  seal(small, tuning);
  EXPECT_EQ(hint.refreshed, grown);
  EXPECT_EQ(hint.input, wordy_bytes);
}

TEST_F(ColCodecsTest, AutoMeasuresATextCandidateAgainOnlyWhenItMayWin) {
  using irs::codecs::Shape;
  const auto seal = [&](const std::vector<std::unique_ptr<duckdb::Vector>>& in,
                        irs::codecs::ColumnTuning& tuning) {
    const auto types = SealAuto(Db(), WriteChunks(in), {}, tuning);
    EXPECT_TRUE(AllText(types));
    return types;
  };
  const auto all = [](const std::vector<duckdb::CompressionType>& types,
                      Shape shape) {
    return !types.empty() &&
           absl::c_all_of(types, [&](duckdb::CompressionType type) {
             return irs::codecs::ShapeOf(type) == shape;
           });
  };
  const Value urls = [](uint64_t g) -> std::optional<std::string> {
    return "https://example.org/section/" + std::to_string(g % 5000) +
           "/page?id=" + std::to_string(g % 97);
  };
  const auto steady = Chunks(4096, urls);
  irs::codecs::ColumnTuning tuning;
  auto& dictionary =
    tuning.hints[irs::codecs::CodecIndex(COMPRESSION_DICT_FSST)];
  auto types = seal(steady, tuning);
  ASSERT_NE(dictionary.forced, 0u);
  const auto far = 2 * dictionary.score;
  dictionary.score = far;
  for (unsigned rg = 1; rg < 8; ++rg) {
    types = seal(steady, tuning);
    EXPECT_EQ(dictionary.score, far);
  }
  EXPECT_TRUE(all(types, Shape::Plain)) << ::testing::PrintToString(types);

  const Value repeated = [](uint64_t g) -> std::optional<std::string> {
    std::mt19937_64 rng{g + 1};
    return "status-" + std::to_string(rng() % 37);
  };
  const auto changed = Chunks(4096, repeated);
  types = seal(changed, tuning);
  EXPECT_TRUE(all(types, Shape::Dictionary)) << ::testing::PrintToString(types);
  EXPECT_NE(dictionary.score, far);

  types = seal(steady, tuning);
  EXPECT_TRUE(all(types, Shape::Plain)) << ::testing::PrintToString(types);
}

TEST_F(ColCodecsTest, AutoFollowsAChangeBetweenRowGroups) {
  constexpr uint32_t kRowGroup = 4096;
  constexpr uint64_t kSteady = 8 * kRowGroup;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g < kSteady) {
      return "status-" + std::to_string(g % 5);
    }
    return Pseudo(g, 300);
  };
  const uint64_t rows = kSteady + 3 * kRowGroup;
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_AUTO, {}, rows, kRowGroup, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  uint64_t row = 0;
  for (const auto& block : col->DataBlocks()) {
    ASSERT_TRUE(irs::codecs::IsText(block.codec->type))
      << duckdb::CompressionTypeToString(block.codec->type);
    EXPECT_EQ(irs::codecs::ShapeOf(block.codec->type),
              row < kSteady ? irs::codecs::Shape::Dictionary
                            : irs::codecs::Shape::Plain)
      << "block at row " << row;
    row += block.tuple_count;
  }
  Verify(dir, COMPRESSION_AUTO, rows, value);
}

TEST_F(ColCodecsTest, FsstSegmentsFollowAChangeInCompressibility) {
  constexpr uint32_t kTarget = 64 * 1024;
  constexpr uint64_t kRows = 6000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g < kRows / 2) {
      std::string s;
      for (int k = 0; k < 20; ++k) {
        s += "event ok host-" + std::to_string(g % 7) + " ";
      }
      return s;
    }
    return Pseudo(g, 400);
  };
  const auto vectors = Chunks(kRows, value);
  const auto chunks = WriteChunks(vectors);
  irs::codecs::ColumnTuning tuning;
  std::vector<uint64_t> sizes;
  tests::WriteScratch scratch{Db(), TestEnv::MemoryRoot()};
  auto& ctx = scratch.Ctx();
  const auto flush = [&](const irs::codecs::Codec&, duckdb::BaseStatistics,
                         uint64_t, std::string_view bytes,
                         std::string_view) { sizes.push_back(bytes.size()); };
  irs::codecs::ColumnDataCheckpointData checkpoint{
    .type = duckdb::LogicalType::VARCHAR,
    .ctx = &ctx,
    .flush = flush,
    .params = {.segment_target = kTarget},
    .tuning = tuning,
    .rows = {chunks, kRows},
  };
  irs::codecs::Compress(COMPRESSION_FSST, checkpoint);
  ASSERT_GT(sizes.size(), 8u);
  const auto oversized = std::ranges::count_if(
    sizes, [](uint64_t bytes) { return bytes > kTarget * 3 / 2; });
  EXPECT_LE(oversized, 2) << ::testing::PrintToString(sizes);
  RoundTrip(COMPRESSION_FSST, {.segment_target = kTarget}, kRows,
            DEFAULT_ROW_GROUP_SIZE, value);
}

TEST_F(ColCodecsTest, TheWritersTierDecidesOverTheColumnsParams) {
  constexpr uint64_t kRows = 8000;
  const Value vocabulary = [](uint64_t g) -> std::optional<std::string> {
    return kVocabulary(g % (kRows / 4));
  };
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    SCOPED_TRACE(tier == irs::WriteTier::Flush ? "flush" : "merge");
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    {
      irs::ColWriter w{Db(), dir.Tracker(kSeg), tier};
      auto& cw =
        w.OpenColumn(kField, duckdb::LogicalType::VARCHAR,
                     {.compression = COMPRESSION_AUTO,
                      .codec_params = {.segment_target = 64 * 1024,
                                       .tier = irs::WriteTier::Merge}});
      AppendValues(cw, kRows, vocabulary);
      ASSERT_TRUE(w.Commit(0));
      dir.Seal(kSeg, *w.TakeReader());
    }
    bool above_fast = false;
    for (const auto& [type, level] : BlockLevels(dir)) {
      above_fast |= !level.empty() && level != "0" && level != "1";
    }
    EXPECT_EQ(tier == irs::WriteTier::Merge, above_fast);
    Verify(dir, COMPRESSION_AUTO, kRows, vocabulary);
  }
}

TEST_F(ColCodecsTest, RefreshMeasuresOnlyTheCheapLeaves) {
  constexpr uint64_t kRows = 60000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return "2026-10-05T12:" + std::to_string(g % 60) + " INFO service-" +
           std::to_string(g % 17) + " handled request " + Pseudo(g, 12) +
           " /api/v1/orders/" + std::to_string(g) + " for customer " +
           std::to_string((g * 31) % 5000) + " in " + std::to_string(g % 997) +
           "ms with status 200 and payload size " +
           std::to_string((g * 13) % 65536) + " bytes";
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_AUTO, {.tier = irs::WriteTier::Flush}, kRows, 8192,
        value);
  const auto codecs = SegmentInfo(dir, "codec");
  const auto levels = SegmentInfo(dir, "level");
  ASSERT_EQ(codecs.size(), levels.size());
  for (size_t i = 0; i < codecs.size(); ++i) {
    EXPECT_TRUE(codecs[i] == "lz4" || codecs[i] == "fsst") << codecs[i];
    if (codecs[i] == "lz4") {
      EXPECT_EQ(levels[i], "1");
    }
  }
  Verify(dir, COMPRESSION_AUTO, kRows, value);
}

TEST_F(ColCodecsTest, AutoKeepsTheDictionaryForTextThatIsMostlyNull) {
  constexpr uint64_t kRows = 4 * 4096;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 211 != 0) {
      return std::nullopt;
    }
    return absl::StrCat("https://example.org/orders/", g * 7919, "/receipt");
  };
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    SCOPED_TRACE(tier == irs::WriteTier::Merge ? "merge" : "flush");
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, COMPRESSION_AUTO, {.tier = tier}, kRows, 4096, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    EXPECT_FALSE(col->HasValidity());
    for (const auto& shape : SegmentInfo(dir, "shape")) {
      EXPECT_EQ(shape, "dictionary");
    }
    Verify(dir, COMPRESSION_AUTO, kRows, value);
  }
}

TEST_F(ColCodecsTest, CompactionsPreferFsstForTextThatSeldomRepeats) {
  constexpr uint64_t kRows = 600000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    auto h = g;
    h ^= h >> 33;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 33;
    h *= 0xc4ceb9fe1a85ec53ULL;
    h ^= h >> 33;
    return "document title " + std::to_string(h % 1000) + " about topic " +
           std::to_string((h >> 20) % 5000) + " in section " +
           std::to_string((h >> 40) % 300);
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_AUTO, {.tier = irs::WriteTier::Merge}, kRows,
        DEFAULT_ROW_GROUP_SIZE, value);
  const auto codecs = SegmentInfo(dir, "codec");
  ASSERT_GT(codecs.size(), 4u);
  for (size_t i = 0; i < codecs.size(); ++i) {
    EXPECT_EQ(codecs[i], "fsst") << i;
  }
  Verify(dir, COMPRESSION_AUTO, kRows, value);
}

TEST_F(ColCodecsTest, SealedRowGroupsReleaseTheirInputs) {
  constexpr duckdb::idx_t kHalf = 512;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return Pseudo(g % kHalf, 40);
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{Db(), dir.Tracker(kSeg)};
    auto& cw = w.OpenColumn(kField, duckdb::LogicalType::VARCHAR,
                            {.row_group_size = static_cast<uint32_t>(2 * kHalf),
                             .compression = COMPRESSION_LZ4});
    duckdb::Vector source{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(source);
    for (duckdb::idx_t k = 0; k < kHalf; ++k) {
      d[k] = duckdb::StringVector::AddString(source, *value(k));
    }
    duckdb::StringVector::AddAuxiliaryData(
      source, std::make_unique<irs::ImmutablePayloads>());
    duckdb::FlatVector::SetSize(source, kHalf);
    const auto& aux = source.GetBufferRef()->GetAuxiliaryData();
    ASSERT_TRUE(aux);
    EXPECT_EQ(1, aux.use_count());
    cw.Append(source, kHalf);
    EXPECT_LT(1, aux.use_count());
    cw.Append(source, kHalf);
    EXPECT_EQ(1, aux.use_count());
    ASSERT_TRUE(w.Commit(0));
    dir.Seal(kSeg, *w.TakeReader());
  }
  Verify(dir, COMPRESSION_LZ4, 2 * kHalf, value);
}

TEST_F(ColCodecsTest, AutoCutsLz4FramesIntoSegmentsWhenItIsTheOnlyTextCodec) {
  constexpr uint64_t kRows = 20000;
  const std::string suffix(120, 'q');
  const Value value = [&](uint64_t g) -> std::optional<std::string> {
    return absl::StrCat("row-", (g % 2000) * 7919, "-", suffix);
  };
  duckdb::DBConfig::GetConfig(Db()).SetDisabledCompressionMethods(
    {duckdb::CompressionType::COMPRESSION_DICT_FSST,
     duckdb::CompressionType::COMPRESSION_DICT_LZ4,
     duckdb::CompressionType::COMPRESSION_FSST});
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_AUTO,
        {.segment_target = 64, .tier = irs::WriteTier::Merge}, kRows, kRows,
        value);
  {
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    EXPECT_GT(col->DataBlocks().size(), 1u);
    for (const auto& block : col->DataBlocks()) {
      EXPECT_EQ(block.codec->type, COMPRESSION_LZ4)
        << duckdb::CompressionTypeToString(block.codec->type);
    }
  }
  Verify(dir, COMPRESSION_AUTO, kRows, value);
}

TEST_F(ColCodecsTest, SparseAndDenseSelectionsOfEveryTextCodecMatchTheValues) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 17 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("key-", absl::Dec((g * 7919) % 20000, absl::kZeroPad6));
  };
  constexpr uint64_t kRows = 30000;
  const std::string key = "key-012345";
  duckdb::Connection con{_db};
  for (const auto codec :
       {COMPRESSION_LZ4, COMPRESSION_ZSTD, COMPRESSION_FSST,
        COMPRESSION_COL_FSST12, COMPRESSION_COL_FSST_PLUS,
        COMPRESSION_COL_ONPAIR, COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD,
        COMPRESSION_DICT_FSST, COMPRESSION_COL_DICT_FSST12,
        COMPRESSION_COL_DICT_FSST_PLUS, COMPRESSION_COL_DICT_ONPAIR}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, 32768, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const auto cmp : {duckdb::ExpressionType::COMPARE_EQUAL,
                           duckdb::ExpressionType::COMPARE_NOTEQUAL}) {
      const duckdb::ExpressionFilter filter{
        duckdb::BoundComparisonExpression::Create(
          cmp,
          std::make_unique<duckdb::BoundReferenceExpression>(
            duckdb::LogicalType::VARCHAR, 0),
          std::make_unique<duckdb::BoundConstantExpression>(
            duckdb::Value{key}))};
      auto filter_state =
        duckdb::TableFilterState::Initialize(*con.context, filter);
      auto state = col->InitScan(r.Ctx());
      for (uint64_t anchor = 0; anchor < kRows;
           anchor += STANDARD_VECTOR_SIZE) {
        const auto span =
          std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
        const uint64_t stride =
          (anchor / STANDARD_VECTOR_SIZE) % 2 == 0 ? 9 : 1;
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        duckdb::idx_t offered = 0;
        for (duckdb::idx_t i = 0; i < span; ++i) {
          if ((anchor + i) % stride == 0) {
            sel.set_index(offered++, i);
          }
        }
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        const auto kept =
          col->GatherFilter(state, anchor, span, sel, offered, filter,
                            *filter_state, irs::NullCheckKind::None, out);
        duckdb::idx_t next = 0;
        for (duckdb::idx_t i = 0; i < span; ++i) {
          const auto g = anchor + i;
          const auto v = value(g);
          const bool expected =
            g % stride == 0 && v &&
            (cmp == duckdb::ExpressionType::COMPARE_EQUAL ? *v == key
                                                          : *v != key);
          const bool got = next < kept && sel.get_index(next) == i;
          if (got) {
            EXPECT_EQ(out.GetValue(i).ToString(), *v) << "row " << g;
          }
          next += got ? 1 : 0;
          ASSERT_EQ(got, expected) << "row " << g << " stride " << stride;
        }
      }
    }
  }
}

TEST_F(ColCodecsTest, DictionaryInListsMatchTheValues) {
  constexpr uint64_t kRows = 30000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 13 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("tenant-", (g * 7919) % 3000, "/item");
  };
  std::vector<std::vector<std::optional<std::string>>> lists = {
    {"tenant-0/item", "tenant-1499/item", "tenant-2999/item"},
    {"tenant-17/item", "missing", std::nullopt},
    {"tenant-42/item", "tenant-42/item"},
    {"tenant-100/item", "tenant-1000/item", "tenant-10/item", "tenant-1/item"},
    {"a", "z"},
    {std::nullopt},
    {},
  };
  for (uint64_t i = 0; i < 300; ++i) {
    lists.back().emplace_back(absl::StrCat("tenant-", 3 * i, "/item"));
    lists.back().emplace_back(absl::StrCat("absent-", i));
  }
  for (const auto codec :
       {COMPRESSION_DICT_FSST, COMPRESSION_COL_DICT_FSST_PLUS,
        COMPRESSION_COL_DICT_ONPAIR, COMPRESSION_COL_DICT_FSST12,
        COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, 8192, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    duckdb::Connection con{_db};
    const bool sorted = irs::codecs::Sorted(irs::codecs::LeafOf(codec));
    for (const auto& list : lists) {
      for (const bool optional : {false, true}) {
        if (optional && !sorted) {
          continue;
        }
        SCOPED_TRACE(optional ? "optional" : "required");
        std::vector<duckdb::Value> constants;
        for (const auto& key : list) {
          constants.push_back(key
                                ? duckdb::Value{*key}
                                : duckdb::Value{duckdb::LogicalType::VARCHAR});
        }
        auto in = duckdb::ExpressionFilter::CreateInExpression(
          std::make_unique<duckdb::BoundReferenceExpression>(
            duckdb::LogicalType::VARCHAR, 0),
          std::move(constants));
        const duckdb::ExpressionFilter filter{
          optional ? duckdb::CreateOptionalFilterExpression(
                       std::move(in), duckdb::LogicalType::VARCHAR)
                   : std::move(in)};
        auto filter_state =
          duckdb::TableFilterState::Initialize(*con.context, filter);
        auto state = col->InitScan(r.Ctx());
        for (uint64_t anchor = 0; anchor < kRows;
             anchor += STANDARD_VECTOR_SIZE) {
          const auto span =
            std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
          duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
          for (duckdb::idx_t i = 0; i < span; ++i) {
            sel.set_index(i, i);
          }
          duckdb::Vector out{duckdb::LogicalType::VARCHAR,
                             STANDARD_VECTOR_SIZE};
          const auto kept =
            col->GatherFilter(state, anchor, span, sel, span, filter,
                              *filter_state, irs::NullCheckKind::None, out);
          duckdb::idx_t next = 0;
          for (duckdb::idx_t i = 0; i < span; ++i) {
            const auto v = value(anchor + i);
            const bool expected = v && absl::c_linear_search(list, v);
            const bool got = next < kept && sel.get_index(next) == i;
            next += got ? 1 : 0;
            if (optional && list.size() > 4) {
              ASSERT_TRUE(!expected || got) << "row " << anchor + i;
            } else {
              ASSERT_EQ(got, expected) << "row " << anchor + i;
            }
          }
        }
      }
    }
    std::vector<duckdb::Value> constants{duckdb::Value{"tenant-0/item"},
                                         duckdb::Value{"missing"}};
    const duckdb::ExpressionFilter over_a_constant{
      duckdb::ExpressionFilter::CreateInExpression(
        std::make_unique<duckdb::BoundConstantExpression>(
          duckdb::Value{"tenant-0/item"}),
        std::move(constants))};
    auto filter_state =
      duckdb::TableFilterState::Initialize(*con.context, over_a_constant);
    auto state = col->InitScan(r.Ctx());
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
      const auto span =
        std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t i = 0; i < span; ++i) {
        sel.set_index(i, i);
      }
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      ASSERT_EQ(
        col->GatherFilter(state, anchor, span, sel, span, over_a_constant,
                          *filter_state, irs::NullCheckKind::None, out),
        span);
    }
    const auto column = [] {
      return std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::VARCHAR, 0);
    };
    const auto expect_matches = [&](const duckdb::ExpressionFilter& filter,
                                    const auto& passes) {
      auto filter_state =
        duckdb::TableFilterState::Initialize(*con.context, filter);
      auto state = col->InitScan(r.Ctx());
      for (uint64_t anchor = 0; anchor < kRows;
           anchor += STANDARD_VECTOR_SIZE) {
        const auto span =
          std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
        duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
        for (duckdb::idx_t i = 0; i < span; ++i) {
          sel.set_index(i, i);
        }
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        const auto kept =
          col->GatherFilter(state, anchor, span, sel, span, filter,
                            *filter_state, irs::NullCheckKind::None, out);
        duckdb::idx_t next = 0;
        for (duckdb::idx_t i = 0; i < span; ++i) {
          const auto v = value(anchor + i);
          const bool expected = v && passes(*v);
          const bool got = next < kept && sel.get_index(next) == i;
          next += got ? 1 : 0;
          ASSERT_EQ(got, expected) << "row " << anchor + i;
        }
        ASSERT_EQ(next, kept);
      }
    };
    {
      SCOPED_TRACE("a member that is not a constant");
      auto in = std::make_unique<duckdb::BoundOperatorExpression>(
        duckdb::ExpressionType::COMPARE_IN, duckdb::LogicalType::BOOLEAN);
      in->GetChildrenMutable().push_back(column());
      in->GetChildrenMutable().push_back(
        std::make_unique<duckdb::BoundConstantExpression>(
          duckdb::Value{"missing"}));
      in->GetChildrenMutable().push_back(column());
      const duckdb::ExpressionFilter filter{std::move(in)};
      expect_matches(filter, [](std::string_view) { return true; });
    }
    {
      SCOPED_TRACE("a constant that is not text");
      std::vector<duckdb::Value> constants{
        duckdb::Value{"tenant-0/item"},
        duckdb::Value::BLOB_RAW(std::string_view{"tenant-1/item"})};
      const duckdb::ExpressionFilter filter{
        duckdb::ExpressionFilter::CreateInExpression(column(),
                                                     std::move(constants))};
      expect_matches(filter, [](std::string_view v) {
        return v == "tenant-0/item" || v == "tenant-1/item";
      });
    }
  }
}

namespace {

using Offered = std::function<bool(uint64_t)>;
using Passes = std::function<bool(const std::optional<std::string>&)>;

constexpr duckdb::CompressionType kDictionaryCodecs[] = {
  COMPRESSION_DICT_LZ4,           COMPRESSION_DICT_ZSTD,
  COMPRESSION_DICT_FSST,          COMPRESSION_COL_DICT_FSST12,
  COMPRESSION_COL_DICT_FSST_PLUS, COMPRESSION_COL_DICT_ONPAIR,
};

constexpr duckdb::CompressionType kSortedDictionaryCodecs[] = {
  COMPRESSION_DICT_FSST,
  COMPRESSION_COL_DICT_FSST12,
  COMPRESSION_COL_DICT_FSST_PLUS,
  COMPRESSION_COL_DICT_ONPAIR,
};

bool EveryRow(uint64_t) { return true; }

std::unique_ptr<duckdb::Expression> Compared(duckdb::ExpressionType cmp,
                                             const duckdb::Value& key) {
  return duckdb::BoundComparisonExpression::Create(
    cmp, std::make_unique<duckdb::BoundReferenceExpression>(key.type(), 0),
    std::make_unique<duckdb::BoundConstantExpression>(key));
}

std::unique_ptr<duckdb::Expression> NullChecked(
  duckdb::ExpressionType check, const duckdb::LogicalType& type) {
  auto expr = std::make_unique<duckdb::BoundOperatorExpression>(
    check, duckdb::LogicalType::BOOLEAN);
  expr->GetChildrenMutable().push_back(
    std::make_unique<duckdb::BoundReferenceExpression>(type, 0));
  return expr;
}

bool Satisfies(duckdb::ExpressionType cmp, std::string_view v,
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

void ExpectFilteredSpan(const irs::ColumnReader& col,
                        irs::ColumnReader::ScanState& state, uint64_t anchor,
                        uint64_t span, const duckdb::TableFilter& filter,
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
    col.GatherFilter(state, anchor, span, sel, count, filter, filter_state,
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

void ExpectFilterKeeps(irs::SegmentReader& r, const irs::ColumnReader& col,
                       duckdb::ClientContext& context,
                       const duckdb::TableFilter& filter, uint64_t rows,
                       const Offered& offered, const Value& value,
                       const Passes& passes) {
  auto state = col.InitScan(r.Ctx());
  const auto bound = BindFilter(context, col, state,
                                irs::ScanColumn::Values(col.Type()), filter);
  for (uint64_t anchor = 0; anchor < rows; anchor += STANDARD_VECTOR_SIZE) {
    ExpectFilteredSpan(col, state, anchor,
                       std::min<uint64_t>(rows - anchor, STANDARD_VECTOR_SIZE),
                       bound.Input(filter), bound.InputState(), offered, value,
                       passes);
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
  }
}

TEST_F(ColCodecsTest, ARoaringScanStateMovedBackReloadsItsContainer) {
  constexpr uint64_t kRows = 3 * STANDARD_VECTOR_SIZE;
  const auto truth = [](uint64_t g) { return g / 7 % 3 == 0 || g % 11 == 0; };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{Db(), dir.Tracker(kSeg)};
    auto& cw = w.OpenColumn(
      kField, duckdb::LogicalType::BOOLEAN,
      {.row_group_size = kRows, .compression = COMPRESSION_ROARING});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector v{duckdb::LogicalType::BOOLEAN, STANDARD_VECTOR_SIZE};
      auto* data = duckdb::FlatVector::GetDataMutable<bool>(v);
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        data[k] = truth(pos + k);
      }
      duckdb::FlatVector::SetSize(v, STANDARD_VECTOR_SIZE);
      cw.Append(v, STANDARD_VECTOR_SIZE);
    }
    ASSERT_TRUE(w.Commit(0));
    dir.Seal(kSeg, *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->DataBlocks().size(), 1);
  ASSERT_EQ(col->DataBlocks().front().codec->type, COMPRESSION_ROARING);
  irs::ReadContext ctx{r};
  const auto segment = col->OpenSegment(0, ctx);
  irs::codecs::ColumnScanState state;
  state.scan_state = segment->function.init_scan(*segment, state);
  const auto scan = [&](uint64_t row, duckdb::idx_t count) {
    state.offset_in_column = row;
    duckdb::Vector out{duckdb::LogicalType::BOOLEAN, STANDARD_VECTOR_SIZE};
    segment->function.scan(*segment, state, count, out, 0,
                           duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
    const auto* got = duckdb::FlatVector::GetData<bool>(out);
    for (duckdb::idx_t k = 0; k < count; ++k) {
      ASSERT_EQ(got[k], truth(row + k)) << "row " << row + k;
    }
  };
  ASSERT_NO_FATAL_FAILURE(scan(600, 100));
  ASSERT_NO_FATAL_FAILURE(scan(100, 100));
  ASSERT_NO_FATAL_FAILURE(scan(150, 1000));
}

TEST_F(ColCodecsTest, ASegmentBufferThatCannotAllocateGivesBackItsReservation) {
  constexpr std::string_view kCannotAllocate =
    "irs::SegmentBufferCannotAllocate";
  if (!duckdb::FaultPoints::Arm(kCannotAllocate)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  auto& buffers = Db().GetBufferManager();
  const auto used = buffers.GetUsedMemory();
  irs::codecs::text::SegmentBuffer segment{buffers};
  EXPECT_THROW(segment.Extend(16), std::bad_alloc);
  EXPECT_EQ(segment.Size(), 0);
  EXPECT_EQ(buffers.GetUsedMemory(), used);
  duckdb::FaultPoints::Clear();
  auto* at = segment.Extend(16);
  std::memset(at, 'x', 16);
  EXPECT_EQ(segment.View(), std::string(16, 'x'));
}

TEST_F(ColCodecsTest, AHeapReferenceWhoseTargetExpiredIsMadeAgain) {
  duckdb::Vector source{duckdb::LogicalType::VARCHAR, 4};
  source.SetValue(0, duckdb::Value{"a value longer than an inlined string"});
  duckdb::StringVector::AddAuxiliaryData(
    source, std::make_unique<irs::ImmutablePayloads>());
  duckdb::Vector result{duckdb::LogicalType::VARCHAR, 4};
  irs::codecs::text::HeapReference reference;
  irs::codecs::text::ReferenceOnce(reference, source, result);
  const auto* held = result.GetBufferRef()->GetAuxiliaryData().get();
  ASSERT_NE(held, nullptr);
  EXPECT_EQ(reference.target, held);
  EXPECT_FALSE(reference.target_weak.expired());
  reference.target_weak = {};
  irs::codecs::text::ReferenceOnce(reference, source, result);
  EXPECT_EQ(reference.target, result.GetBufferRef()->GetAuxiliaryData().get());
  EXPECT_FALSE(reference.target_weak.expired());
  EXPECT_EQ(reference.source, source.GetBufferRef()->GetAuxiliaryData().get());
}

}  // namespace

TEST_F(ColCodecsTest, DictionarySegmentsOfOnlyNullsReadAndFilter) {
  using Cmp = duckdb::ExpressionType;
  constexpr uint32_t kRowGroup = 320;
  constexpr uint64_t kRows = 2 * kRowGroup;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g < 256 || g >= 384) {
      return std::nullopt;
    }
    return absl::StrCat("tenant-", (g * 7919) % 41, "/item");
  };
  duckdb::Connection con{_db};
  for (const auto codec : kDictionaryCodecs) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {.segment_target = 64}, kRows, kRowGroup, value);
    const auto entries = SegmentInfo(dir, "entries");
    EXPECT_GE(absl::c_count(entries, "1"), 2)
      << ::testing::PrintToString(entries);
    Verify(dir, codec, kRows, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const std::string_view key : {"tenant-20/item", "", "zzz"}) {
      for (const auto cmp :
           {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
            Cmp::COMPARE_GREATERTHANOREQUALTO}) {
        SCOPED_TRACE(absl::StrCat(magic_enum::enum_name(cmp), " '", key, "'"));
        const duckdb::ExpressionFilter filter{
          Compared(cmp, duckdb::Value{std::string{key}})};
        ExpectFilterKeeps(r, *col, *con.context, filter, kRows, EveryRow, value,
                          [&](const std::optional<std::string>& v) {
                            return v && Satisfies(cmp, *v, key);
                          });
      }
    }
    for (const auto check :
         {Cmp::OPERATOR_IS_NULL, Cmp::OPERATOR_IS_NOT_NULL}) {
      SCOPED_TRACE(magic_enum::enum_name(check));
      const duckdb::ExpressionFilter filter{
        NullChecked(check, duckdb::LogicalType::VARCHAR)};
      ExpectFilterKeeps(r, *col, *con.context, filter, kRows, EveryRow, value,
                        [&](const std::optional<std::string>& v) {
                          return (check == Cmp::OPERATOR_IS_NULL) == !v;
                        });
    }
  }
}

TEST_F(ColCodecsTest, LazyFiltersOfEveryDictionaryCodecMatchTheValues) {
  constexpr uint64_t kDistinct = 6144;
  constexpr uint64_t kRows = 4 * STANDARD_VECTOR_SIZE;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    return absl::StrCat("https://example.org/catalog/",
                        absl::Dec(g % kDistinct, absl::kZeroPad4), "/reviews");
  };
  const Offered offered = [](uint64_t g) {
    const auto key = g % kDistinct;
    return key % (key < STANDARD_VECTOR_SIZE ? 5 : 7) == 0;
  };
  static constexpr std::string_view kPiece = "catalog/1";
  std::vector<std::unique_ptr<duckdb::Expression>> args;
  args.push_back(std::make_unique<duckdb::BoundReferenceExpression>(
    duckdb::LogicalType::VARCHAR, 0));
  args.push_back(std::make_unique<duckdb::BoundConstantExpression>(
    duckdb::Value{std::string{kPiece}}));
  const duckdb::ExpressionFilter contains{
    std::make_unique<duckdb::BoundFunctionExpression>(
      duckdb::BoundScalarFunction(
        duckdb::ContainsFun::GetFunctions().GetFunctionByOffset(0)),
      std::move(args), nullptr)};
  auto& cache = Db().GetObjectCache();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&] { cache.SetMaxMemory(room); };
  duckdb::Connection con{_db};
  for (const auto codec : kDictionaryCodecs) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, kRows, value);
    ASSERT_EQ(SegmentInfo(dir, "entries"),
              std::vector<std::string>{absl::StrCat(kDistinct + 1)});
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const bool with_room : {true, false}) {
      SCOPED_TRACE(with_room ? "cache with room" : "cache without room");
      for (const auto& key : CacheKeys(r, *col)) {
        cache.Delete(key);
      }
      cache.SetMaxMemory(with_room ? room : cache.GetCurrentMemory());
      ExpectFilterKeeps(r, *col, *con.context, contains, kRows, offered, value,
                        [](const std::optional<std::string>& v) {
                          return v && v->find(kPiece) != std::string::npos;
                        });
      cache.SetMaxMemory(room);
    }
  }
}

TEST_F(ColCodecsTest, RangeFiltersAfterAPartialScanMatchTheValues) {
  using Cmp = duckdb::ExpressionType;
  constexpr uint64_t kRows = 8 * STANDARD_VECTOR_SIZE;
  std::vector<std::string> rows;
  for (uint64_t g = 0; g < kRows; ++g) {
    rows.push_back(
      absl::StrCat("key-", absl::Dec(3 * g, absl::kZeroPad7), "/x"));
  }
  const Value value = [&](uint64_t g) -> std::optional<std::string> {
    return rows[g];
  };
  const auto after = [&](uint64_t g) { return rows[g] + "~"; };
  auto& cache = Db().GetObjectCache();
  duckdb::Connection con{_db};
  for (const auto codec : kSortedDictionaryCodecs) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, kRows, value);
    for (const auto& sorted : SegmentInfo(dir, "sorted")) {
      ASSERT_EQ(sorted, "true");
    }
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const uint64_t scanned :
         {uint64_t{40}, uint64_t{700}, uint64_t{STANDARD_VECTOR_SIZE}}) {
      const std::string keys[] = {
        rows[scanned / 4], after(15),       after(31),
        rows[scanned - 1], rows[kRows - 5], std::string{"a"},
        std::string{"z"},
      };
      for (const auto& key : keys) {
        for (const auto cmp :
             {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
              Cmp::COMPARE_LESSTHANOREQUALTO, Cmp::COMPARE_GREATERTHAN,
              Cmp::COMPARE_GREATERTHANOREQUALTO}) {
          SCOPED_TRACE(absl::StrCat(scanned, " rows scanned, ",
                                    magic_enum::enum_name(cmp), " '", key,
                                    "'"));
          for (const auto& cached : CacheKeys(r, *col)) {
            cache.Delete(cached);
          }
          auto state = col->InitScan(r.Ctx());
          duckdb::Vector lead{duckdb::LogicalType::VARCHAR,
                              STANDARD_VECTOR_SIZE};
          duckdb::FlatVector::ValidityMutable(lead).Reset(STANDARD_VECTOR_SIZE);
          if (scanned == STANDARD_VECTOR_SIZE) {
            ASSERT_EQ(col->Scan(state, lead, scanned), scanned);
            lead.Flatten();
          } else {
            ASSERT_EQ(col->ScanCount(state, lead, scanned, 0), scanned);
          }
          for (duckdb::idx_t k = 0; k < scanned; ++k) {
            ExpectRow(lead, k, k, value);
          }
          const duckdb::ExpressionFilter filter{
            Compared(cmp, duckdb::Value{key})};
          auto filter_state =
            duckdb::TableFilterState::Initialize(*con.context, filter);
          for (uint64_t anchor = STANDARD_VECTOR_SIZE; anchor < kRows;
               anchor += STANDARD_VECTOR_SIZE) {
            ExpectFilteredSpan(*col, state, anchor, STANDARD_VECTOR_SIZE,
                               filter, *filter_state, EveryRow, value,
                               [&](const std::optional<std::string>& v) {
                                 return v && Satisfies(cmp, *v, key);
                               });
            if (HasFatalFailure()) {
              return;
            }
          }
        }
      }
    }
  }
}

TEST_F(ColCodecsTest,
       BatchedPointReadsOfEveryDictionaryCodecCopyOnlyWithoutCacheRoom) {
  constexpr uint64_t kRows = 8000;
  const Value distinct = [](uint64_t g) -> std::optional<std::string> {
    return absl::StrCat("https://example.org/catalog/", 100000000 + g,
                        "/reviews?page=", g % 7);
  };
  const Value repeating = [&](uint64_t g) -> std::optional<std::string> {
    return distinct(g % 200);
  };
  auto& cache = Db().GetObjectCache();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&] { cache.SetMaxMemory(room); };
  std::vector<uint32_t> spread;
  for (uint32_t g = 7; g < kRows * 6 / 10; g += 79) {
    spread.push_back(g);
  }
  ASSERT_LT(spread.size(), 64u);
  std::vector<uint32_t> paired;
  for (uint32_t g = 3; g < kRows; g += 100) {
    paired.push_back(g);
  }
  for (const auto codec :
       {COMPRESSION_DICT_ZSTD, COMPRESSION_COL_DICT_FSST12,
        COMPRESSION_COL_DICT_FSST_PLUS, COMPRESSION_COL_DICT_ONPAIR}) {
    for (const auto* value : {&distinct, &repeating}) {
      SCOPED_TRACE(absl::StrCat(
        duckdb::CompressionTypeToString(codec),
        value == &distinct ? ", distinct values" : ", repeating values"));
      tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
      Write(dir, codec, {}, kRows, 8192, *value);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      ASSERT_EQ(col->DataBlocks().size(), 1u);
      ASSERT_EQ(col->DataBlocks().front().codec->type, codec);
      const auto copied_bytes = [&](const std::vector<uint32_t>& rows) {
        irs::ColumnReader::PointReader cursor{r, *col};
        duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
        cursor.FetchRows(rows, 0, out, 0);
        for (size_t k = 0; k < rows.size(); ++k) {
          ExpectRow(out, k, rows[k], *value);
        }
        return duckdb::StringVector::GetStringAllocator(out).SizeInBytes();
      };
      cache.SetMaxMemory(cache.GetCurrentMemory());
      if (value == &distinct) {
        EXPECT_GT(copied_bytes(spread), 0u);
      } else {
        EXPECT_EQ(copied_bytes(spread), 0u);
      }
      copied_bytes(paired);
      cache.SetMaxMemory(room);
      EXPECT_EQ(copied_bytes(spread), 0u);
      copied_bytes(paired);
    }
  }
}

TEST_F(ColCodecsTest, DictionaryFiltersOnABlobColumnMatchTheBytes) {
  using Cmp = duckdb::ExpressionType;
  constexpr uint64_t kRows = 3 * STANDARD_VECTOR_SIZE + 77;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 17 == 0) {
      return std::nullopt;
    }
    const auto k = (g * 7919) % 300;
    std::string v(13 + k % 4, '\0');
    for (size_t i = 0; i < v.size(); ++i) {
      v[i] = static_cast<char>((k * 37 + i * 101) % 256);
    }
    return v;
  };
  duckdb::Connection con{_db};
  for (const auto codec : {COMPRESSION_DICT_FSST, COMPRESSION_DICT_LZ4}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    {
      irs::ColWriter w{Db(), dir.Tracker(kSeg)};
      auto& cw = w.OpenColumn(kField, duckdb::LogicalType::BLOB,
                              {.row_group_size = 4096, .compression = codec});
      for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
        const auto take = std::min<uint64_t>(kRows - pos, STANDARD_VECTOR_SIZE);
        duckdb::Vector vec{duckdb::LogicalType::BLOB, STANDARD_VECTOR_SIZE};
        auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
        auto& validity = duckdb::FlatVector::ValidityMutable(vec);
        validity.Reset(STANDARD_VECTOR_SIZE);
        for (uint64_t k = 0; k < take; ++k) {
          if (const auto v = value(pos + k)) {
            d[k] =
              duckdb::StringVector::AddStringOrBlob(vec, v->data(), v->size());
          } else {
            validity.SetInvalid(k);
          }
        }
        duckdb::FlatVector::SetSize(vec, take);
        cw.Append(vec, take);
      }
      ASSERT_TRUE(w.Commit(0));
      dir.Seal(kSeg, *w.TakeReader());
    }
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const auto& block : col->DataBlocks()) {
      EXPECT_EQ(block.codec->type, codec);
    }
    auto bumped = *value(1);
    bumped.back() = static_cast<char>(bumped.back() + 1);
    for (const auto& key :
         {*value(1), bumped, std::string(1, '\x80'), std::string{}}) {
      for (const auto cmp :
           {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
            Cmp::COMPARE_GREATERTHANOREQUALTO}) {
        SCOPED_TRACE(
          absl::StrCat(magic_enum::enum_name(cmp), " ", key.size(), " bytes"));
        const duckdb::ExpressionFilter filter{
          Compared(cmp, duckdb::Value::BLOB_RAW(key))};
        ExpectFilterKeeps(r, *col, *con.context, filter, kRows, EveryRow, value,
                          [&](const std::optional<std::string>& v) {
                            return v && Satisfies(cmp, *v, key);
                          });
      }
    }
  }
}

TEST_F(ColCodecsTest, ConjunctionsOfRangesOnASortedDictionaryKeepTheirOverlap) {
  using Cmp = duckdb::ExpressionType;
  constexpr uint64_t kRows = 30000;
  const auto tenant = [](uint64_t k) {
    return absl::StrCat("tenant-", absl::Dec(k, absl::kZeroPad5), "/item");
  };
  const Value value = [&](uint64_t g) -> std::optional<std::string> {
    if (g % 13 == 0) {
      return std::nullopt;
    }
    return tenant((g * 7919) % 3000);
  };
  const auto lo = tenant(1000);
  const auto hi = tenant(2000);
  const auto both = [](std::unique_ptr<duckdb::Expression> a,
                       std::unique_ptr<duckdb::Expression> b) {
    return std::make_unique<duckdb::BoundConjunctionExpression>(
      Cmp::CONJUNCTION_AND, std::move(a), std::move(b));
  };
  const duckdb::ExpressionFilter from_lo{
    both(Compared(Cmp::COMPARE_GREATERTHANOREQUALTO, duckdb::Value{lo}),
         Compared(Cmp::COMPARE_LESSTHAN, duckdb::Value{hi}))};
  const duckdb::ExpressionFilter below_hi{
    both(Compared(Cmp::COMPARE_LESSTHAN, duckdb::Value{hi}),
         Compared(Cmp::COMPARE_GREATERTHANOREQUALTO, duckdb::Value{lo}))};
  const duckdb::ExpressionFilter apart{
    both(Compared(Cmp::COMPARE_LESSTHAN, duckdb::Value{lo}),
         Compared(Cmp::COMPARE_GREATERTHAN, duckdb::Value{hi}))};
  const Passes between = [&](const std::optional<std::string>& v) {
    return v && *v >= lo && *v < hi;
  };
  duckdb::Connection con{_db};
  for (const auto codec : kSortedDictionaryCodecs) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, 8192, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    {
      SCOPED_TRACE("from the lower bound");
      ExpectFilterKeeps(r, *col, *con.context, from_lo, kRows, EveryRow, value,
                        between);
    }
    {
      SCOPED_TRACE("from the upper bound");
      ExpectFilterKeeps(r, *col, *con.context, below_hi, kRows, EveryRow, value,
                        between);
    }
    {
      SCOPED_TRACE("disjoint ranges");
      ExpectFilterKeeps(
        r, *col, *con.context, apart, kRows, EveryRow, value,
        [](const std::optional<std::string>&) { return false; });
    }
  }
}

TEST_F(ColCodecsTest, EmptinessTestsCombineWithRangesOnASortedDictionary) {
  using Cmp = duckdb::ExpressionType;
  constexpr uint64_t kRows = 30000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 13 == 0) {
      return std::nullopt;
    }
    if (g % 7 == 0) {
      return std::string{};
    }
    return Clustered(Scattered(g, 4000));
  };
  const auto hi = Clustered(2000);
  const auto join = [](Cmp kind, std::unique_ptr<duckdb::Expression> a,
                       std::unique_ptr<duckdb::Expression> b) {
    return std::make_unique<duckdb::BoundConjunctionExpression>(
      kind, std::move(a), std::move(b));
  };
  const duckdb::ExpressionFilter filled_below{join(
    Cmp::CONJUNCTION_AND, Compared(Cmp::COMPARE_NOTEQUAL, duckdb::Value{""}),
    Compared(Cmp::COMPARE_LESSTHAN, duckdb::Value{hi}))};
  const duckdb::ExpressionFilter empty_or_above{
    join(Cmp::CONJUNCTION_OR, Compared(Cmp::COMPARE_EQUAL, duckdb::Value{""}),
         Compared(Cmp::COMPARE_GREATERTHANOREQUALTO, duckdb::Value{hi}))};
  const duckdb::ExpressionFilter empty{
    Compared(Cmp::COMPARE_EQUAL, duckdb::Value{""})};
  const duckdb::ExpressionFilter filled{
    Compared(Cmp::COMPARE_NOTEQUAL, duckdb::Value{""})};
  duckdb::Connection con{_db};
  for (const auto codec :
       {COMPRESSION_DICT_FSST, COMPRESSION_COL_DICT_FSST12,
        COMPRESSION_COL_DICT_FSST_PLUS, COMPRESSION_COL_DICT_ONPAIR,
        COMPRESSION_DICT_LZ4, COMPRESSION_DICT_ZSTD}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, 8192, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    ExpectFilterKeeps(r, *col, *con.context, filled_below, kRows, EveryRow,
                      value, [&](const std::optional<std::string>& v) {
                        return v && !v->empty() && *v < hi;
                      });
    ExpectFilterKeeps(r, *col, *con.context, empty_or_above, kRows, EveryRow,
                      value, [&](const std::optional<std::string>& v) {
                        return v && (v->empty() || *v >= hi);
                      });
    ExpectFilterKeeps(
      r, *col, *con.context, empty, kRows, EveryRow, value,
      [](const std::optional<std::string>& v) { return v && v->empty(); });
    ExpectFilterKeeps(
      r, *col, *con.context, filled, kRows, EveryRow, value,
      [](const std::optional<std::string>& v) { return v && !v->empty(); });
  }
}

TEST_F(ColCodecsTest, UncompressedStringsKeepANullAfterAnOverflowString) {
  constexpr uint64_t kRows = 3000;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    switch (g % 7) {
      case 0:
        return Pseudo(g, 5000 + g % 13);
      case 1:
        return std::nullopt;
      default:
        return Pseudo(g % 97, 20);
    }
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_UNCOMPRESSED, {}, kRows, 1024, value);
  Verify(dir, COMPRESSION_UNCOMPRESSED, kRows, value);
}

TEST_F(ColCodecsTest, ACompactionUnderANumericCodecNameCopiesTheTextBlocks) {
  constexpr uint32_t kRowGroup = 4096;
  constexpr uint64_t kRows = 3 * kRowGroup;
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    if (g % 11 == 0) {
      return std::nullopt;
    }
    return absl::StrCat("tenant-", (g * 7919) % 300, "/item");
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_LZ4, {}, kRows, kRowGroup, value);
  irs::SegmentReader src = irs::tests::OpenColReader(dir, kSeg);
  const auto* source = src.Column(kField);
  ASSERT_NE(source, nullptr);
  const auto blocks = source->DataBlocks();
  ASSERT_EQ(blocks.size(), kRows / kRowGroup);
  struct Named {
    duckdb::CompressionType codec;
    bool copies;
  };
  for (const auto [codec, copies] :
       {Named{COMPRESSION_RLE, true}, Named{COMPRESSION_BITPACKING, true},
        Named{COMPRESSION_LZ4, false}}) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    const auto name =
      absl::StrCat("copy_", duckdb::CompressionTypeToString(codec));
    {
      irs::ColWriter w{Db(), dir.Tracker(name)};
      auto& cw =
        w.OpenColumn(kField, duckdb::LogicalType::VARCHAR,
                     {.row_group_size = kRowGroup, .compression = codec});
      irs::ColumnSource from{*source, src.Ctx()};
      ASSERT_TRUE(cw.CopyRows(0, from, 0, kRows, [] { return true; }));
      ASSERT_TRUE(w.Commit(0));
      dir.Seal(name, *w.TakeReader());
    }
    irs::SegmentReader dst = irs::tests::OpenColReader(dir, name);
    const auto* copied = dst.Column(kField);
    ASSERT_NE(copied, nullptr);
    ASSERT_EQ(copied->RowCount(), kRows);
    const auto copied_blocks = copied->DataBlocks();
    if (copies) {
      ASSERT_EQ(copied_blocks.size(), blocks.size());
      for (size_t i = 0; i < blocks.size(); ++i) {
        EXPECT_EQ(copied_blocks[i].codec->type, blocks[i].codec->type);
        EXPECT_EQ(copied_blocks[i].byte_size, blocks[i].byte_size);
      }
    } else {
      for (const auto& block : copied_blocks) {
        EXPECT_EQ(block.codec->type, codec);
      }
    }
    auto state = copied->InitScan(dst.Ctx());
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      ASSERT_EQ(copied->Scan(state, out, STANDARD_VECTOR_SIZE),
                duckdb::idx_t{STANDARD_VECTOR_SIZE});
      out.Flatten();
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        ExpectRow(out, k, pos + k, value);
      }
    }
  }
}

TEST_F(ColCodecsTest, ListElementsFillAnUncompressedBlockAtTheEndOfAVector) {
  const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::INTERVAL);
  constexpr uint64_t kBlockRows =
    irs::codecs::kBlockSize / sizeof(duckdb::interval_t);
  constexpr uint64_t kRows = 2 * STANDARD_VECTOR_SIZE;
  const auto length = [](uint64_t g) -> uint64_t {
    if (g >= STANDARD_VECTOR_SIZE) {
      return 2;
    }
    return kBlockRows / STANDARD_VECTOR_SIZE +
           (g < kBlockRows % STANDARD_VECTOR_SIZE ? 1 : 0);
  };
  const auto element = [](uint64_t g, uint64_t j) {
    return duckdb::interval_t{static_cast<int32_t>((g + j) % 12),
                              static_cast<int32_t>((g * 7 + j) % 28),
                              static_cast<int64_t>(g * 1000 + j)};
  };
  tests::IndexDir dir{Db(), TestEnv::MemoryRoot()};
  {
    irs::ColWriter w{Db(), dir.Tracker(kSeg)};
    auto& cw = w.OpenColumn(kField, type,
                            {.row_group_size = static_cast<uint32_t>(kRows),
                             .distinct = irs::DistinctStats::Exact});
    for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
      duckdb::Vector vec{type, STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
        std::vector<duckdb::Value> items;
        for (uint64_t j = 0; j < length(pos + k); ++j) {
          items.push_back(duckdb::Value::INTERVAL(element(pos + k, j)));
        }
        vec.SetValue(k, duckdb::Value::LIST(duckdb::LogicalType::INTERVAL,
                                            std::move(items)));
      }
      duckdb::FlatVector::SetSize(vec, STANDARD_VECTOR_SIZE);
      cw.Append(vec, STANDARD_VECTOR_SIZE);
    }
    ASSERT_TRUE(w.Commit(0));
    dir.Seal(kSeg, *w.TakeReader());
  }
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  const auto* elements = col->Child();
  ASSERT_NE(elements, nullptr);
  const auto blocks = elements->DataBlocks();
  ASSERT_EQ(blocks.size(), 2u);
  EXPECT_EQ(blocks[0].codec->type, COMPRESSION_UNCOMPRESSED);
  EXPECT_EQ(blocks[0].tuple_count, kBlockRows);
  EXPECT_EQ(blocks[1].tuple_count, 2 * STANDARD_VECTOR_SIZE);
  auto state = col->InitScan(r.Ctx());
  for (uint64_t pos = 0; pos < kRows; pos += STANDARD_VECTOR_SIZE) {
    duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
    ASSERT_EQ(col->Scan(state, out, STANDARD_VECTOR_SIZE),
              duckdb::idx_t{STANDARD_VECTOR_SIZE});
    for (duckdb::idx_t k = 0; k < STANDARD_VECTOR_SIZE; ++k) {
      const auto g = pos + k;
      const auto list = out.GetValue(k);
      ASSERT_FALSE(list.IsNull()) << g;
      const auto& items = duckdb::ListValue::GetChildren(list);
      ASSERT_EQ(items.size(), length(g)) << g;
      for (uint64_t j = 0; j < items.size(); ++j) {
        const auto got = items[j].GetValue<duckdb::interval_t>();
        const auto expected = element(g, j);
        EXPECT_EQ(got.months, expected.months) << g << ":" << j;
        EXPECT_EQ(got.days, expected.days) << g << ":" << j;
        EXPECT_EQ(got.micros, expected.micros) << g << ":" << j;
      }
    }
  }
}

TEST_F(ColCodecsTest, ZstdTextFramesNeverCrossABatchOfTheirRowGroup) {
  constexpr uint64_t kRows = 30000;
  constexpr uint32_t kRowGroup = 10000;
  const Value values = [](uint64_t g) -> std::optional<std::string> {
    if (g % 97 == 0) {
      return std::nullopt;
    }
    if (g >= 20000) {
      return absl::StrCat("s", g % 13);
    }
    return Pseudo(g, 100 + g % 120);
  };
  const auto path = test_dir() / "col_codecs_zstd_batch_frames";
  std::filesystem::create_directories(path);
  tests::IndexDir dir{Db(), path.string()};
  Write(dir, COMPRESSION_ZSTD, {}, kRows, kRowGroup, values);
  Verify(dir, COMPRESSION_ZSTD, kRows, values);

  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  {
    auto state = col->InitScan(r.Ctx());
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    col->Scan(state, out, 100);
    out.Flatten();
    for (duckdb::idx_t k = 0; k < 100; ++k) {
      ExpectRow(out, k, k, values);
    }
  }
  std::string bytes;
  {
    std::ifstream in{path / irs::FileName(kSeg, irs::kColFile),
                     std::ios::binary};
    bytes.assign(std::istreambuf_iterator<char>{in}, {});
  }
  uint64_t row_in_group = 0;
  uint64_t whole_batches = 0;
  uint64_t split_batches = 0;
  for (const auto& block : col->DataBlocks()) {
    ASSERT_EQ(block.codec->type, COMPRESSION_ZSTD);
    ASSERT_LE(block.file_offset + block.byte_size, bytes.size());
    auto* base =
      reinterpret_cast<duckdb::data_ptr_t>(bytes.data() + block.file_offset);
    const auto h =
      irs::codecs::Header::Parse(base, block.byte_size, block.codec->type);
    EXPECT_EQ(h.flags, irs::codecs::FrameDictionary::None);
    ASSERT_NE(h.frame_count, 0u);
    for (uint32_t f = 0; f < h.frame_count; ++f) {
      const auto frame = duckdb::Load<irs::codecs::FrameMeta>(
        base + h.off_frames + f * irs::codecs::kFrameMetaSize);
      const uint64_t end =
        f + 1 < h.frame_count
          ? duckdb::Load<irs::codecs::FrameMeta>(
              base + h.off_frames + (f + 1) * irs::codecs::kFrameMetaSize)
              .first_entry
          : h.entry_count;
      const auto first = row_in_group + frame.first_entry;
      const auto last = row_in_group + end - 1;
      EXPECT_EQ(first / STANDARD_VECTOR_SIZE, last / STANDARD_VECTOR_SIZE)
        << "rows " << first << ".." << last;
      EXPECT_LE(frame.raw_len, irs::codecs::kZstdFrameBytes);
      whole_batches += end - frame.first_entry == STANDARD_VECTOR_SIZE;
      split_batches +=
        first % STANDARD_VECTOR_SIZE != 0 && f != 0 && first % kRowGroup != 0;
    }
    row_in_group = (row_in_group + block.tuple_count) % kRowGroup;
  }
  EXPECT_NE(whole_batches, 0u);
  EXPECT_NE(split_batches, 0u);
}

TEST_F(ColCodecsTest, ZstdTextWithoutALevelCompressesAtLevelThree) {
  const Value values = [](uint64_t g) -> std::optional<std::string> {
    return absl::StrCat("https://shop", g % 97, ".example.org/item?id=", g,
                        "&ref=", g % 13 * 7919);
  };
  const auto blocks = [&](uint8_t level) {
    const auto path =
      test_dir() / absl::StrCat("col_codecs_zstd_level_", level);
    std::filesystem::create_directories(path);
    tests::IndexDir dir{Db(), path.string()};
    Write(dir, COMPRESSION_ZSTD, {.compression_level = level}, 20000,
          DEFAULT_ROW_GROUP_SIZE, values);
    std::string file;
    {
      std::ifstream in{path / irs::FileName(kSeg, irs::kColFile),
                       std::ios::binary};
      file.assign(std::istreambuf_iterator<char>{in}, {});
    }
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    std::string out;
    for (const auto& block : col->DataBlocks()) {
      const auto h =
        irs::codecs::Header::Parse(reinterpret_cast<duckdb::const_data_ptr_t>(
                                     file.data() + block.file_offset),
                                   block.byte_size, block.codec->type);
      out.append(file, block.file_offset + h.off_data, h.data_size);
    }
    return out;
  };
  const auto unset = blocks(0);
  EXPECT_EQ(unset, blocks(3));
  EXPECT_NE(unset, blocks(1));
}

TEST_F(ColCodecsTest, RowFiltersOfEveryRowKeepTheSurvivorsInOrder) {
  constexpr duckdb::idx_t kCount = STANDARD_VECTOR_SIZE;
  duckdb::Connection con{_db};
  duckdb::Vector values{duckdb::LogicalType::BIGINT, kCount};
  auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(values);
  auto& validity = duckdb::FlatVector::ValidityMutable(values);
  for (duckdb::idx_t i = 0; i < kCount; ++i) {
    data[i] = static_cast<int64_t>(i % 10);
    if (i % 37 == 0) {
      validity.SetInvalid(i);
    }
  }
  duckdb::FlatVector::SetSize(values, kCount);
  using Cmp = duckdb::ExpressionType;
  const auto compare = [](Cmp cmp, int64_t key) {
    return duckdb::BoundComparisonExpression::Create(
      cmp,
      std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::BIGINT, 0),
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value::BIGINT(key)));
  };
  const auto check = [&](const duckdb::Expression& expression,
                         const auto& holds) {
    const duckdb::ExpressionFilter filter{expression.Copy()};
    auto state = duckdb::TableFilterState::Initialize(*con.context, filter);
    for (const duckdb::idx_t count : {kCount, duckdb::idx_t{1000}}) {
      for (const duckdb::idx_t every : {duckdb::idx_t{1}, duckdb::idx_t{3}}) {
        SCOPED_TRACE(absl::StrCat(expression.ToString(), ", ", count,
                                  " rows, every ", every));
        duckdb::SelectionVector sel{kCount};
        duckdb::idx_t offered = 0;
        for (duckdb::idx_t row = 0; row < count; row += every) {
          sel.set_index(offered++, row);
        }
        duckdb::idx_t kept = offered;
        ASSERT_EQ(irs::codecs::FilterRows(sel, values, *state, count, kept),
                  kept);
        duckdb::idx_t next = 0;
        for (duckdb::idx_t row = 0; row < count; ++row) {
          if (row % every == 0 && validity.RowIsValid(row) &&
              holds(data[row])) {
            ASSERT_LT(next, kept);
            ASSERT_EQ(sel.get_index(next++), row);
          }
        }
        ASSERT_EQ(next, kept);
      }
    }
  };
  check(*compare(Cmp::COMPARE_EQUAL, 3), [](int64_t v) { return v == 3; });
  check(*compare(Cmp::COMPARE_GREATERTHANOREQUALTO, 0),
        [](int64_t v) { return v >= 0; });
  check(*compare(Cmp::COMPARE_EQUAL, 99), [](int64_t v) { return v == 99; });
  check(*compare(Cmp::COMPARE_NOTEQUAL, 3), [](int64_t v) { return v != 3; });
  check(
    duckdb::BoundConjunctionExpression{
      Cmp::CONJUNCTION_AND, compare(Cmp::COMPARE_GREATERTHANOREQUALTO, 2),
      compare(Cmp::COMPARE_LESSTHANOREQUALTO, 5)},
    [](int64_t v) { return v >= 2 && v <= 5; });
  check(duckdb::BoundConjunctionExpression{Cmp::CONJUNCTION_OR,
                                           compare(Cmp::COMPARE_EQUAL, 1),
                                           compare(Cmp::COMPARE_EQUAL, 7)},
        [](int64_t v) { return v == 1 || v == 7; });
  duckdb::BoundOperatorExpression not_null{Cmp::OPERATOR_IS_NOT_NULL,
                                           duckdb::LogicalType::BOOLEAN};
  not_null.GetChildrenMutable().push_back(
    std::make_unique<duckdb::BoundReferenceExpression>(
      duckdb::LogicalType::BIGINT, 0));
  check(not_null, [](int64_t) { return true; });
}
