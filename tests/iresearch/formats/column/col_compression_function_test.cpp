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
#include <cstring>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/formats/column/codecs/codec_type.hpp>
#include <iresearch/formats/column/codecs/compression_function.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/codecs/text/string_layout.hpp>
#include <iresearch/formats/column/codecs/text/string_tuning.hpp>
#include <iresearch/formats/column/codecs/tuning.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/internal/write_context.hpp>
#include <iresearch/formats/column/list_ingest.hpp>
#include <iresearch/index/column_info.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "index_dir.hpp"
#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

using enum duckdb::CompressionType;
using irs::codecs::ColumnDataCheckpointData;

constexpr uint64_t kRows = 100;
constexpr uint64_t kManyRows = 16384;
constexpr irs::field_id kField = 1;

uint64_t Mix(uint64_t g) noexcept {
  g += 0x9E3779B97F4A7C15ULL;
  g = (g ^ (g >> 30)) * 0xBF58476D1CE4E5B9ULL;
  g = (g ^ (g >> 27)) * 0x94D049BB133111EBULL;
  return g ^ (g >> 31);
}

class FlushedBlocks {
 public:
  explicit FlushedBlocks(const duckdb::LogicalType& type) : _type{type} {}

  void Add(const irs::codecs::Codec& codec, duckdb::BaseStatistics stats,
           uint64_t rows, std::string_view bytes, std::string_view shared) {
    if (rows == 0) {
      return;
    }
    if (!shared.empty() && shared != _shared) {
      _shared_offset = Append(shared);
      _shared = shared;
    }
    auto& block = _blocks.emplace_back(irs::ColumnBlockMeta{
      .statistics = std::move(stats),
      .tuple_count = rows,
      .codec = &codec,
    });
    if (!bytes.empty()) {
      block.file_offset = Append(bytes);
      block.byte_size = bytes.size();
      if (!shared.empty()) {
        block.shared_offset = _shared_offset;
        block.shared_size = shared.size();
      }
    }
  }

  template<typename Self>
  auto& Blocks(this Self& self) noexcept {
    return self._blocks;
  }

  irs::SegmentReader Open(const tests::IndexDir& dir) {
    constexpr std::string_view kFile = "blocks";
    {
      auto out = dir.Create(kFile);
      out->WriteData(reinterpret_cast<const irs::byte_type*>(_file.data()),
                     _file.size());
      out->Close();
    }
    irs::SegmentMeta footer{TestAccount()};
    irs::ColumnMeta meta;
    meta.id = kField;
    meta.type = _type;
    meta.data = irs::MakeArray<irs::ColumnBlockMeta>(
      footer.arena, _blocks.size(),
      [&](size_t i) { return std::move(_blocks[i]); });
    _blocks.clear();
    footer.columns = irs::MakeArray<irs::ColumnMeta>(
      footer.arena, 1, [&](size_t) { return std::move(meta); });
    return irs::SegmentReader{
      TestAccount(), dir.Db(),
      dir.Open(kFile, duckdb::MappedFileAccess::SEQUENTIAL), std::move(footer)};
  }

 private:
  uint64_t Append(std::string_view bytes) {
    _file.resize(duckdb::AlignValue<size_t, 8>(_file.size()), '\0');
    const auto at = _file.size();
    _file.append(bytes);
    return at;
  }

  duckdb::LogicalType _type;
  std::vector<irs::ColumnBlockMeta> _blocks;
  std::string _file;
  std::string _shared;
  uint64_t _shared_offset = 0;
};

class Rows {
 public:
  Rows(const duckdb::LogicalType& type, std::vector<duckdb::Value> values)
    : _type{type}, _values{std::move(values)} {
    for (uint64_t pos = 0; pos < _values.size();) {
      const auto take =
        std::min<duckdb::idx_t>(_values.size() - pos, STANDARD_VECTOR_SIZE);
      auto& v = _vectors.emplace_back(type, STANDARD_VECTOR_SIZE);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        v.SetValue(k, _values[pos + k]);
      }
      duckdb::FlatVector::SetSize(v, take);
      pos += take;
    }
    for (const auto& v : _vectors) {
      _chunks.push_back(irs::RefChunk(v, v.size()));
    }
  }

  const duckdb::LogicalType& Type() const noexcept { return _type; }
  std::span<const irs::WriteChunk> Chunks() const noexcept { return _chunks; }
  uint64_t Count() const noexcept { return _values.size(); }

  void ExpectReadBack(irs::SegmentReader& r) const {
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    ASSERT_EQ(col->RowCount(), _values.size());
    auto state = col->InitScan(r.Ctx());
    for (uint64_t pos = 0; pos < _values.size();) {
      const auto take =
        std::min<duckdb::idx_t>(_values.size() - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector out{col->Type(), STANDARD_VECTOR_SIZE};
      col->Scan(state, out, take);
      for (duckdb::idx_t k = 0; k < take; ++k) {
        ASSERT_TRUE(
          duckdb::Value::NotDistinctFrom(out.GetValue(k), _values[pos + k]))
          << "row " << pos + k << ": " << out.GetValue(k).ToString()
          << " != " << _values[pos + k].ToString();
      }
      pos += take;
    }
    irs::ColumnReader::PointReader reader{r, *col, TestAlloc()};
    duckdb::Vector one{col->Type(), 1};
    for (uint64_t g = _values.size(); g-- > 0;) {
      if (g % 37 != 0 && g + 1 != _values.size()) {
        continue;
      }
      duckdb::FlatVector::ValidityMutable(one).Reset();
      ASSERT_EQ(reader.FetchRow(g, one, 0), !_values[g].IsNull()) << g;
      if (!_values[g].IsNull()) {
        ASSERT_TRUE(duckdb::Value::NotDistinctFrom(one.GetValue(0), _values[g]))
          << "row " << g;
      }
    }
  }

 private:
  duckdb::LogicalType _type;
  std::vector<duckdb::Value> _values;
  std::vector<duckdb::Vector> _vectors;
  std::vector<irs::WriteChunk> _chunks;
};

class ColCompressionFunctionTest : public ::testing::Test {
 protected:
  void SetUp() override {
    Fill(kRows, [](uint64_t i) { return static_cast<int64_t>(i); });
  }

  template<typename Value>
  void Fill(uint64_t rows, Value&& value) {
    _values =
      std::make_unique<duckdb::Vector>(duckdb::LogicalType::BIGINT, rows);
    _values->SetVectorType(duckdb::VectorType::FLAT_VECTOR);
    auto* data = duckdb::FlatVector::GetDataMutable<int64_t>(*_values);
    for (uint64_t i = 0; i < rows; ++i) {
      data[i] = value(i);
    }
    duckdb::FlatVector::SetSize(*_values, rows);
    _chunks.clear();
    _chunks.push_back(irs::RefChunk(*_values, rows));
  }

  template<typename Valid>
  void FillValidity(uint64_t rows, Valid&& valid) {
    _values =
      std::make_unique<duckdb::Vector>(duckdb::LogicalType::TINYINT, rows);
    _values->SetVectorType(duckdb::VectorType::FLAT_VECTOR);
    auto& validity = duckdb::FlatVector::ValidityMutable(*_values);
    validity.Reset(rows);
    for (uint64_t i = 0; i < rows; ++i) {
      if (!valid(i)) {
        validity.SetInvalid(i);
      }
    }
    duckdb::FlatVector::SetSize(*_values, rows);
    _chunks.clear();
    _chunks.push_back(irs::RefChunk(*_values, rows));
  }

  std::vector<duckdb::CompressionType> Blocks(
    const duckdb::LogicalType& type, duckdb::CompressionType method,
    irs::WriteTier tier, irs::codecs::CodecSet disabled = {}) {
    tests::WriteScratch scratch{*_db.instance, TestEnv::MemoryRoot()};
    auto& ctx = scratch.Ctx();
    std::vector<duckdb::CompressionType> blocks;
    const auto flush = [&](const irs::codecs::Codec& codec,
                           duckdb::BaseStatistics, uint64_t, std::string_view,
                           std::string_view) { blocks.push_back(codec.type); };
    ColumnDataCheckpointData data{
      .type = type,
      .ctx = &ctx,
      .alloc = TestAlloc(),
      .flush = flush,
      .params = {.tier = tier},
      .tuning = _tuning,
      .disabled = disabled,
      .rows = {_chunks, _values->size()},
    };
    irs::codecs::Compress(method, data);
    return blocks;
  }

  duckdb::CompressionType CompressAs(duckdb::CompressionType method,
                                     irs::WriteTier tier,
                                     irs::codecs::CodecSet disabled = {}) {
    const auto blocks =
      Blocks(duckdb::LogicalType::BIGINT, method, tier, disabled);
    return blocks.empty() ? COMPRESSION_AUTO : blocks.back();
  }

  const irs::codecs::Hint& HintOf(duckdb::CompressionType type) const noexcept {
    return _tuning.hints[irs::codecs::CodecIndex(type)];
  }

  template<typename Run>
  void Checkpoint(const duckdb::LogicalType& type, const Rows& rows,
                  irs::ColCodecParams params, irs::codecs::CodecSet disabled,
                  bool contested, FlushedBlocks& blocks, Run&& run) {
    tests::WriteScratch scratch{*_db.instance, TestEnv::MemoryRoot()};
    auto& ctx = scratch.Ctx();
    const auto flush = [&](const irs::codecs::Codec& codec,
                           duckdb::BaseStatistics stats, uint64_t count,
                           std::string_view bytes, std::string_view shared) {
      blocks.Add(codec, std::move(stats), count, bytes, shared);
    };
    irs::codecs::ColumnTuning tuning;
    ColumnDataCheckpointData data{
      .type = type,
      .ctx = &ctx,
      .alloc = TestAlloc(),
      .flush = flush,
      .params = params,
      .tuning = tuning,
      .disabled = disabled,
      .contested = contested,
      .rows = {rows.Chunks(), rows.Count()},
    };
    run(data);
  }

  void ExpectReadBack(FlushedBlocks& blocks, const Rows& rows) {
    tests::IndexDir dir{*_db.instance, TestEnv::MemoryRoot()};
    auto r = blocks.Open(dir);
    rows.ExpectReadBack(r);
  }

  duckdb::DuckDB _db = ::tests::NewInstance();
  std::unique_ptr<duckdb::Vector> _values;
  std::vector<irs::WriteChunk> _chunks;
  irs::codecs::ColumnTuning _tuning;
};

std::vector<duckdb::Value> RepeatedUrls(uint64_t rows, uint64_t distinct) {
  std::vector<duckdb::Value> values;
  values.reserve(rows);
  for (uint64_t g = 0; g < rows; ++g) {
    const auto k = Mix(g) % distinct;
    values.emplace_back(absl::StrCat("https://example.org/catalog/",
                                     Mix(k) % 100003, "/item/", k));
  }
  return values;
}

TEST_F(ColCompressionFunctionTest,
       NamedOnlyTextCodecsContestedAsAutosCandidatesReadBack) {
  const duckdb::LogicalType type = duckdb::LogicalType::VARCHAR;
  const Rows rows{type, RepeatedUrls(30000, 2000)};
  irs::codecs::CodecSet disabled;
  disabled.set(std::to_underlying(COMPRESSION_DICT_FSST));
  disabled.set(std::to_underlying(COMPRESSION_DICT_LZ4));
  const auto& window =
    *irs::codecs::GetCodec(COMPRESSION_FSST, type.InternalType());
  struct Variant {
    uint8_t level;
    uint8_t option;
  };
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    for (const auto named :
         {COMPRESSION_ZSTD, COMPRESSION_COL_FSST12, COMPRESSION_COL_FSST_PLUS,
          COMPRESSION_COL_ONPAIR, COMPRESSION_DICT_ZSTD,
          COMPRESSION_COL_DICT_FSST12, COMPRESSION_COL_DICT_FSST_PLUS,
          COMPRESSION_COL_DICT_ONPAIR}) {
      const auto& codec = *irs::codecs::GetCodec(named, type.InternalType());
      ASSERT_EQ(codec.compression.size(), 1);
      const auto& fn = codec.compression.front();
      std::vector<Variant> variants{{0, 0}};
      if (fn.estimate) {
        const uint8_t high = irs::codecs::MaxLevel(named) / 2 + 2;
        for (const uint8_t level : {uint8_t{1}, high}) {
          for (const uint8_t option :
               {uint8_t{0}, irs::codecs::text::kSorted,
                irs::codecs::text::kWide,
                static_cast<uint8_t>(irs::codecs::text::kSorted |
                                     irs::codecs::text::kWide)}) {
            variants.push_back({level, option});
          }
        }
      }
      for (const bool after_another : {false, true}) {
        SCOPED_TRACE(testing::Message()
                     << duckdb::CompressionTypeToString(named) << " tier "
                     << magic_enum::enum_name(tier) << " after another "
                     << after_another);
        FlushedBlocks blocks{type};
        Checkpoint(
          type, rows, {.tier = tier}, disabled, true, blocks,
          [&](ColumnDataCheckpointData& data) {
            if (after_another) {
              EXPECT_LT(
                window.compression.front().analyze(data, irs::codecs::kNoScore),
                irs::codecs::kNoScore);
            }
            const auto hand = [&](const Variant& variant) {
              data.params.compression_level = variant.level;
              data.option = variant.option;
            };
            for (const auto& variant : variants) {
              hand(variant);
              if (fn.estimate) {
                const auto estimate = fn.estimate(data);
                EXPECT_GT(estimate, 0.0);
                EXPECT_LT(estimate, 1.0);
              }
            }
            for (const auto& variant : variants) {
              hand(variant);
              const auto score = fn.analyze(data, irs::codecs::kNoScore);
              EXPECT_GT(score, 0.0);
              EXPECT_LT(score, 1.0);
            }
            hand(variants.back());
            EXPECT_TRUE(fn.compress(codec, data));
          });
        ASSERT_FALSE(blocks.Blocks().empty());
        for (const auto& block : blocks.Blocks()) {
          EXPECT_EQ(block.codec->type, named);
        }
        ASSERT_NO_FATAL_FAILURE(ExpectReadBack(blocks, rows));
      }
    }
  }
}

std::vector<duckdb::Value> Steps(const duckdb::LogicalType& type, uint64_t rows,
                                 bool scattered = false) {
  std::vector<duckdb::Value> values;
  values.reserve(rows);
  for (uint64_t g = 0; g < rows; ++g) {
    const auto step =
      static_cast<int64_t>((scattered ? Mix(g / 5) : g / 5) % 40) - 20;
    switch (type.id()) {
      case duckdb::LogicalTypeId::FLOAT:
        values.push_back(duckdb::Value::FLOAT(static_cast<float>(step) / 4));
        break;
      case duckdb::LogicalTypeId::DOUBLE:
        values.push_back(duckdb::Value::DOUBLE(static_cast<double>(step) / 4));
        break;
      default:
        values.push_back(
          duckdb::Value::BIGINT(type.IsUnsigned() ? step + 20 : step)
            .DefaultCastAs(type));
    }
  }
  return values;
}

std::vector<duckdb::Value> WideHalves(const duckdb::LogicalType& type,
                                      uint64_t rows) {
  std::vector<duckdb::Value> values;
  values.reserve(rows);
  for (uint64_t g = 0; g < rows; ++g) {
    const uint64_t lower = Mix(g) & ((uint64_t{1} << 40) - 1);
    const auto upper = static_cast<int64_t>(g / 1000 % 3);
    values.push_back(type.id() == duckdb::LogicalTypeId::HUGEINT
                       ? duckdb::Value::HUGEINT(duckdb::hugeint_t{upper, lower})
                       : duckdb::Value::UHUGEINT(duckdb::uhugeint_t{
                           static_cast<uint64_t>(upper), lower}));
  }
  return values;
}

TEST_F(ColCompressionFunctionTest,
       EveryVariantOfANumericCodecRefusesItsRowsOrReadsThemBack) {
  constexpr uint64_t kVariantRows = 5000;
  const auto sweep = [&](std::string_view name, const Rows& rows) {
    const auto& type = rows.Type();
    for (const auto named : irs::codecs::kCodecTypes) {
      if (named == COMPRESSION_AUTO || named == COMPRESSION_CONSTANT ||
          named == COMPRESSION_EMPTY) {
        continue;
      }
      const auto* codec = irs::codecs::GetCodec(named, type.InternalType());
      if (!codec) {
        continue;
      }
      for (size_t i = 0; i < codec->compression.size(); ++i) {
        SCOPED_TRACE(testing::Message()
                     << name << " " << duckdb::CompressionTypeToString(named)
                     << " variant " << i);
        const auto& fn = codec->compression[i];
        FlushedBlocks blocks{type};
        bool written = false;
        Checkpoint(type, rows, {}, {}, false, blocks,
                   [&](ColumnDataCheckpointData& data) {
                     if (fn.analyze) {
                       EXPECT_GE(fn.analyze(data, irs::codecs::kNoScore), 0.0);
                     }
                     written = fn.compress(*codec, data);
                   });
        if (!written) {
          EXPECT_TRUE(blocks.Blocks().empty());
          continue;
        }
        ASSERT_FALSE(blocks.Blocks().empty());
        ASSERT_NO_FATAL_FAILURE(ExpectReadBack(blocks, rows));
      }
    }
  };
  for (const duckdb::LogicalType type :
       {duckdb::LogicalType::TINYINT, duckdb::LogicalType::UTINYINT,
        duckdb::LogicalType::SMALLINT, duckdb::LogicalType::USMALLINT,
        duckdb::LogicalType::INTEGER, duckdb::LogicalType::UINTEGER,
        duckdb::LogicalType::BIGINT, duckdb::LogicalType::UBIGINT,
        duckdb::LogicalType::FLOAT, duckdb::LogicalType::DOUBLE,
        duckdb::LogicalType::HUGEINT, duckdb::LogicalType::UHUGEINT}) {
    sweep(absl::StrCat(type.ToString(), " steps"),
          Rows{type, Steps(type, kVariantRows)});
    sweep(absl::StrCat(type.ToString(), " scattered steps"),
          Rows{type, Steps(type, kVariantRows, true)});
    if (type.InternalType() == duckdb::PhysicalType::INT128 ||
        type.InternalType() == duckdb::PhysicalType::UINT128) {
      sweep(absl::StrCat(type.ToString(), " halves"),
            Rows{type, WideHalves(type, kVariantRows)});
    }
  }
}

TEST_F(ColCompressionFunctionTest,
       ADictionaryWhoseBoundAffordsLessThanOneValueOffersNothing) {
  const duckdb::LogicalType type = duckdb::LogicalType::BIGINT;
  const Rows rows{type, Steps(type, 5000)};
  const auto& codec =
    *irs::codecs::GetCodec(COMPRESSION_COL_DICT, type.InternalType());
  for (size_t i = 0; i < codec.compression.size(); ++i) {
    SCOPED_TRACE(i);
    FlushedBlocks blocks{type};
    Checkpoint(type, rows, {}, {}, false, blocks,
               [&](ColumnDataCheckpointData& data) {
                 EXPECT_EQ(codec.compression[i].analyze(data, 1e-9),
                           irs::codecs::kNoScore);
               });
    EXPECT_TRUE(blocks.Blocks().empty());
  }
}

TEST_F(ColCompressionFunctionTest, AlpCodecsOfferNothingForARowGroupOfNoRows) {
  for (const auto named : {COMPRESSION_ALP, COMPRESSION_ALPRD}) {
    for (const duckdb::LogicalType type :
         {duckdb::LogicalType::FLOAT, duckdb::LogicalType::DOUBLE}) {
      SCOPED_TRACE(absl::StrCat(duckdb::CompressionTypeToString(named), " ",
                                type.ToString()));
      const Rows rows{type, {}};
      const auto& codec = *irs::codecs::GetCodec(named, type.InternalType());
      const auto& fn = codec.compression.front();
      FlushedBlocks blocks{type};
      Checkpoint(type, rows, {}, {}, false, blocks,
                 [&](ColumnDataCheckpointData& data) {
                   EXPECT_EQ(fn.analyze(data, irs::codecs::kNoScore),
                             irs::codecs::kNoScore);
                   EXPECT_FALSE(fn.compress(codec, data));
                 });
      EXPECT_TRUE(blocks.Blocks().empty());
    }
  }
}

TEST_F(ColCompressionFunctionTest,
       AContestedWideDictionaryOfOneByteHighHalvesOffersAndWritesNothing) {
  const duckdb::LogicalType type = duckdb::LogicalType::HUGEINT;
  std::vector<duckdb::Value> values;
  values.reserve(5000);
  for (uint64_t g = 0; g < 5000; ++g) {
    values.push_back(duckdb::Value::HUGEINT(duckdb::hugeint_t{
      static_cast<int64_t>(g % 2), uint64_t{0x10000000} + g % 8 * 0x01000001}));
  }
  const Rows rows{type, std::move(values)};
  const auto& codec =
    *irs::codecs::GetCodec(COMPRESSION_COL_DICT, type.InternalType());
  const auto& fn = codec.compression.front();
  FlushedBlocks blocks{type};
  Checkpoint(
    type, rows, {}, {}, true, blocks, [&](ColumnDataCheckpointData& data) {
      EXPECT_EQ(fn.analyze(data, irs::codecs::kNoScore), irs::codecs::kNoScore);
      EXPECT_FALSE(fn.compress(codec, data));
    });
  EXPECT_TRUE(blocks.Blocks().empty());
}

TEST_F(ColCompressionFunctionTest,
       PlainZstdContestedOnMoreThanASegmentCutsItsTrialAndReadsBack) {
  const duckdb::LogicalType type = duckdb::LogicalType::VARCHAR;
  constexpr uint64_t kDistinct = 40000;
  std::vector<duckdb::Value> values;
  values.reserve(2 * kDistinct);
  for (uint64_t g = 0; g < 2 * kDistinct; ++g) {
    std::string s;
    for (uint64_t i = 0; i < 4; ++i) {
      absl::StrAppend(&s,
                      absl::Hex(Mix(g % kDistinct * 4 + i), absl::kZeroPad16));
    }
    values.emplace_back(std::move(s));
  }
  const Rows rows{type, std::move(values)};
  irs::codecs::CodecSet disabled;
  disabled.set(std::to_underlying(COMPRESSION_DICT_FSST));
  disabled.set(std::to_underlying(COMPRESSION_DICT_LZ4));
  const auto named = COMPRESSION_ZSTD;
  const auto& codec = *irs::codecs::GetCodec(named, type.InternalType());
  const auto& fn = codec.compression.front();
  FlushedBlocks blocks{type};
  Checkpoint(type, rows, {}, disabled, true, blocks,
             [&](ColumnDataCheckpointData& data) {
               EXPECT_LT(fn.analyze(data, irs::codecs::kNoScore),
                         irs::codecs::kNoScore);
               EXPECT_TRUE(fn.compress(codec, data));
             });
  ASSERT_GT(blocks.Blocks().size(), 1);
  for (const auto& block : blocks.Blocks()) {
    EXPECT_EQ(block.codec->type, named);
  }
  ASSERT_NO_FATAL_FAILURE(ExpectReadBack(blocks, rows));
}

TEST_F(ColCompressionFunctionTest,
       RunsOfFloatsEstimatedOverSeveralLeafFramesReadBack) {
  constexpr uint64_t kRunRows = 122880;
  for (const duckdb::LogicalType type :
       {duckdb::LogicalType::FLOAT, duckdb::LogicalType::DOUBLE}) {
    std::vector<duckdb::Value> values;
    values.reserve(kRunRows);
    for (uint64_t g = 0; g < kRunRows; ++g) {
      const auto run = static_cast<double>(g / 3);
      values.emplace_back(type.id() == duckdb::LogicalTypeId::FLOAT
                            ? duckdb::Value::FLOAT(static_cast<float>(run))
                            : duckdb::Value::DOUBLE(run));
    }
    const Rows rows{type, std::move(values)};
    for (const auto named :
         {COMPRESSION_COL_RLE_LZ4, COMPRESSION_COL_RLE_ZSTD}) {
      SCOPED_TRACE(absl::StrCat(duckdb::CompressionTypeToString(named), " ",
                                type.ToString()));
      const auto& codec = *irs::codecs::GetCodec(named, type.InternalType());
      ASSERT_EQ(codec.compression.size(), 1);
      const auto& fn = codec.compression.front();
      FlushedBlocks blocks{type};
      Checkpoint(type, rows, {}, {}, false, blocks,
                 [&](ColumnDataCheckpointData& data) {
                   EXPECT_LT(fn.analyze(data, irs::codecs::kNoScore),
                             irs::codecs::kNoScore);
                   EXPECT_TRUE(fn.compress(codec, data));
                 });
      ASSERT_FALSE(blocks.Blocks().empty());
      ASSERT_NO_FATAL_FAILURE(ExpectReadBack(blocks, rows));
    }
  }
}

TEST_F(ColCompressionFunctionTest,
       AnAlpVectorPackedAtSixtyFourBitsAnswersFiltersByItsValues) {
  constexpr uint32_t kCount = 32;
  constexpr uint32_t kVectorHeader = 13;
  constexpr uint32_t kPacked = kCount * sizeof(uint64_t);
  const duckdb::LogicalType type = duckdb::LogicalType::DOUBLE;
  std::vector<duckdb::Value> values;
  std::string vector(kVectorHeader, '\0');
  vector[12] = 64;
  for (uint32_t i = 0; i < kCount; ++i) {
    const uint64_t digit = i * 3 % kCount;
    values.push_back(duckdb::Value::DOUBLE(static_cast<double>(digit)));
    vector.append(reinterpret_cast<const char*>(&digit), sizeof(digit));
  }
  ASSERT_EQ(vector.size(), kVectorHeader + kPacked);
  const uint32_t start =
    sizeof(uint32_t) +
    (sizeof(uint32_t) - (sizeof(uint32_t) + kVectorHeader) % sizeof(uint32_t)) %
      sizeof(uint32_t);
  std::string segment(start, '\0');
  segment.append(vector);
  segment.append(reinterpret_cast<const char*>(&start), sizeof(start));
  const auto metadata_end = static_cast<uint32_t>(segment.size());
  std::memcpy(segment.data(), &metadata_end, sizeof(metadata_end));
  auto stats = duckdb::NumericStats::CreateEmpty(type);
  duckdb::NumericStats::SetMin<double>(stats, 0);
  duckdb::NumericStats::SetMax<double>(stats, kCount - 1);
  stats.SetHasNoNullFast();
  const Rows rows{type, values};
  FlushedBlocks blocks{type};
  blocks.Add(*irs::codecs::GetCodec(COMPRESSION_ALP, type.InternalType()),
             std::move(stats), kCount, segment, {});
  tests::IndexDir dir{*_db.instance, TestEnv::MemoryRoot()};
  auto r = blocks.Open(dir);
  ASSERT_NO_FATAL_FAILURE(rows.ExpectReadBack(r));
  const auto* col = r.Column(kField);
  duckdb::Connection con{_db};
  const duckdb::ExpressionFilter filter{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_LESSTHAN,
      duckdb::make_uniq<duckdb::BoundReferenceExpression>(type, 0),
      duckdb::make_uniq<duckdb::BoundConstantExpression>(
        duckdb::Value::DOUBLE(10)))};
  auto filter_state =
    duckdb::TableFilterState::Initialize(*con.context, filter);
  auto state = col->InitScan(r.Ctx());
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  for (duckdb::idx_t i = 0; i < kCount; ++i) {
    sel.set_index(i, i);
  }
  duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
  const auto kept =
    col->GatherFilter(state, 0, kCount, sel, kCount, filter, *filter_state,
                      irs::NullCheckKind::None, out);
  std::vector<duckdb::idx_t> want;
  for (uint32_t i = 0; i < kCount; ++i) {
    if (values[i].GetValue<double>() < 10) {
      want.push_back(i);
    }
  }
  ASSERT_EQ(kept, want.size());
  for (duckdb::idx_t k = 0; k < kept; ++k) {
    EXPECT_EQ(sel.get_index(k), want[k]);
    EXPECT_EQ(out.GetValue(want[k]).GetValue<double>(),
              values[want[k]].GetValue<double>());
  }
}

TEST_F(ColCompressionFunctionTest, UncompressedTextIsNeverScoredByAnalysis) {
  const duckdb::LogicalType type = duckdb::LogicalType::VARCHAR;
  const Rows rows{type, RepeatedUrls(1000, 10)};
  const auto& codec =
    *irs::codecs::GetCodec(COMPRESSION_UNCOMPRESSED, type.InternalType());
  FlushedBlocks blocks{type};
  Checkpoint(
    type, rows, {}, {}, true, blocks, [&](ColumnDataCheckpointData& data) {
      EXPECT_EQ(codec.compression.front().analyze(data, irs::codecs::kNoScore),
                irs::codecs::kNoScore);
      EXPECT_TRUE(codec.compression.front().compress(codec, data));
    });
  ASSERT_NO_FATAL_FAILURE(ExpectReadBack(blocks, rows));
}

TEST_F(ColCompressionFunctionTest,
       AnFsst12SegmentThatCarriesItsOwnSymbolTableReadsBack) {
  const duckdb::LogicalType type = duckdb::LogicalType::VARCHAR;
  const Rows rows{type, RepeatedUrls(5000, 700)};
  FlushedBlocks blocks{type};
  size_t segments = 0;
  tests::WriteScratch scratch{*_db.instance, TestEnv::MemoryRoot()};
  auto& ctx = scratch.Ctx();
  const auto flush = [&](const irs::codecs::Codec& codec,
                         duckdb::BaseStatistics stats, uint64_t count,
                         std::string_view bytes, std::string_view shared) {
    ASSERT_FALSE(shared.empty());
    auto h = duckdb::Load<irs::codecs::Header>(
      reinterpret_cast<duckdb::const_data_ptr_t>(bytes.data()));
    ASSERT_EQ(h.symtab_size, 0);
    std::string segment{bytes.substr(0, h.off_symtab)};
    segment.append(shared);
    segment.resize(duckdb::AlignValue<size_t, 8>(segment.size()), '\0');
    const auto off_data = segment.size();
    segment.append(bytes.substr(h.off_data, h.data_size));
    h.symtab_size = static_cast<uint32_t>(shared.size());
    h.off_data = static_cast<uint32_t>(off_data);
    std::memcpy(segment.data(), &h, sizeof(h));
    blocks.Add(codec, std::move(stats), count, segment, {});
    ++segments;
  };
  irs::codecs::ColumnTuning tuning;
  ColumnDataCheckpointData data{
    .type = type,
    .ctx = &ctx,
    .alloc = TestAlloc(),
    .flush = flush,
    .tuning = tuning,
    .rows = {rows.Chunks(), rows.Count()},
  };
  irs::codecs::Compress(COMPRESSION_COL_FSST12, data);
  ASSERT_NE(segments, 0);
  for (const auto& block : blocks.Blocks()) {
    ASSERT_EQ(block.codec->type, COMPRESSION_COL_FSST12);
    ASSERT_EQ(block.shared_size, 0);
  }
  ExpectReadBack(blocks, rows);
}

TEST(ColCodecTypeTest, EveryFormIsNamedByItsShapeAndLeaf) {
  size_t forms = 0;
  for (const auto type : irs::codecs::kCodecTypes) {
    if (!irs::codecs::IsForm(type)) {
      continue;
    }
    ++forms;
    EXPECT_EQ(irs::codecs::CodecOf(irs::codecs::ShapeOf(type),
                                   irs::codecs::LeafOf(type)),
              type)
      << duckdb::CompressionTypeToString(type);
  }
  EXPECT_EQ(forms, irs::codecs::kTextShapeForms +
                     (irs::codecs::kShapeCount - irs::codecs::kTextShapeCount) *
                       irs::codecs::kNumericLeafCount);
}

TEST_F(ColCompressionFunctionTest,
       ANamedCodecStoresARowGroupOfOneValueConstant) {
  Fill(kManyRows, [](uint64_t) { return int64_t{42}; });
  for (const auto named : {COMPRESSION_RLE, COMPRESSION_UNCOMPRESSED}) {
    EXPECT_EQ(CompressAs(named, irs::WriteTier::Flush), COMPRESSION_CONSTANT);
  }
  irs::codecs::CodecSet disabled;
  disabled.set(std::to_underlying(COMPRESSION_CONSTANT));
  EXPECT_EQ(CompressAs(COMPRESSION_RLE, irs::WriteTier::Flush, disabled),
            COMPRESSION_RLE);
}

TEST_F(ColCompressionFunctionTest,
       ABlockOfOneValueIsStoredConstantInARowGroupThatIsNot) {
  constexpr uint64_t kBlockRows = irs::codecs::kBlockSize / sizeof(int64_t);
  Fill(2 * kBlockRows, [](uint64_t i) {
    return i < kBlockRows ? int64_t{7} : static_cast<int64_t>(i);
  });
  EXPECT_EQ(Blocks(duckdb::LogicalType::BIGINT, COMPRESSION_UNCOMPRESSED,
                   irs::WriteTier::Flush),
            (std::vector{COMPRESSION_CONSTANT, COMPRESSION_UNCOMPRESSED}));
}

TEST_F(ColCompressionFunctionTest, AValidityRowGroupWithoutNullsIsStoredEmpty) {
  const duckdb::LogicalType type{duckdb::LogicalTypeId::VALIDITY};
  FillValidity(kManyRows, [](uint64_t) { return true; });
  for (const auto method :
       {COMPRESSION_AUTO, COMPRESSION_ROARING, COMPRESSION_UNCOMPRESSED}) {
    EXPECT_EQ(Blocks(type, method, irs::WriteTier::Flush),
              std::vector{COMPRESSION_EMPTY});
  }
  EXPECT_FALSE(irs::codecs::Writes(COMPRESSION_EMPTY, type.InternalType()));
}

TEST_F(ColCompressionFunctionTest, AValidityRowGroupOfNullsIsStoredConstant) {
  const duckdb::LogicalType type{duckdb::LogicalTypeId::VALIDITY};
  FillValidity(kManyRows, [](uint64_t) { return false; });
  for (const auto method :
       {COMPRESSION_AUTO, COMPRESSION_ROARING, COMPRESSION_UNCOMPRESSED}) {
    EXPECT_EQ(Blocks(type, method, irs::WriteTier::Flush),
              std::vector{COMPRESSION_CONSTANT});
  }
  FillValidity(kManyRows, [](uint64_t i) { return i == kManyRows / 2; });
  EXPECT_EQ(Blocks(type, COMPRESSION_ROARING, irs::WriteTier::Flush),
            std::vector{COMPRESSION_ROARING});
}

TEST_F(ColCompressionFunctionTest,
       AValidityBlockWithoutNullsIsStoredEmptyBesideOneWithNulls) {
  constexpr uint64_t kBlockRows = irs::codecs::kBlockSize /
                                  duckdb::ValidityMask::STANDARD_MASK_SIZE *
                                  STANDARD_VECTOR_SIZE;
  const duckdb::LogicalType type{duckdb::LogicalTypeId::VALIDITY};
  FillValidity(2 * kBlockRows, [](uint64_t i) { return i != kBlockRows + 5; });
  EXPECT_EQ(Blocks(type, COMPRESSION_UNCOMPRESSED, irs::WriteTier::Flush),
            (std::vector{COMPRESSION_EMPTY, COMPRESSION_UNCOMPRESSED}));
  FillValidity(2 * kBlockRows, [](uint64_t i) { return i < kBlockRows; });
  EXPECT_EQ(Blocks(type, COMPRESSION_UNCOMPRESSED, irs::WriteTier::Flush),
            (std::vector{COMPRESSION_EMPTY, COMPRESSION_CONSTANT}));
}

TEST_F(ColCompressionFunctionTest,
       AValidityBlockStoredEmptySaysItsRowsAreValid) {
  constexpr uint64_t kBlockRows = irs::codecs::kBlockSize /
                                  duckdb::ValidityMask::STANDARD_MASK_SIZE *
                                  STANDARD_VECTOR_SIZE;
  const duckdb::LogicalType type{duckdb::LogicalTypeId::VALIDITY};
  const auto empty_blocks = [&](duckdb::CompressionType method) {
    tests::WriteScratch scratch{*_db.instance, TestEnv::MemoryRoot()};
    uint64_t empty = 0;
    const auto flush = [&](const irs::codecs::Codec& codec,
                           duckdb::BaseStatistics stats, uint64_t,
                           std::string_view, std::string_view) {
      if (codec.type != COMPRESSION_EMPTY) {
        return;
      }
      ++empty;
      EXPECT_FALSE(stats.CanHaveNull());
      EXPECT_TRUE(stats.CanHaveNoNull());
    };
    ColumnDataCheckpointData data{
      .type = type,
      .ctx = &scratch.Ctx(),
      .alloc = TestAlloc(),
      .flush = flush,
      .params = {.tier = irs::WriteTier::Flush},
      .tuning = _tuning,
      .rows = {_chunks, _values->size()},
    };
    irs::codecs::Compress(method, data);
    return empty;
  };
  FillValidity(kManyRows, [](uint64_t) { return true; });
  EXPECT_EQ(empty_blocks(COMPRESSION_AUTO), 1);
  FillValidity(2 * kBlockRows, [](uint64_t i) { return i != kBlockRows + 5; });
  EXPECT_EQ(empty_blocks(COMPRESSION_UNCOMPRESSED), 1);
}

TEST_F(ColCompressionFunctionTest,
       AValidityRowGroupReadThroughASelectionStoresWhatItsFlatCopyStores) {
  const duckdb::LogicalType type{duckdb::LogicalTypeId::VALIDITY};
  const auto valid = [](uint64_t i) { return i % 7 != 3 && i % 64 != 5; };
  struct Stored {
    std::string bytes;
    bool has_null = false;
    bool has_valid = false;
  };
  const auto store = [&] {
    Stored stored;
    tests::WriteScratch scratch{*_db.instance, TestEnv::MemoryRoot()};
    auto& ctx = scratch.Ctx();
    const auto flush = [&](const irs::codecs::Codec& codec,
                           duckdb::BaseStatistics stats, uint64_t,
                           std::string_view bytes, std::string_view) {
      EXPECT_EQ(codec.type, COMPRESSION_UNCOMPRESSED);
      stored.bytes.append(bytes);
      stored.has_null = stored.has_null || stats.CanHaveNull();
      stored.has_valid = stored.has_valid || stats.CanHaveNoNull();
    };
    irs::codecs::ColumnTuning tuning;
    ColumnDataCheckpointData data{
      .type = type,
      .ctx = &ctx,
      .alloc = TestAlloc(),
      .flush = flush,
      .tuning = tuning,
      .rows = {_chunks, kManyRows},
    };
    const auto& codec =
      *irs::codecs::GetCodec(COMPRESSION_UNCOMPRESSED, type.InternalType());
    EXPECT_TRUE(codec.compression.front().compress(codec, data));
    return stored;
  };
  FillValidity(kManyRows, [&](uint64_t i) { return valid(kManyRows - 1 - i); });
  const auto flat = store();
  EXPECT_TRUE(flat.has_null);
  EXPECT_TRUE(flat.has_valid);
  FillValidity(kManyRows, valid);
  duckdb::SelectionVector reversed{kManyRows};
  for (uint64_t i = 0; i < kManyRows; ++i) {
    reversed.set_index(i, kManyRows - 1 - i);
  }
  const duckdb::Vector selected{*_values, reversed, kManyRows};
  ASSERT_EQ(selected.GetVectorType(), duckdb::VectorType::DICTIONARY_VECTOR);
  _chunks.clear();
  _chunks.push_back(irs::RefChunk(selected, kManyRows));
  const auto through = store();
  EXPECT_EQ(through.bytes, flat.bytes);
  EXPECT_EQ(through.has_null, flat.has_null);
  EXPECT_EQ(through.has_valid, flat.has_valid);
}

TEST_F(ColCompressionFunctionTest, AutoStoresAConstantRowGroupConstant) {
  Fill(kManyRows, [](uint64_t) { return int64_t{42}; });
  EXPECT_EQ(CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge),
            COMPRESSION_CONSTANT);
  EXPECT_EQ(HintOf(COMPRESSION_ZSTD).forced, 0u);
  irs::codecs::CodecSet disabled;
  disabled.set(std::to_underlying(COMPRESSION_CONSTANT));
  EXPECT_NE(CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge, disabled),
            COMPRESSION_CONSTANT);
}

TEST_F(ColCompressionFunctionTest, ADisabledCodecIsNeitherPickedNorReused) {
  const auto held = CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge);
  ASSERT_EQ(CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge), held);
  irs::codecs::CodecSet disabled;
  disabled.set(std::to_underlying(held));
  const auto next =
    CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge, disabled);
  EXPECT_NE(next, held);
  disabled.set(std::to_underlying(next));
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    const auto again = CompressAs(COMPRESSION_AUTO, tier, disabled);
    EXPECT_FALSE(disabled.test(std::to_underlying(again)))
      << duckdb::CompressionTypeToString(again);
  }
}

TEST_F(ColCompressionFunctionTest, ANamedCodecWritesItsOwnLeafAfterAnother) {
  EXPECT_EQ(CompressAs(COMPRESSION_LZ4, irs::WriteTier::Merge),
            COMPRESSION_LZ4);
  EXPECT_EQ(CompressAs(COMPRESSION_LZ4, irs::WriteTier::Merge),
            COMPRESSION_LZ4);
  EXPECT_EQ(CompressAs(COMPRESSION_ZSTD, irs::WriteTier::Merge),
            COMPRESSION_ZSTD);
}

TEST_F(ColCompressionFunctionTest, AutoDoesNotOfferALeafItsTierDoesNotList) {
  EXPECT_EQ(CompressAs(COMPRESSION_ZSTD, irs::WriteTier::Flush),
            COMPRESSION_ZSTD);
  EXPECT_EQ(CompressAs(COMPRESSION_ZSTD, irs::WriteTier::Flush),
            COMPRESSION_ZSTD);
  EXPECT_NE(CompressAs(COMPRESSION_AUTO, irs::WriteTier::Flush),
            COMPRESSION_ZSTD);
}

TEST_F(ColCompressionFunctionTest,
       ACandidateFarFromWinningStaysOutUntilItsHintIsOld) {
  Fill(kManyRows, [](uint64_t i) { return static_cast<int64_t>(i); });
  const auto& zstd = HintOf(COMPRESSION_ZSTD);
  const auto& dict = HintOf(COMPRESSION_COL_DICT);
  const auto first = CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge);
  EXPECT_EQ(first, COMPRESSION_BITPACKING);
  ASSERT_EQ(zstd.forced, 1u);
  ASSERT_EQ(dict.forced, 1u);
  const auto remembered = zstd.score;
  for (unsigned age = 1; age <= irs::codecs::kOldHint; ++age) {
    EXPECT_EQ(CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge), first);
    EXPECT_EQ(zstd.forced, 1u);
    EXPECT_EQ(dict.forced, 1u);
    EXPECT_EQ(zstd.score, remembered);
  }
  EXPECT_EQ(CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge), first);
  EXPECT_EQ(zstd.forced, irs::codecs::kOldHint + 2);
  EXPECT_EQ(dict.forced, irs::codecs::kOldHint + 2);
}

TEST_F(ColCompressionFunctionTest,
       ACandidateMeasuresAgainWhenTheRowGroupMoves) {
  Fill(kManyRows, [](uint64_t i) { return static_cast<int64_t>(i % 1000); });
  CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge);
  CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge);
  const auto& hint = HintOf(COMPRESSION_COL_RLE_ZSTD);
  ASSERT_NE(hint.forced, 0u);
  const auto features = hint.features;
  Fill(kManyRows,
       [](uint64_t i) { return static_cast<int64_t>(i / 64 % 1000); });
  CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge);
  EXPECT_NE(hint.features, features);
}

TEST_F(ColCompressionFunctionTest, TheWinnerIsMeasuredInItsOwnRowGroup) {
  Fill(kManyRows, [](uint64_t i) {
    return static_cast<int64_t>((i * 2654435761ULL) % 7919 * 1000003);
  });
  const auto winner = CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge);
  ASSERT_NE(HintOf(winner).forced, 0u)
    << duckdb::CompressionTypeToString(winner);
  for (int rg = 0; rg < 4; ++rg) {
    EXPECT_EQ(CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge), winner);
    EXPECT_LT(HintOf(winner).score, irs::codecs::kNoScore);
  }
}

TEST_F(ColCompressionFunctionTest, ACandidateThatWasNotMeasuredIsNotStored) {
  Fill(kManyRows, [](uint64_t i) { return static_cast<int64_t>(i); });
  ASSERT_EQ(CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge),
            COMPRESSION_BITPACKING);
  auto& zstd = _tuning.hints[irs::codecs::CodecIndex(COMPRESSION_ZSTD)];
  ASSERT_NE(zstd.forced, 0u);
  const auto close = HintOf(COMPRESSION_BITPACKING).score * 0.99;
  zstd.score = close;
  EXPECT_EQ(CompressAs(COMPRESSION_AUTO, irs::WriteTier::Merge),
            COMPRESSION_BITPACKING);
  EXPECT_EQ(zstd.score, close);
}

TEST(ColHintTest, TheShiftIsTheLargestRatioBetweenThenAndNow) {
  using irs::codecs::Features;
  using irs::codecs::Shift;
  EXPECT_EQ(Shift(Features{8, 0.5F, 0}, Features{8, 0.5F, 0}), 1.0);
  EXPECT_DOUBLE_EQ(Shift(Features{8, 0.5F, 0}, Features{16, 0.5F, 0}), 2.0);
  EXPECT_DOUBLE_EQ(Shift(Features{8, 0.25F, 0}, Features{6, 0.5F, 0}), 2.0);
  EXPECT_EQ(Shift(Features{8, 0, 0}, Features{8, 0.5F, 0}),
            irs::codecs::kNoScore);
}

TEST(ColHintTest, AShiftBelowTheLeastOneDoesNotCount) {
  using irs::codecs::Features;
  using irs::codecs::Hint;
  using irs::codecs::Measures;
  const Hint hint{.features = {10, 0.5F, 0}, .score = 1.0, .forced = 1};
  EXPECT_FALSE(Measures(hint, 0.95, Features{14, 0.5F, 0}, 1.5));
  EXPECT_TRUE(Measures(hint, 0.95, Features{16, 0.5F, 0}, 1.5));
  EXPECT_TRUE(Measures(hint, 0.95, Features{14, 0.5F, 0}, 1.0));

  const Hint nothing{.features = {10, 0.5F, 0}, .forced = 1};
  EXPECT_FALSE(Measures(nothing, 0.95, Features{12, 0.5F, 0}, 1.5));
  EXPECT_TRUE(Measures(nothing, 0.95, Features{15, 0.5F, 0}, 1.5));
  EXPECT_TRUE(Measures(nothing, 0.95, Features{12, 0.5F, 0}, 1.1));
}

TEST(ColHintTest, ACandidateIsAskedAgainOnceItsLastForcedAskIsOld) {
  using irs::codecs::Forgotten;
  using irs::codecs::Hint;
  using irs::codecs::kOldHint;
  EXPECT_TRUE(Forgotten(Hint{}, 1));
  const Hint hint{.forced = 3};
  EXPECT_FALSE(Forgotten(hint, 3));
  EXPECT_FALSE(Forgotten(hint, 3 + kOldHint));
  EXPECT_TRUE(Forgotten(hint, 3 + kOldHint + 1));
}

TEST(ColHintTest, AFormMeasuresWhenItsCreditedAnswerWouldWin) {
  using irs::codecs::kNoScore;
  using irs::codecs::Measures;
  EXPECT_TRUE(Measures(0.9, 1.0, 1.0, 1.0));
  EXPECT_FALSE(Measures(1.0, 1.0, 1.0, 1.0));
  EXPECT_FALSE(Measures(0.99, 1.0, 1.0, 1.0));
  EXPECT_TRUE(Measures(1.5, 1.0, 1.6, 1.0));
  EXPECT_FALSE(Measures(1.5, 1.0, 1.4, 1.0));
  EXPECT_FALSE(Measures(1.5, 1.0, 1.6, 2.0));
  EXPECT_TRUE(Measures(100.0, kNoScore, 1.0, 1.0));
  EXPECT_TRUE(Measures(100.0, 1.0, kNoScore, 1.0));
}

TEST(ColHintTest, AFormWithNothingToOfferLooksAgainOnceTheRowGroupMoves) {
  using irs::codecs::kNoScore;
  using irs::codecs::Measures;
  EXPECT_FALSE(Measures(kNoScore, 1.0, 1.0, 1.1));
  EXPECT_FALSE(Measures(kNoScore, 1.0, 1.05, 1.1));
  EXPECT_TRUE(Measures(kNoScore, 1.0, 1.1, 1.1));
  EXPECT_FALSE(Measures(kNoScore, 1.0, 1.2, 1.5));
  EXPECT_TRUE(Measures(kNoScore, kNoScore, 1.0, 1.1));
}

TEST_F(ColCompressionFunctionTest, ACodecIsWritableWhenItMayBeNamedForAType) {
  const auto bigint = duckdb::PhysicalType::INT64;
  EXPECT_TRUE(irs::codecs::Writes(COMPRESSION_RLE, bigint));
  EXPECT_FALSE(irs::codecs::Writes(COMPRESSION_AUTO, bigint));
  EXPECT_FALSE(irs::codecs::Writes(COMPRESSION_CONSTANT, bigint));
  EXPECT_FALSE(irs::codecs::Writes(COMPRESSION_FSST, bigint));
}

}  // namespace
