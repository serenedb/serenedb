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
#include <iresearch/common/enums/compression_type.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/formats/column/codecs/numeric/numeric_layout.hpp>
#include <iresearch/formats/column/codecs/numeric/plain.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "formats/column/support/numeric_codecs.hpp"

namespace sdb::test {
namespace {

using namespace ::tests::numeric_codecs;
using enum duckdb::CompressionType;

class ColNumericCodecFilterTest : public ColNumericCodecTest {
 protected:
  duckdb::DatabaseInstance& _db = irs::Runtime::Get().Db();
};

TEST_F(ColNumericCodecFilterTest,
       FiltersOnWholeWideValueDictionariesMatchTheValues) {
  constexpr uint64_t kRows = 3 * STANDARD_VECTOR_SIZE + 100;
  const Gen few = [](uint64_t g) -> std::optional<int64_t> {
    return static_cast<int64_t>(Mix(Mix(g) % 300));
  };
  const auto type = duckdb::LogicalType::UUID;
  tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
  Write(dir, type, {}, kRows, kRows, few, COMPRESSION_COL_DICT);
  ASSERT_EQ(SegmentInfo(dir, "wide"), std::vector<std::string>{"entries"});
  duckdb::Connection con{_db};
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  using Cmp = duckdb::ExpressionType;
  const auto holds = [](Cmp cmp, const duckdb::Value& v,
                        const duckdb::Value& key) {
    switch (cmp) {
      case Cmp::COMPARE_EQUAL:
        return v == key;
      case Cmp::COMPARE_NOTEQUAL:
        return v != key;
      case Cmp::COMPARE_LESSTHAN:
        return v < key;
      default:
        return v >= key;
    }
  };
  for (const uint64_t g : {uint64_t{1}, kRows / 2}) {
    const auto key = *At(few, type, g);
    for (const auto cmp :
         {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
          Cmp::COMPARE_GREATERTHANOREQUALTO}) {
      const duckdb::ExpressionFilter filter{
        duckdb::BoundComparisonExpression::Create(
          cmp, std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
          std::make_unique<duckdb::BoundConstantExpression>(key))};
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
        duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
        const auto kept =
          col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                            irs::NullCheckKind::None, out);
        duckdb::idx_t next = 0;
        for (duckdb::idx_t i = 0; i < span; ++i) {
          const auto v = *At(few, type, anchor + i);
          const bool got = next < kept && sel.get_index(next) == i;
          next += got ? 1 : 0;
          ASSERT_EQ(got, holds(cmp, v, key))
            << "row " << anchor + i << " key " << key.ToString() << " cmp "
            << magic_enum::enum_name(cmp);
          if (got) {
            ASSERT_TRUE(duckdb::Value::NotDistinctFrom(out.GetValue(i), v));
          }
        }
      }
    }
  }
}

TEST_F(ColNumericCodecFilterTest,
       FullWidthIntegersUnderBitpackingStoreOneRawFrame) {
  constexpr uint32_t kRowGroup = 16384;
  constexpr uint64_t kRows = 3 * kRowGroup + 1000;
  const Gen full = [](uint64_t g) -> std::optional<int64_t> {
    return static_cast<int64_t>(Mix(g));
  };
  using Cmp = duckdb::ExpressionType;
  duckdb::Connection con{_db};
  for (const auto tier : {irs::WriteTier::Flush, irs::WriteTier::Merge}) {
    SCOPED_TRACE(tier == irs::WriteTier::Flush ? "flush" : "merge");
    for (const duckdb::LogicalType type :
         {duckdb::LogicalType::TINYINT, duckdb::LogicalType::SMALLINT,
          duckdb::LogicalType::INTEGER, duckdb::LogicalType::BIGINT,
          duckdb::LogicalType::UINTEGER, duckdb::LogicalType::UBIGINT}) {
      SCOPED_TRACE(type.ToString());
      tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
      Write(dir, type, {.tier = tier}, kRows, kRowGroup, full,
            COMPRESSION_BITPACKING);
      Verify(dir, type, kRows, full);
      for (const auto& transform : Transforms(dir)) {
        EXPECT_EQ(transform, "raw/none");
      }
      for (const auto& frames : SegmentInfo(dir, "frames")) {
        EXPECT_EQ(frames, "1");
      }
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      const uint64_t width = duckdb::GetTypeIdSize(type.InternalType());
      for (const auto& block : col->DataBlocks()) {
        EXPECT_EQ(block.byte_size, irs::codecs::kNumericHeaderSize +
                                     sizeof(irs::codecs::PlainHeader) +
                                     irs::codecs::kNumericFrameMetaSize +
                                     block.tuple_count * width);
      }
      const auto key = *At(full, type, kRows / 2);
      for (const auto cmp : {Cmp::COMPARE_EQUAL, Cmp::COMPARE_GREATERTHAN}) {
        const duckdb::ExpressionFilter filter{
          duckdb::BoundComparisonExpression::Create(
            cmp, std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
            std::make_unique<duckdb::BoundConstantExpression>(key))};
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
          duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
          const auto kept =
            col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                              irs::NullCheckKind::None, out);
          duckdb::idx_t next = 0;
          for (duckdb::idx_t i = 0; i < span; ++i) {
            const auto v = *At(full, type, anchor + i);
            const bool expected =
              cmp == Cmp::COMPARE_EQUAL ? v == key : key < v;
            const bool got = next < kept && sel.get_index(next) == i;
            next += got ? 1 : 0;
            ASSERT_EQ(got, expected)
              << "row " << anchor + i << " cmp " << magic_enum::enum_name(cmp);
            if (got) {
              ASSERT_EQ(out.GetValue(i), v);
            }
          }
        }
      }
    }
  }
}

TEST_F(ColNumericCodecFilterTest, FiltersMatchTheValues) {
  constexpr uint64_t kRows = 60000;
  duckdb::Connection con{_db};
  using Cmp = duckdb::ExpressionType;
  const auto holds = [](Cmp cmp, int64_t v, int64_t key) {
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
  for (const auto& shape : Shapes()) {
    const auto type = duckdb::LogicalType::BIGINT;
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
    Write(dir, type, {}, kRows, 8192, shape.gen);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    std::vector<int64_t> keys{0, 7};
    for (const uint64_t g : {uint64_t{1}, kRows / 2, kRows - 3}) {
      if (const auto v = shape.gen(g)) {
        keys.push_back(*v);
      }
    }
    for (const auto key : keys) {
      for (const auto cmp :
           {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
            Cmp::COMPARE_LESSTHANOREQUALTO, Cmp::COMPARE_GREATERTHAN,
            Cmp::COMPARE_GREATERTHANOREQUALTO}) {
        const duckdb::ExpressionFilter filter{
          duckdb::BoundComparisonExpression::Create(
            cmp, std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
            std::make_unique<duckdb::BoundConstantExpression>(
              duckdb::Value::BIGINT(key)))};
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
          duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
          const auto kept =
            col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                              irs::NullCheckKind::None, out);
          duckdb::idx_t next = 0;
          for (duckdb::idx_t i = 0; i < span; ++i) {
            const auto v = shape.gen(anchor + i);
            const bool expected = v && holds(cmp, *v, key);
            const bool got = next < kept && sel.get_index(next) == i;
            next += got ? 1 : 0;
            ASSERT_EQ(got, expected)
              << shape.name << " row " << anchor + i << " key " << key
              << " cmp " << magic_enum::enum_name(cmp);
            if (got) {
              ASSERT_EQ(out.GetValue(i), duckdb::Value::BIGINT(*v));
            }
          }
        }
      }
    }
  }
}

TEST_F(ColNumericCodecFilterTest, ConstantBlocksAnswerFiltersAsAWhole) {
  constexpr uint64_t kRows = 12 * 1024 + 500;
  duckdb::Connection con{_db};
  using Cmp = duckdb::ExpressionType;
  const auto unit = [](uint64_t g) -> int64_t {
    switch (g / 1024) {
      case 0:
      case 1:
      case 2:
      case 3:
        return 5;
      case 4:
        return 9;
      case 5:
        return static_cast<int64_t>(Mix(g) % 12);
      case 8:
        return g % 1024 < 1000 ? 5 : 6;
      case 9:
        return static_cast<int64_t>(100 + g % 1024);
      default:
        return 5;
    }
  };
  const auto holds = [](Cmp cmp, int64_t v, int64_t key) {
    switch (cmp) {
      case Cmp::COMPARE_EQUAL:
        return v == key;
      case Cmp::COMPARE_NOTEQUAL:
        return v != key;
      case Cmp::COMPARE_LESSTHAN:
        return v < key;
      default:
        return v >= key;
    }
  };
  struct Case {
    duckdb::LogicalType type;
    int64_t factor;
  };
  for (const auto& [type, factor] : {Case{duckdb::LogicalType::BIGINT, 1},
                                     Case{duckdb::LogicalType::SMALLINT, 1},
                                     Case{duckdb::LogicalType::BIGINT, 10}}) {
    const Gen gen = [&](uint64_t g) -> std::optional<int64_t> {
      return unit(g) * factor;
    };
    for (const auto codec :
         {COMPRESSION_BITPACKING, COMPRESSION_COL_DELTA, COMPRESSION_AUTO}) {
      SCOPED_TRACE(type.ToString() + " x" + std::to_string(factor) + " " +
                   duckdb::CompressionTypeToString(codec));
      tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
      Write(dir, type, {}, kRows, 16384, gen, codec);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const int64_t key :
           {5 * factor, 9 * factor, 6 * factor, 77 * factor}) {
        for (const auto cmp :
             {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
              Cmp::COMPARE_GREATERTHANOREQUALTO}) {
          const duckdb::ExpressionFilter filter{
            duckdb::BoundComparisonExpression::Create(
              cmp, std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
              std::make_unique<duckdb::BoundConstantExpression>(
                Cast(key, type)))};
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
            duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
            const auto kept =
              col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                                irs::NullCheckKind::None, out);
            duckdb::idx_t next = 0;
            for (duckdb::idx_t i = 0; i < span; ++i) {
              const auto v = *gen(anchor + i);
              const bool expected = holds(cmp, v, key);
              const bool got = next < kept && sel.get_index(next) == i;
              next += got ? 1 : 0;
              ASSERT_EQ(got, expected) << "row " << anchor + i << " key " << key
                                       << " cmp " << magic_enum::enum_name(cmp);
              if (got) {
                ASSERT_EQ(out.GetValue(i), Cast(v, type));
              }
            }
          }
        }
      }
    }
  }
}

TEST_F(ColNumericCodecFilterTest, FiltersDecidedByBlockBoundsMatchTheValues) {
  constexpr uint64_t kRows = 40000;
  constexpr int64_t kTop = std::numeric_limits<int64_t>::max();
  constexpr int64_t kBottom = std::numeric_limits<int64_t>::min();
  duckdb::Connection con{_db};
  using Cmp = duckdb::ExpressionType;
  struct Case {
    const char* name;
    duckdb::LogicalType type;
    Gen gen;
  };
  const Case cases[] = {
    {"sequence", duckdb::LogicalType::BIGINT,
     [](uint64_t g) { return static_cast<int64_t>(1000 + 3 * g); }},
    {"sequence", duckdb::LogicalType::UINTEGER,
     [](uint64_t g) { return static_cast<int64_t>(1000 + 3 * g); }},
    {"descending", duckdb::LogicalType::INTEGER,
     [](uint64_t g) { return 10'000'000 - static_cast<int64_t>(7 * g); }},
    {"sorted with noise", duckdb::LogicalType::BIGINT,
     [](uint64_t g) { return static_cast<int64_t>(5 * g + Mix(g) % 4); }},
    {"clustered blocks", duckdb::LogicalType::INTEGER,
     [](uint64_t g) {
       return static_cast<int64_t>(g / 1024 * 100'000 + Mix(g) % 50);
     }},
    {"up to the maximum", duckdb::LogicalType::BIGINT,
     [](uint64_t g) {
       return kTop - static_cast<int64_t>(kRows) + static_cast<int64_t>(g);
     }},
    {"down to the minimum", duckdb::LogicalType::BIGINT,
     [](uint64_t g) { return kBottom + static_cast<int64_t>(kRows - g); }},
    {"between the extremes", duckdb::LogicalType::BIGINT,
     [](uint64_t g) {
       return g % 2 == 0 ? kBottom + static_cast<int64_t>(g % 5)
                         : kTop - static_cast<int64_t>(g % 7);
     }},
    {"a common factor", duckdb::LogicalType::BIGINT,
     [](uint64_t g) {
       return static_cast<int64_t>(40 * g + 40 * (Mix(g) % 3));
     }},
  };
  const auto holds = [](Cmp cmp, int64_t v, const std::vector<int64_t>& keys) {
    switch (cmp) {
      case Cmp::COMPARE_EQUAL:
        return v == keys.front();
      case Cmp::COMPARE_NOTEQUAL:
        return v != keys.front();
      case Cmp::COMPARE_LESSTHAN:
        return v < keys.front();
      case Cmp::COMPARE_GREATERTHANOREQUALTO:
        return v >= keys.front();
      default:
        return absl::c_linear_search(keys, v);
    }
  };
  for (const auto& [name, type, gen] : cases) {
    std::vector<int64_t> sampled;
    for (const uint64_t row :
         {uint64_t{0}, uint64_t{1023}, uint64_t{1024}, uint64_t{2048},
          uint64_t{16383}, uint64_t{16384}, uint64_t{30001}, kRows - 1}) {
      sampled.push_back(*gen(row));
    }
    std::vector<std::vector<int64_t>> probes{sampled};
    for (const auto key : {sampled[1], sampled[3], sampled[5], sampled[7]}) {
      probes.push_back({key});
      if (key != kTop) {
        probes.push_back({key + 1});
      }
    }
    for (const auto codec :
         {COMPRESSION_BITPACKING, COMPRESSION_COL_DELTA, COMPRESSION_AUTO}) {
      SCOPED_TRACE(std::string{name} + " " + type.ToString() + " " +
                   duckdb::CompressionTypeToString(codec));
      tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
      Write(dir, type, {}, kRows, 32768, gen, codec);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const auto& keys : probes) {
        for (const auto cmp :
             {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
              Cmp::COMPARE_GREATERTHANOREQUALTO, Cmp::COMPARE_IN}) {
          if ((cmp == Cmp::COMPARE_IN) != (keys.size() > 1)) {
            continue;
          }
          std::unique_ptr<duckdb::Expression> expr;
          if (cmp == Cmp::COMPARE_IN) {
            auto in = std::make_unique<duckdb::BoundOperatorExpression>(
              cmp, duckdb::LogicalType::BOOLEAN);
            in->GetChildrenMutable().push_back(
              std::make_unique<duckdb::BoundReferenceExpression>(type, 0));
            for (const auto key : keys) {
              in->GetChildrenMutable().push_back(
                std::make_unique<duckdb::BoundConstantExpression>(
                  Cast(key, type)));
            }
            expr = std::move(in);
          } else {
            expr = duckdb::BoundComparisonExpression::Create(
              cmp, std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
              std::make_unique<duckdb::BoundConstantExpression>(
                Cast(keys.front(), type)));
          }
          const duckdb::ExpressionFilter filter{std::move(expr)};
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
            duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
            const auto kept =
              col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                                irs::NullCheckKind::None, out);
            duckdb::idx_t next = 0;
            for (duckdb::idx_t i = 0; i < span; ++i) {
              const auto v = *gen(anchor + i);
              const bool expected = holds(cmp, v, keys);
              const bool got = next < kept && sel.get_index(next) == i;
              next += got ? 1 : 0;
              ASSERT_EQ(got, expected)
                << "row " << anchor + i << " key " << keys.front() << " cmp "
                << magic_enum::enum_name(cmp);
              if (got && (anchor + i) % 257 == 0) {
                ASSERT_EQ(out.GetValue(i), Cast(v, type));
              }
            }
          }
        }
      }
    }
  }
}

TEST_F(ColNumericCodecFilterTest, RunAndDictionaryFiltersMatchTheValues) {
  constexpr uint64_t kRows = 20000;
  duckdb::Connection con{_db};
  using Cmp = duckdb::ExpressionType;
  const auto holds = [](Cmp cmp, int64_t v, int64_t key) {
    switch (cmp) {
      case Cmp::COMPARE_EQUAL:
        return v == key;
      case Cmp::COMPARE_NOTEQUAL:
        return v != key;
      case Cmp::COMPARE_LESSTHAN:
        return v < key;
      default:
        return v >= key;
    }
  };
  const auto type = duckdb::LogicalType::BIGINT;
  std::vector<Shape> shapes = Shapes();
  shapes.push_back(
    {"flags", [](uint64_t g) { return static_cast<int64_t>(Mix(g / 3) % 2); }});
  shapes.push_back({"small_signed_runs", [](uint64_t g) {
                      return static_cast<int64_t>(Mix(g / 40) % 7) - 3;
                    }});
  shapes.push_back({"small_values", [](uint64_t g) {
                      return static_cast<int64_t>(Mix(g) % 200) + 1000;
                    }});
  shapes.push_back({"one_value", [](uint64_t) { return int64_t{42}; }});
  for (const auto codec : {COMPRESSION_AUTO, COMPRESSION_BITPACKING,
                           COMPRESSION_RLE, COMPRESSION_COL_RLE_ZSTD,
                           COMPRESSION_COL_DICT, COMPRESSION_DICT_ZSTD}) {
    uint64_t named = 0;
    for (const auto& shape : shapes) {
      tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
      Write(dir, type, {}, kRows, 4096, shape.gen, codec);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const auto& block : col->DataBlocks()) {
        named += block.codec->type == codec;
      }
      std::vector<int64_t> keys{std::numeric_limits<int64_t>::min()};
      for (const uint64_t g : {uint64_t{1}, kRows / 2, kRows - 3}) {
        if (const auto v = shape.gen(g)) {
          keys.push_back(*v);
        }
      }
      for (const auto key : keys) {
        for (const auto cmp :
             {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL, Cmp::COMPARE_LESSTHAN,
              Cmp::COMPARE_GREATERTHANOREQUALTO}) {
          const duckdb::ExpressionFilter filter{
            duckdb::BoundComparisonExpression::Create(
              cmp, std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
              std::make_unique<duckdb::BoundConstantExpression>(
                duckdb::Value::BIGINT(key)))};
          auto filter_state =
            duckdb::TableFilterState::Initialize(*con.context, filter);
          for (const duckdb::idx_t stride : {1, 3}) {
            auto state = col->InitScan(r.Ctx());
            for (uint64_t anchor = 0; anchor < kRows;
                 anchor += STANDARD_VECTOR_SIZE) {
              const auto span =
                std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
              duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
              duckdb::idx_t offered = 0;
              for (duckdb::idx_t i = 0; i < span; i += stride) {
                sel.set_index(offered++, i);
              }
              duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
              const auto kept =
                col->GatherFilter(state, anchor, span, sel, offered,
                                  *filter_state, irs::NullCheckKind::None, out);
              duckdb::idx_t next = 0;
              for (duckdb::idx_t i = 0; i < span; i += stride) {
                const auto v = shape.gen(anchor + i);
                const bool expected = v && holds(cmp, *v, key);
                const bool got = next < kept && sel.get_index(next) == i;
                next += got ? 1 : 0;
                ASSERT_EQ(got, expected)
                  << duckdb::CompressionTypeToString(codec) << " " << shape.name
                  << " row " << anchor + i << " key " << key << " cmp "
                  << magic_enum::enum_name(cmp) << " stride " << stride;
                if (got) {
                  ASSERT_EQ(out.GetValue(i), duckdb::Value::BIGINT(*v));
                }
              }
              ASSERT_EQ(next, kept);
            }
          }
        }
      }
    }
    EXPECT_TRUE(named != 0 || codec == COMPRESSION_AUTO)
      << duckdb::CompressionTypeToString(codec);
  }
}

TEST_F(ColNumericCodecFilterTest,
       FiltersIntoAVectorThatHeldNullsLeaveNoStaleNulls) {
  constexpr uint64_t kRows = 4 * STANDARD_VECTOR_SIZE;
  const Gen gen = [](uint64_t g) -> std::optional<int64_t> {
    if (g < 2 * STANDARD_VECTOR_SIZE && g % 3 == 0) {
      return std::nullopt;
    }
    return static_cast<int64_t>(Mix(g) % 1000);
  };
  const auto type = duckdb::LogicalType::BIGINT;
  tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
  Write(dir, type, {}, kRows, STANDARD_VECTOR_SIZE, gen);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  duckdb::Connection con{_db};
  const duckdb::ExpressionFilter filter{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
      std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value::BIGINT(0)))};
  auto filter_state =
    duckdb::TableFilterState::Initialize(*con.context, filter);
  for (const auto check :
       {irs::NullCheckKind::None, irs::NullCheckKind::IsNotNull}) {
    auto state = col->InitScan(r.Ctx());
    duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
        sel.set_index(i, i);
      }
      const auto kept =
        col->GatherFilter(state, anchor, STANDARD_VECTOR_SIZE, sel,
                          STANDARD_VECTOR_SIZE, *filter_state, check, out);
      duckdb::idx_t next = 0;
      for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
        const auto v = gen(anchor + i);
        const bool got = next < kept && sel.get_index(next) == i;
        next += got ? 1 : 0;
        ASSERT_EQ(got, v.has_value()) << "row " << anchor + i;
        if (got && check == irs::NullCheckKind::None) {
          ASSERT_EQ(out.GetValue(i), duckdb::Value::BIGINT(*v))
            << "row " << anchor + i;
        }
      }
    }
  }
}

TEST_F(ColNumericCodecFilterTest,
       RunFiltersOverShortVectorTailsMatchTheValues) {
  duckdb::Connection con{_db};
  using Cmp = duckdb::ExpressionType;
  const auto type = duckdb::LogicalType::BIGINT;
  const Gen runs = [](uint64_t g) -> std::optional<int64_t> {
    return static_cast<int64_t>(Mix(g / 9) % 7) - 3;
  };
  for (const auto codec : {COMPRESSION_RLE, COMPRESSION_COL_RLE_ZSTD}) {
    for (const uint32_t tail : {uint32_t{3}, uint32_t{20}}) {
      SCOPED_TRACE(
        absl::StrCat(duckdb::CompressionTypeToString(codec), " ", tail));
      const uint32_t rg_size = STANDARD_VECTOR_SIZE + tail;
      const uint64_t rows = 3 * uint64_t{rg_size};
      tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
      Write(dir, type, {}, rows, rg_size, runs, codec);
      Verify(dir, type, rows, runs);
      irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
      const auto* col = r.Column(kField);
      ASSERT_NE(col, nullptr);
      for (const auto& block : col->DataBlocks()) {
        ASSERT_EQ(block.codec->type, codec);
      }
      for (const int64_t key : {int64_t{-3}, int64_t{0}, int64_t{2}}) {
        for (const auto cmp : {Cmp::COMPARE_EQUAL, Cmp::COMPARE_NOTEQUAL,
                               Cmp::COMPARE_GREATERTHANOREQUALTO}) {
          const duckdb::ExpressionFilter filter{
            duckdb::BoundComparisonExpression::Create(
              cmp, std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
              std::make_unique<duckdb::BoundConstantExpression>(
                duckdb::Value::BIGINT(key)))};
          auto filter_state =
            duckdb::TableFilterState::Initialize(*con.context, filter);
          auto state = col->InitScan(r.Ctx());
          for (uint64_t anchor = 0; anchor < rows;
               anchor += STANDARD_VECTOR_SIZE) {
            const auto span =
              std::min<uint64_t>(rows - anchor, STANDARD_VECTOR_SIZE);
            duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
            for (duckdb::idx_t i = 0; i < span; ++i) {
              sel.set_index(i, i);
            }
            duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
            const auto kept =
              col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                                irs::NullCheckKind::None, out);
            duckdb::idx_t next = 0;
            for (duckdb::idx_t i = 0; i < span; ++i) {
              const auto v = *runs(anchor + i);
              const bool expected = cmp == Cmp::COMPARE_EQUAL      ? v == key
                                    : cmp == Cmp::COMPARE_NOTEQUAL ? v != key
                                                                   : v >= key;
              const bool got = next < kept && sel.get_index(next) == i;
              next += got ? 1 : 0;
              ASSERT_EQ(got, expected) << "row " << anchor + i << " key " << key
                                       << " cmp " << magic_enum::enum_name(cmp);
              if (got) {
                ASSERT_EQ(out.GetValue(i), duckdb::Value::BIGINT(v));
              }
            }
            ASSERT_EQ(next, kept);
          }
        }
      }
    }
  }
}

TEST_F(ColNumericCodecFilterTest,
       DeltaBlocksOfEveryIntegerWidthAnswerScansAndFilters) {
  constexpr uint64_t kRows = 4 * STANDARD_VECTOR_SIZE;
  duckdb::Connection con{_db};
  using Cmp = duckdb::ExpressionType;
  const Gen constant_then_saw = [](uint64_t g) -> std::optional<int64_t> {
    return g < STANDARD_VECTOR_SIZE ? int64_t{5}
                                    : static_cast<int64_t>(5 + g % 64);
  };
  for (const auto& type :
       {duckdb::LogicalType::TINYINT, duckdb::LogicalType::SMALLINT,
        duckdb::LogicalType::INTEGER, duckdb::LogicalType::BIGINT,
        duckdb::LogicalType::UTINYINT, duckdb::LogicalType::USMALLINT,
        duckdb::LogicalType::UINTEGER, duckdb::LogicalType::UBIGINT}) {
    SCOPED_TRACE(duckdb::LogicalType{type}.ToString());
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
    Write(dir, type, {}, kRows, kRows, constant_then_saw,
          COMPRESSION_COL_DELTA);
    Verify(dir, type, kRows, constant_then_saw);
    ASSERT_EQ(Transforms(dir),
              std::vector<std::string>{"delta_bitpacking/none"});
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const int64_t key : {int64_t{5}, int64_t{30}}) {
      for (const auto cmp : {Cmp::COMPARE_EQUAL, Cmp::COMPARE_LESSTHAN,
                             Cmp::COMPARE_GREATERTHANOREQUALTO}) {
        const duckdb::ExpressionFilter filter{
          duckdb::BoundComparisonExpression::Create(
            cmp, std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
            std::make_unique<duckdb::BoundConstantExpression>(
              Cast(key, type)))};
        auto filter_state =
          duckdb::TableFilterState::Initialize(*con.context, filter);
        auto state = col->InitScan(r.Ctx());
        for (uint64_t anchor = 0; anchor < kRows;
             anchor += STANDARD_VECTOR_SIZE) {
          duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
          for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
            sel.set_index(i, i);
          }
          duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
          const auto kept = col->GatherFilter(
            state, anchor, STANDARD_VECTOR_SIZE, sel, STANDARD_VECTOR_SIZE,
            *filter_state, irs::NullCheckKind::None, out);
          duckdb::idx_t next = 0;
          for (duckdb::idx_t i = 0; i < STANDARD_VECTOR_SIZE; ++i) {
            const auto v = *constant_then_saw(anchor + i);
            const bool expected = cmp == Cmp::COMPARE_EQUAL      ? v == key
                                  : cmp == Cmp::COMPARE_LESSTHAN ? v < key
                                                                 : v >= key;
            const bool got = next < kept && sel.get_index(next) == i;
            next += got ? 1 : 0;
            ASSERT_EQ(got, expected) << "row " << anchor + i << " key " << key
                                     << " cmp " << magic_enum::enum_name(cmp);
            if (got) {
              ASSERT_EQ(out.GetValue(i), Cast(v, type));
            }
          }
          ASSERT_EQ(next, kept);
        }
      }
    }
  }
}

TEST_F(ColNumericCodecFilterTest, ATopNBoundFiltersAWholeWideValueDictionary) {
  constexpr uint64_t kRows = 3 * STANDARD_VECTOR_SIZE + 100;
  const Gen few = [](uint64_t g) -> std::optional<int64_t> {
    return static_cast<int64_t>(Mix(Mix(g) % 300));
  };
  const auto type = duckdb::LogicalType::UUID;
  tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
  Write(dir, type, {}, kRows, kRows, few, COMPRESSION_COL_DICT);
  ASSERT_EQ(SegmentInfo(dir, "wide"), std::vector<std::string>{"entries"});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  duckdb::Connection con{_db};
  using Cmp = duckdb::ExpressionType;
  const auto key = *At(few, type, 1000);
  for (const auto cmp :
       {Cmp::COMPARE_LESSTHANOREQUALTO, Cmp::COMPARE_GREATERTHAN}) {
    SCOPED_TRACE(magic_enum::enum_name(cmp));
    auto bound = std::make_shared<duckdb::DynamicFilterData>(cmp, key);
    bound->SetValue(key);
    const duckdb::ExpressionFilter filter{
      duckdb::CreateDynamicFilterExpression(bound, type)};
    auto filter_state =
      duckdb::TableFilterState::Initialize(*con.context, filter);
    auto state = col->InitScan(r.Ctx());
    state.st.dynamic_filter = true;
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
      const auto span =
        std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      for (duckdb::idx_t i = 0; i < span; ++i) {
        sel.set_index(i, i);
      }
      duckdb::Vector out{type, STANDARD_VECTOR_SIZE};
      const auto kept =
        col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                          irs::NullCheckKind::None, out);
      duckdb::idx_t next = 0;
      for (duckdb::idx_t i = 0; i < span; ++i) {
        const auto v = *At(few, type, anchor + i);
        const bool expected =
          cmp == Cmp::COMPARE_LESSTHANOREQUALTO ? v <= key : v > key;
        const bool got = next < kept && sel.get_index(next) == i;
        next += got ? 1 : 0;
        ASSERT_EQ(got, expected) << "row " << anchor + i;
        if (got) {
          ASSERT_EQ(out.GetValue(i), v) << "row " << anchor + i;
        }
      }
      ASSERT_EQ(next, kept);
    }
  }
}

}  // namespace
}  // namespace sdb::test
