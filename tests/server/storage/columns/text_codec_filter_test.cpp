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
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <iresearch/common/enums/compression_type.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/codecs/text/dictionary_scan.tpp>
#include <iresearch/formats/column/codecs/text/string_scan.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/function/scalar/string_functions.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "formats/column/support/text_codecs.hpp"

namespace sdb::test {
namespace {

using namespace ::tests::text_codecs;
using enum duckdb::CompressionType;

class ColCodecsFilterTest : public ColCodecsTest {
 protected:
  duckdb::DatabaseInstance& _db = irs::Runtime::Get().Db();
};

TEST_F(ColCodecsFilterTest, GatherFilterReleasesPassedSegments) {
  const auto& value = kLowCardinalityWithNulls;
  constexpr uint64_t kRows = 40000;
  tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
    kept += col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                              irs::NullCheckKind::None, out);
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

TEST_F(ColCodecsFilterTest, DictionaryFiltersMatchTheValues) {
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
      tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
              col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                                irs::NullCheckKind::None, out);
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

TEST_F(ColCodecsFilterTest, SortedDictionariesFollowAMovingTopNBound) {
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
        tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
            col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                              irs::NullCheckKind::None, out);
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

TEST_F(ColCodecsFilterTest, SortedLeafDictionariesFollowAMovingTopNBound) {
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
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
          col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                            irs::NullCheckKind::None, out);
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

TEST_F(ColCodecsFilterTest, FiltersOnAConstantTextRowGroupMatchItsValue) {
  constexpr uint64_t kRows = 3 * STANDARD_VECTOR_SIZE + 100;
  const std::string text = "a value longer than twelve bytes";
  const Value value = [&](uint64_t) -> std::optional<std::string> {
    return text;
  };
  tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
          col->GatherFilter(state, anchor, span, sel, offered, *filter_state,
                            irs::NullCheckKind::None, out);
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

TEST_F(ColCodecsFilterTest, SparseSelectionsFilterOnlyTheirEntries) {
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
  tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
          col->GatherFilter(state, anchor, span, sel, offered, *filter_state,
                            irs::NullCheckKind::None, out);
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

TEST_F(ColCodecsFilterTest,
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
  tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
  auto& cache = _host.Objects();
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
          col->GatherFilter(state, anchor, span, sel, offered, *filter_state,
                            irs::NullCheckKind::None, out);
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

TEST_F(ColCodecsFilterTest,
       DenseSelectionsAfterSparseOnesFilterOnTheDictionary) {
  const Value value = [](uint64_t g) -> std::optional<std::string> {
    char buf[32];
    std::snprintf(buf, sizeof buf, "key-%06llu",
                  static_cast<unsigned long long>((g * 7919) % 20000));
    return std::string{buf};
  };
  constexpr uint64_t kRows = 60000;
  tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
                        *filter_state, irs::NullCheckKind::None, out);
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

TEST_F(ColCodecsFilterTest, NumericCodesFilterTheValues) {
  constexpr uint64_t kRows = 30000;
  tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
          col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                            irs::NullCheckKind::None, out);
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

TEST_F(ColCodecsFilterTest,
       SparseAndDenseSelectionsOfEveryTextCodecMatchTheValues) {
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
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
          col->GatherFilter(state, anchor, span, sel, offered, *filter_state,
                            irs::NullCheckKind::None, out);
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

TEST_F(ColCodecsFilterTest, DictionaryInListsMatchTheValues) {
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
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
            col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                              irs::NullCheckKind::None, out);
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
      ASSERT_EQ(col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                                  irs::NullCheckKind::None, out),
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
          col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                            irs::NullCheckKind::None, out);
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
                        uint64_t span, duckdb::TableFilterState& filter_state,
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

void ExpectFilterKeeps(irs::SegmentReader& r, const irs::ColumnReader& col,
                       duckdb::ClientContext& context,
                       const duckdb::TableFilter& filter, uint64_t rows,
                       const Offered& offered, const Value& value,
                       const Passes& passes) {
  auto filter_state = duckdb::TableFilterState::Initialize(context, filter);
  auto state = col.InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < rows; anchor += STANDARD_VECTOR_SIZE) {
    ExpectFilteredSpan(col, state, anchor,
                       std::min<uint64_t>(rows - anchor, STANDARD_VECTOR_SIZE),
                       *filter_state, offered, value, passes);
    if (::testing::Test::HasFatalFailure()) {
      return;
    }
  }
}

TEST_F(ColCodecsFilterTest, DictionarySegmentsOfOnlyNullsReadAndFilter) {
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
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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

TEST_F(ColCodecsFilterTest, LazyFiltersOfEveryDictionaryCodecMatchTheValues) {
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
  auto& cache = _host.Objects();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&] { cache.SetMaxMemory(room); };
  duckdb::Connection con{_db};
  for (const auto codec : kDictionaryCodecs) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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

TEST_F(ColCodecsFilterTest, RangeFiltersAfterAPartialScanMatchTheValues) {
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
  auto& cache = _host.Objects();
  duckdb::Connection con{_db};
  for (const auto codec : kSortedDictionaryCodecs) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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
                               *filter_state, EveryRow, value,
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

TEST_F(ColCodecsFilterTest, DictionaryFiltersOnABlobColumnMatchTheBytes) {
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
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
    {
      irs::ColWriter w{dir.Buffers(), dir.Tracker(kSeg)};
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

TEST_F(ColCodecsFilterTest,
       ConjunctionsOfRangesOnASortedDictionaryKeepTheirOverlap) {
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
    tests::IndexDir dir{TestEnv::MemoryRoot(), _host};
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

TEST_F(ColCodecsFilterTest, RowFiltersOfEveryRowKeepTheSurvivorsInOrder) {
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

}  // namespace
}  // namespace sdb::test
