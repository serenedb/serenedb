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
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/codecs/dictionary_cache.hpp"
#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/filter/dynamic_filter_data.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/types/value.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/state.hpp"
#include "server/session/connection.hpp"
#include "tests/iresearch/formats/column/test_helpers.hpp"
#include "tests/iresearch/formats/column/text_values.hpp"
#include "tests/iresearch/index_dir.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace {

using namespace tests::text;

class TextFilterTest : public TestBase {};

TEST_F(TextFilterTest, SortedDictionariesFollowAMovingTopNBound) {
  constexpr uint64_t kRows = 9 * STANDARD_VECTOR_SIZE + 100;
  constexpr uint32_t kSegmentRows = 4 * STANDARD_VECTOR_SIZE;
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
        "phrase-4",  "phrase-3", "phrase-3", "phrase-2999", "phrase-1",
        "phrase-00", "phrase-0", "a",        "0",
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
        tests::IndexDir dir{TestEnv::MemoryRoot()};
        Write(dir, codec, {}, kRows, kSegmentRows, value);
        irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
        const auto* col = r.Column(kField);
        ASSERT_NE(col, nullptr);
        auto bound = std::make_shared<duckdb::DynamicFilterData>(
          cmp, shape == Shape::IntegerBound ? duckdb::LogicalType::INTEGER
                                            : duckdb::LogicalType::VARCHAR);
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
        duckdb::Connection con;
        auto filter_state =
          duckdb::ExpressionFilterState::Initialize(*con.context, filter);
        auto state = col->InitScan(r.Ctx());
        for (uint64_t anchor = 0; anchor < kRows;
             anchor += STANDARD_VECTOR_SIZE) {
          const auto vector = anchor / STANDARD_VECTOR_SIZE;
          const bool exact = shape == Shape::Bound &&
                             (irs::codecs::Sorted(irs::codecs::LeafOf(codec)) ||
                              anchor % kSegmentRows == 0);
          if (vector != 0) {
            const auto& next = bounds.at(vector - 1);
            bound->SetValue(
              shape == Shape::IntegerBound
                ? duckdb::Value::INTEGER(static_cast<int32_t>(next.size()))
                : duckdb::Value{next});
          }
          const auto newest = bound->Constant().Newest();
          const auto key = shape == Shape::IntegerBound || !newest
                             ? std::string{}
                             : duckdb::StringValue::Get(*newest);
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

TEST_F(TextFilterTest, SortedLeafDictionariesFollowAMovingTopNBound) {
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
    tests::IndexDir dir{TestEnv::MemoryRoot()};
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
      auto bound = std::make_shared<duckdb::DynamicFilterData>(
        cmp, duckdb::LogicalType::VARCHAR);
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
      duckdb::Connection con;
      auto filter_state =
        duckdb::ExpressionFilterState::Initialize(*con.context, filter);
      auto state = col->InitScan(r.Ctx());
      for (uint64_t anchor = 0; anchor < kRows;
           anchor += STANDARD_VECTOR_SIZE) {
        const auto vector = anchor / STANDARD_VECTOR_SIZE;
        if (vector != 0) {
          bound->SetValue(duckdb::Value{bounds[(vector - 1) % bounds.size()]});
        }
        const auto newest = bound->Constant().Newest();
        const auto key =
          newest ? duckdb::StringValue::Get(*newest) : std::string{};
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

TEST_F(TextFilterTest,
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
  tests::IndexDir dir{TestEnv::MemoryRoot()};
  Write(dir, COMPRESSION_DICT_FSST, {}, kRows, 65536, value);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
  const auto* col = r.Column(kField);
  ASSERT_NE(col, nullptr);
  std::vector<uint64_t> segment_ends;
  for (uint64_t end = 0; const auto& block : col->DataBlocks()) {
    end += block.tuple_count;
    segment_ends.push_back(end);
  }
  duckdb::Connection con;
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
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&cache, previous = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(previous);
  };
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
        cache.Delete<irs::codecs::DecodedDictionary>(
          irs::Runtime::Get().Objects(), cached);
      }
      cache.SetMaxMemory(pass.room ? room : cache.GetCurrentMemory());
      auto filter_state =
        duckdb::ExpressionFilterState::Initialize(*con.context, filter);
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

TEST_F(TextFilterTest, DictionaryInListsMatchTheValues) {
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
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, 8192, value);
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    duckdb::Connection con;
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
          duckdb::ExpressionFilterState::Initialize(*con.context, filter);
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
      duckdb::ExpressionFilterState::Initialize(*con.context, over_a_constant);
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
        duckdb::ExpressionFilterState::Initialize(*con.context, filter);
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

TEST_F(TextFilterTest, LazyFiltersOfEveryDictionaryCodecMatchTheValues) {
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
  auto& cache = duckdb::GlobalObjectCache::Get();
  const auto room = cache.GetMaxMemory();
  const absl::Cleanup restore = [&cache, previous = cache.ExplicitMaxMemory()] {
    cache.SetMaxMemory(previous);
  };
  duckdb::Connection con;
  for (const auto codec : kDictionaryCodecs) {
    SCOPED_TRACE(duckdb::CompressionTypeToString(codec));
    tests::IndexDir dir{TestEnv::MemoryRoot()};
    Write(dir, codec, {}, kRows, kRows, value);
    ASSERT_EQ(SegmentInfo(dir, "entries"),
              std::vector<std::string>{absl::StrCat(kDistinct + 1)});
    irs::SegmentReader r = irs::tests::OpenColReader(dir, kSeg);
    const auto* col = r.Column(kField);
    ASSERT_NE(col, nullptr);
    for (const bool with_room : {true, false}) {
      SCOPED_TRACE(with_room ? "cache with room" : "cache without room");
      for (const auto& key : CacheKeys(r, *col)) {
        cache.Delete<irs::codecs::DecodedDictionary>(
          irs::Runtime::Get().Objects(), key);
      }
      cache.SetMaxMemory(with_room ? room : cache.GetCurrentMemory());
      auto filter_state =
        duckdb::ExpressionFilterState::Initialize(*con.context, contains);
      ExpectFilterKeeps(r, *col, *filter_state, kRows, offered, value,
                        [](const std::optional<std::string>& v) {
                          return v && v->find(kPiece) != std::string::npos;
                        });
      cache.SetMaxMemory(room);
    }
  }
}

TEST_F(TextFilterTest, LengthFiltersSkipBlocksByTheirStatistics) {
  duckdb::Connection con;
  std::vector<duckdb::BaseStatistics> blocks;
  blocks.push_back(
    duckdb::StringStats::CreateUnknown(duckdb::LogicalType::VARCHAR));
  blocks.back().Set(duckdb::StatsInfo::CANNOT_HAVE_VALID_VALUES);
  blocks.push_back(
    duckdb::StringStats::CreateUnknown(duckdb::LogicalType::VARCHAR));
  const std::vector<duckdb::Value> contents[] = {
    {""},
    {"", "abc"},
    {"abc", "abcdef"},
    {"ёж", "привет", "abcdefgh"},
    {"abc", duckdb::Value{duckdb::LogicalType::VARCHAR}},
  };
  for (const auto& values : contents) {
    blocks.push_back(duckdb::BaseStatistics::FromConstant(values.front()));
    for (const auto& value : values) {
      blocks.back().Merge(duckdb::BaseStatistics::FromConstant(value));
    }
  }
  const duckdb::ScalarFunctionSet sets[] = {
    duckdb::OctetLengthFun::GetFunctions(), duckdb::LengthFun::GetFunctions()};
  for (const auto& functions : sets) {
    auto set = functions;
    auto fn =
      *set.GetFunctionByArguments(*con.context, {duckdb::LogicalType::VARCHAR});
    fn.SetName(set.name);
    for (const auto comparison :
         {duckdb::ExpressionType::COMPARE_EQUAL,
          duckdb::ExpressionType::COMPARE_NOTEQUAL,
          duckdb::ExpressionType::COMPARE_LESSTHAN,
          duckdb::ExpressionType::COMPARE_LESSTHANOREQUALTO,
          duckdb::ExpressionType::COMPARE_GREATERTHAN,
          duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO}) {
      for (const int64_t constant : {0, 1, 2, 3, 6, 8, 12, 13}) {
        for (const bool flipped : {false, true}) {
          SCOPED_TRACE(testing::Message()
                       << set.name.GetIdentifierName() << " "
                       << duckdb::ExpressionTypeToString(comparison) << " "
                       << constant << (flipped ? " flipped" : ""));
          std::vector<std::unique_ptr<duckdb::Expression>> children;
          children.push_back(std::make_unique<duckdb::BoundReferenceExpression>(
            duckdb::LogicalType::VARCHAR, 0));
          std::unique_ptr<duckdb::Expression> left =
            std::make_unique<duckdb::BoundFunctionExpression>(
              duckdb::BoundScalarFunction(fn), std::move(children), nullptr);
          std::unique_ptr<duckdb::Expression> right =
            std::make_unique<duckdb::BoundConstantExpression>(
              duckdb::Value::BIGINT(constant));
          if (flipped) {
            std::swap(left, right);
          }
          const duckdb::ExpressionFilter filter{
            duckdb::BoundComparisonExpression::Create(
              comparison, std::move(left), std::move(right))};
          const auto state =
            duckdb::ExpressionFilterState::Initialize(*con.context, filter);
          for (size_t i = 0; i < blocks.size(); ++i) {
            EXPECT_EQ(filter.CheckStatistics(blocks[i], *state),
                      filter.CheckStatistics(*con.context, blocks[i]))
              << "block " << i;
          }
          EXPECT_EQ(filter.CheckStatistics(blocks.front(), *state),
                    duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE);
        }
      }
    }
  }
}

}  // namespace
