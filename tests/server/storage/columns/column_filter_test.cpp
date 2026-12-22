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
#include <cstdint>
#include <functional>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_patch.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/main/database.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_conjunction_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iterator>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "app/embedded.h"
#include "database_dir.h"
#include "formats/column/support/column_values.hpp"

namespace sdb::test {
namespace {

using namespace ::tests::column_values;
using enum duckdb::CompressionType;

class ColumnFilterTest : public ::testing::Test {
 protected:
  duckdb::DatabaseInstance& Db() { return *_db.instance; }
  duckdb::DuckDB _db = app::NewInstance();
};

TEST_F(ColumnFilterTest, GatherFilterReleasesPassedBlocks) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 60000;
  const std::string bound = "https://example.com/n";
  const ValueOf value_of = [](uint64_t g) {
    return duckdb::Value{
      absl::StrCat("https://example.com/", RandomText(g % 5000, 40))};
  };
  duckdb::Connection con{Db()};
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, 4096, value_of,
              {.forced = COMPRESSION_DICT_FSST});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().size(), 4u);

  const duckdb::ExpressionFilter filter{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
      std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::VARCHAR, 0),
      std::make_unique<duckdb::BoundConstantExpression>(duckdb::Value{bound}))};
  auto filter_state =
    duckdb::TableFilterState::Initialize(*con.context, filter);
  auto state = col->InitScan(r.Ctx());
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
    const auto span = std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
    duckdb::Vector scratch{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i < span; ++i) {
      sel.set_index(i, i);
    }
    const auto approved =
      col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                        irs::NullCheckKind::None, scratch);
    std::vector<uint64_t> want;
    for (duckdb::idx_t i = 0; i < span; ++i) {
      if (value_of(anchor + i).GetValue<std::string>() >= bound) {
        want.push_back(i);
      }
    }
    ASSERT_EQ(approved, want.size()) << "span at " << anchor;
    for (duckdb::idx_t i = 0; i < approved; ++i) {
      ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
    }
    ASSERT_LE(state.segments.size(), 2u) << "span at " << anchor;
    ASSERT_LE(state.st.previous_states.size(), 1u) << "span at " << anchor;
  }
}

void CheckPatchedFilter(duckdb::ClientContext& context,
                        const irs::ColumnReader& col, irs::ReadContext& ctx,
                        const ValueOf& value_of,
                        std::unique_ptr<duckdb::Expression> predicate,
                        irs::NullCheckKind null_check,
                        const std::function<bool(const duckdb::Value&)>& keep) {
  const duckdb::ExpressionFilter filter{std::move(predicate)};
  auto filter_state = duckdb::TableFilterState::Initialize(context, filter);
  auto state = col.InitScan(ctx);
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  const auto rows = col.RowCount();
  for (uint64_t anchor = 0; anchor < rows; anchor += STANDARD_VECTOR_SIZE) {
    const auto span = std::min<uint64_t>(rows - anchor, STANDARD_VECTOR_SIZE);
    duckdb::Vector scratch{col.Type(), STANDARD_VECTOR_SIZE};
    duckdb::idx_t count = 0;
    for (duckdb::idx_t i = 0; i < span; ++i) {
      if (i % 3 != 1) {
        sel.set_index(count++, i);
      }
    }
    const auto approved = col.GatherFilter(state, anchor, span, sel, count,
                                           *filter_state, null_check, scratch);
    std::vector<uint64_t> want;
    for (duckdb::idx_t i = 0; i < span; ++i) {
      if (i % 3 != 1 && keep(value_of(anchor + i))) {
        want.push_back(i);
      }
    }
    ASSERT_EQ(approved, want.size()) << "span at " << anchor;
    for (duckdb::idx_t i = 0; i < approved; ++i) {
      ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
      ASSERT_TRUE(duckdb::Value::NotDistinctFrom(scratch.GetValue(want[i]),
                                                 value_of(anchor + want[i])))
        << "filtered row " << anchor + want[i];
    }
  }
}

TEST_F(ColumnFilterTest, PatchedColumnsReadTheirPatchedValues) {
  struct PatchCase {
    std::string name;
    duckdb::LogicalType type;
    ValueOf base;
    ValueOf first;
    ValueOf second;
    duckdb::Value bound;
    std::vector<std::string> codecs;
  };
  const std::vector<PatchCase> cases{
    {"bigint",
     duckdb::LogicalType::BIGINT,
     [](uint64_t g) {
       return g % 10 == 0
                ? duckdb::Value{duckdb::LogicalType::BIGINT}
                : duckdb::Value::BIGINT(static_cast<int64_t>(g % 1000));
     },
     [](uint64_t g) {
       return g % 5 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                         : duckdb::Value::BIGINT(int64_t{1} << 40 | int64_t(g));
     },
     [](uint64_t g) { return duckdb::Value::BIGINT(-static_cast<int64_t>(g)); },
     duckdb::Value::BIGINT(500),
     {"bitpacking", "rle", "uncompressed", "missing"}},
    {"varchar",
     duckdb::LogicalType::VARCHAR,
     [](uint64_t g) {
       static const char* const kWords[] = {"cat", "dog", "bird", "fish",
                                            "owl"};
       return g % 9 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                         : duckdb::Value{kWords[g % 5]};
     },
     [](uint64_t g) {
       return g % 4 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                         : duckdb::Value{"patched_" + RandomText(g, 20)};
     },
     [](uint64_t g) { return duckdb::Value{"again_" + std::to_string(g)}; },
     duckdb::Value{"dog"},
     {"dict_fsst", "zstd", "uncompressed", "missing"}},
  };
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 30000;
  duckdb::Connection con{Db()};
  for (const auto& c : cases) {
    for (const auto& codec : c.codecs) {
      SCOPED_TRACE(c.name + " " + codec);
      const bool missing = codec == "missing";
      const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
      WriteColumn(dir, kId, c.type, kRows, 4096, c.base,
                  Forced(missing ? "auto" : codec));
      irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
      const irs::NullColumnReader absent{kId, c.type, kRows};
      const auto* col = missing ? &absent : r.Column(kId);
      ASSERT_NE(col, nullptr);
      const ValueOf base =
        missing ? ValueOf{[&](uint64_t) { return duckdb::Value{c.type}; }}
                : c.base;

      std::vector<uint64_t> first_rows;
      std::vector<uint64_t> second_rows;
      for (uint64_t g = 0; g < kRows; ++g) {
        if (g % 13 == 0 || (g >= 5000 && g < 5100) || g == kRows - 1) {
          first_rows.push_back(g);
        }
        if (g % 26 == 0 || (g >= 9000 && g < 11100)) {
          second_rows.push_back(g);
        }
      }
      const auto in = [](const std::vector<uint64_t>& rows, uint64_t g) {
        return absl::c_binary_search(rows, g);
      };
      const ValueOf model = [&](uint64_t g) {
        if (in(second_rows, g)) {
          return c.second(g);
        }
        return in(first_rows, g) ? c.first(g) : base(g);
      };
      const auto first = MergePatch(nullptr, c.type, first_rows, c.first);
      const auto patch = MergePatch(first.get(), c.type, second_rows, c.second);
      std::vector<uint64_t> both;
      absl::c_set_union(first_rows, second_rows, std::back_inserter(both));
      ASSERT_EQ(first->Count(), first_rows.size());
      ASSERT_EQ(patch->Count(), both.size());

      const irs::PatchedColumnReader patched{*col, patch};
      ASSERT_EQ(patched.RowCount(), kRows);
      {
        auto state = patched.InitScan(r.Ctx());
        for (uint64_t pos = 0; pos < kRows;) {
          const auto take =
            std::min<duckdb::idx_t>(kRows - pos, STANDARD_VECTOR_SIZE);
          duckdb::Vector result{c.type, STANDARD_VECTOR_SIZE};
          patched.Scan(state, result, take);
          for (duckdb::idx_t k = 0; k < take; ++k) {
            ASSERT_TRUE(duckdb::Value::NotDistinctFrom(result.GetValue(k),
                                                       model(pos + k)))
              << "scanned row " << pos + k;
          }
          pos += take;
        }
      }
      {
        auto state = patched.InitScan(r.Ctx());
        patched.Skip(state, 8990);
        duckdb::Vector result{c.type, STANDARD_VECTOR_SIZE};
        patched.ScanCount(state, result, 100, 7);
        for (duckdb::idx_t k = 0; k < 100; ++k) {
          ASSERT_TRUE(duckdb::Value::NotDistinctFrom(result.GetValue(7 + k),
                                                     model(8990 + k)))
            << "counted row " << 8990 + k;
        }
      }
      GatherStats stats;
      for (const auto mode : {GatherMode::Dense, GatherMode::Scatter,
                              GatherMode::ScatterAppend, GatherMode::Mixed}) {
        for (const uint32_t per_mille : {1u, 50u, 600u, 1000u}) {
          SCOPED_TRACE(testing::Message() << "mode " << static_cast<int>(mode)
                                          << " per_mille " << per_mille);
          CheckGathers(patched, r.Ctx(), model, mode, per_mille, stats);
          ASSERT_FALSE(HasFatalFailure());
        }
      }
      {
        std::vector<uint64_t> order(kRows);
        std::iota(order.begin(), order.end(), uint64_t{0});
        std::shuffle(order.begin(), order.end(), std::mt19937_64{7});
        irs::ColumnReader::PointReader reader{r, patched};
        duckdb::Vector out{c.type, 1};
        for (const auto g : order) {
          duckdb::FlatVector::ValidityMutable(out).Reset();
          const bool valid = reader.FetchRow(g, out, 0);
          const auto want = model(g);
          ASSERT_EQ(valid, !want.IsNull()) << "point row " << g;
          if (valid) {
            ASSERT_TRUE(duckdb::Value::NotDistinctFrom(out.GetValue(0), want))
              << "point row " << g;
          }
        }
      }
      const auto& merged = patched.MergedStatistics();
      ASSERT_TRUE(merged.CanHaveNull());
      for (uint64_t g = 0; g < kRows; g += 997) {
        const auto value = model(g);
        if (value.IsNull()) {
          continue;
        }
        const auto block = patched.Locate(g).block;
        const auto& rg = patched.DataBlocks()[block].statistics;
        const duckdb::ExpressionFilter eq{
          duckdb::BoundComparisonExpression::Create(
            duckdb::ExpressionType::COMPARE_EQUAL,
            std::make_unique<duckdb::BoundReferenceExpression>(c.type, 0),
            std::make_unique<duckdb::BoundConstantExpression>(value))};
        ASSERT_NE(eq.CheckStatistics(rg),
                  duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE)
          << "zonemap of row " << g;
        ASSERT_NE(eq.CheckStatistics(merged),
                  duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE)
          << "merged stats of row " << g;
      }
      CheckPatchedFilter(
        *con.context, patched, r.Ctx(), model,
        duckdb::BoundComparisonExpression::Create(
          duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
          std::make_unique<duckdb::BoundReferenceExpression>(c.type, 0),
          std::make_unique<duckdb::BoundConstantExpression>(c.bound)),
        irs::NullCheckKind::None,
        [&](const duckdb::Value& v) { return !v.IsNull() && v >= c.bound; });
      ASSERT_FALSE(HasFatalFailure());
      auto is_null = std::make_unique<duckdb::BoundOperatorExpression>(
        duckdb::ExpressionType::OPERATOR_IS_NULL, duckdb::LogicalType::BOOLEAN);
      is_null->GetChildrenMutable().push_back(
        std::make_unique<duckdb::BoundReferenceExpression>(c.type, 0));
      CheckPatchedFilter(*con.context, patched, r.Ctx(), model,
                         std::move(is_null), irs::NullCheckKind::IsNull,
                         [](const duckdb::Value& v) { return v.IsNull(); });
      ASSERT_FALSE(HasFatalFailure());
    }
  }
}

TEST_F(ColumnFilterTest, FilterGathersSkipBlocksWithoutOfferedRows) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 6000;
  constexpr uint64_t kBlockRows = 1024;
  const ValueOf value_of = [](uint64_t g) {
    return g % 11 == 0
             ? duckdb::Value{duckdb::LogicalType::VARCHAR}
             : duckdb::Value{absl::StrCat("tenant-", (g * 7919) % 300)};
  };
  const std::string bound = "tenant-150";
  duckdb::Connection con{Db()};
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, kBlockRows,
              value_of, {.forced = COMPRESSION_DICT_FSST});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().size(), 4u);
  const duckdb::ExpressionFilter filter{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
      std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::VARCHAR, 0),
      std::make_unique<duckdb::BoundConstantExpression>(duckdb::Value{bound}))};
  auto filter_state =
    duckdb::TableFilterState::Initialize(*con.context, filter);
  for (const bool first_block : {true, false}) {
    SCOPED_TRACE(first_block ? "first block offered" : "last block offered");
    auto state = col->InitScan(r.Ctx());
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
      const auto span =
        std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
      const auto offered_block =
        (first_block ? anchor : anchor + span - 1) / kBlockRows;
      duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
      duckdb::idx_t offered = 0;
      for (duckdb::idx_t i = 0; i < span; ++i) {
        if ((anchor + i) / kBlockRows == offered_block) {
          sel.set_index(offered++, i);
        }
      }
      duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
      const auto kept =
        col->GatherFilter(state, anchor, span, sel, offered, *filter_state,
                          irs::NullCheckKind::None, out);
      std::vector<uint64_t> want;
      for (duckdb::idx_t i = 0; i < span; ++i) {
        const auto v = value_of(anchor + i);
        if ((anchor + i) / kBlockRows == offered_block && !v.IsNull() &&
            v.GetValue<std::string>() >= bound) {
          want.push_back(i);
        }
      }
      ASSERT_EQ(kept, want.size()) << "span at " << anchor;
      for (duckdb::idx_t i = 0; i < kept; ++i) {
        ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
      }
    }
  }
}

TEST_F(ColumnFilterTest, DictionaryConjunctionsIntersectTheirRanges) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 9000;
  const ValueOf value_of = [](uint64_t g) {
    return g % 13 == 0
             ? duckdb::Value{duckdb::LogicalType::VARCHAR}
             : duckdb::Value{absl::StrCat("tenant-", (g * 7919) % 300)};
  };
  duckdb::Connection con{Db()};
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, 4096, value_of,
              {.forced = COMPRESSION_DICT_FSST});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  using Cmp = duckdb::ExpressionType;
  const auto compare = [](Cmp cmp, std::string_view key) {
    return duckdb::BoundComparisonExpression::Create(
      cmp,
      std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::VARCHAR, 0),
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value{std::string{key}}));
  };
  const auto either = [&] {
    auto any =
      std::make_unique<duckdb::BoundConjunctionExpression>(Cmp::CONJUNCTION_OR);
    any->GetChildrenMutable().push_back(
      compare(Cmp::COMPARE_EQUAL, "tenant-1"));
    any->GetChildrenMutable().push_back(
      compare(Cmp::COMPARE_EQUAL, "tenant-200"));
    return any;
  };
  struct Conjunction {
    std::string name;
    std::function<std::unique_ptr<duckdb::Expression>()> make;
    std::function<bool(std::string_view)> holds;
  };
  const Conjunction conjunctions[] = {
    {"range first",
     [&] {
       auto all = std::make_unique<duckdb::BoundConjunctionExpression>(
         Cmp::CONJUNCTION_AND);
       all->GetChildrenMutable().push_back(
         compare(Cmp::COMPARE_GREATERTHAN, "tenant-150"));
       all->GetChildrenMutable().push_back(either());
       return all;
     },
     [](std::string_view v) { return v == "tenant-200"; }},
    {"either first",
     [&] {
       auto all = std::make_unique<duckdb::BoundConjunctionExpression>(
         Cmp::CONJUNCTION_AND);
       all->GetChildrenMutable().push_back(either());
       all->GetChildrenMutable().push_back(
         compare(Cmp::COMPARE_GREATERTHAN, "tenant-150"));
       return all;
     },
     [](std::string_view v) { return v == "tenant-200"; }},
    {"disjoint",
     [&] {
       auto all = std::make_unique<duckdb::BoundConjunctionExpression>(
         Cmp::CONJUNCTION_AND);
       all->GetChildrenMutable().push_back(
         compare(Cmp::COMPARE_LESSTHAN, "tenant-100"));
       all->GetChildrenMutable().push_back(
         compare(Cmp::COMPARE_GREATERTHAN, "tenant-200"));
       return all;
     },
     [](std::string_view) { return false; }},
  };
  for (const auto& c : conjunctions) {
    SCOPED_TRACE(c.name);
    const duckdb::ExpressionFilter filter{c.make()};
    auto filter_state =
      duckdb::TableFilterState::Initialize(*con.context, filter);
    auto state = col->InitScan(r.Ctx());
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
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
      std::vector<uint64_t> want;
      for (duckdb::idx_t i = 0; i < span; ++i) {
        const auto v = value_of(anchor + i);
        if (!v.IsNull() && c.holds(v.GetValue<std::string>())) {
          want.push_back(i);
        }
      }
      ASSERT_EQ(kept, want.size()) << "span at " << anchor;
      for (duckdb::idx_t i = 0; i < kept; ++i) {
        ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
      }
    }
  }
}

TEST_F(ColumnFilterTest, DictionaryFiltersOnBlobsMatchTheValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 9000;
  const ValueOf value_of = [](uint64_t g) {
    return g % 13 == 0
             ? duckdb::Value{duckdb::LogicalType::BLOB}
             : duckdb::Value::BLOB(absl::StrCat("tenant-", (g * 7919) % 300));
  };
  duckdb::Connection con{Db()};
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  WriteColumn(dir, kId, duckdb::LogicalType::BLOB, kRows, 4096, value_of,
              {.forced = COMPRESSION_DICT_FSST});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->DataBlocks().front().codec->type, COMPRESSION_DICT_FSST);
  const auto key = duckdb::Value::BLOB("tenant-42");
  const duckdb::ExpressionFilter filter{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_EQUAL,
      std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::BLOB, 0),
      std::make_unique<duckdb::BoundConstantExpression>(key))};
  auto filter_state =
    duckdb::TableFilterState::Initialize(*con.context, filter);
  auto state = col->InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
    const auto span = std::min<uint64_t>(kRows - anchor, STANDARD_VECTOR_SIZE);
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i < span; ++i) {
      sel.set_index(i, i);
    }
    duckdb::Vector out{duckdb::LogicalType::BLOB, STANDARD_VECTOR_SIZE};
    const auto kept =
      col->GatherFilter(state, anchor, span, sel, span, *filter_state,
                        irs::NullCheckKind::None, out);
    std::vector<uint64_t> want;
    for (duckdb::idx_t i = 0; i < span; ++i) {
      if (const auto v = value_of(anchor + i); !v.IsNull() && v == key) {
        want.push_back(i);
      }
    }
    ASSERT_EQ(kept, want.size()) << "span at " << anchor;
    for (duckdb::idx_t i = 0; i < kept; ++i) {
      ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
    }
  }
}

TEST_F(ColumnFilterTest, FilterWindowsThatPassTheColumnEndFilterItsRows) {
  constexpr uint32_t kRgSize = 4096;
  constexpr uint64_t kRows = 5000;
  constexpr irs::field_id kId = 1;
  const ValueOf value_of = [](uint64_t g) {
    return g % 11 == 0 ? duckdb::Value{duckdb::LogicalType::BIGINT}
                       : duckdb::Value::BIGINT(static_cast<int64_t>(g % 300));
  };
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  WriteColumn(dir, kId, duckdb::LogicalType::BIGINT, kRows, kRgSize, value_of);
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->RowCount(), kRows);
  duckdb::Connection con{Db()};
  const duckdb::ExpressionFilter filter{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_LESSTHAN,
      std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::BIGINT, 0),
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value::BIGINT(100)))};
  auto filter_state =
    duckdb::TableFilterState::Initialize(*con.context, filter);
  auto state = col->InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
    const duckdb::idx_t span = STANDARD_VECTOR_SIZE;
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    duckdb::idx_t offered = 0;
    for (duckdb::idx_t i = 0; i < span && anchor + i < kRows; i += 2) {
      sel.set_index(offered++, i);
    }
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    const auto kept =
      col->GatherFilter(state, anchor, span, sel, offered, *filter_state,
                        irs::NullCheckKind::None, out);
    std::vector<uint64_t> want;
    for (duckdb::idx_t i = 0; i < span && anchor + i < kRows; i += 2) {
      const auto v = value_of(anchor + i);
      if (!v.IsNull() && v.GetValue<int64_t>() < 100) {
        want.push_back(i);
      }
    }
    ASSERT_EQ(kept, want.size()) << "span at " << anchor;
    for (duckdb::idx_t i = 0; i < kept; ++i) {
      ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
    }
  }
}

TEST_F(ColumnFilterTest, RangeFiltersOnSortedLz4DictionariesMatchTheValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 9000;
  const auto mix = [](uint64_t z) {
    z += 0x9E3779B97F4A7C15ULL;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  };
  const auto clustered = [&](uint64_t k) {
    std::string s;
    for (uint64_t i = 0; i < 12; ++i) {
      absl::StrAppend(&s, absl::Hex(mix(k / 4 * 16 + i), absl::kZeroPad16));
    }
    return absl::StrCat(s, "/", k % 4);
  };
  const ValueOf value_of = [&](uint64_t g) {
    return g % 13 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                       : duckdb::Value{clustered(mix(g) % 4000)};
  };
  duckdb::Connection con{Db()};
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, 4096, value_of,
              {.forced = COMPRESSION_DICT_LZ4});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  for (size_t block = 0; block != col->DataBlocks().size(); ++block) {
    ASSERT_EQ(col->DataBlocks()[block].codec->type, COMPRESSION_DICT_LZ4);
    const auto segment = col->OpenSegment(block, r.Ctx());
    const auto info = segment->function.get_segment_info(*segment);
    ASSERT_EQ(info.at("sorted"), "true") << "block " << block;
  }
  using Cmp = duckdb::ExpressionType;
  for (const auto cmp :
       {Cmp::COMPARE_LESSTHAN, Cmp::COMPARE_GREATERTHANOREQUALTO}) {
    SCOPED_TRACE(duckdb::ExpressionTypeToString(cmp));
    const std::string bound = clustered(2001);
    const duckdb::ExpressionFilter filter{
      duckdb::BoundComparisonExpression::Create(
        cmp,
        std::make_unique<duckdb::BoundReferenceExpression>(
          duckdb::LogicalType::VARCHAR, 0),
        std::make_unique<duckdb::BoundConstantExpression>(
          duckdb::Value{bound}))};
    auto filter_state =
      duckdb::TableFilterState::Initialize(*con.context, filter);
    auto state = col->InitScan(r.Ctx());
    for (uint64_t anchor = 0; anchor < kRows; anchor += STANDARD_VECTOR_SIZE) {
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
      std::vector<uint64_t> want;
      for (duckdb::idx_t i = 0; i < span; ++i) {
        const auto v = value_of(anchor + i);
        if (v.IsNull()) {
          continue;
        }
        const auto s = v.GetValue<std::string>();
        if (cmp == Cmp::COMPARE_LESSTHAN ? s < bound : s >= bound) {
          want.push_back(i);
        }
      }
      ASSERT_EQ(kept, want.size()) << "span at " << anchor;
      for (duckdb::idx_t i = 0; i < kept; ++i) {
        ASSERT_EQ(sel.get_index(i), want[i]) << "span at " << anchor;
      }
    }
  }
}

TEST_F(ColumnFilterTest,
       RangeFiltersOnASortedLz4DictionaryDecodedByAScanMatchTheValues) {
  constexpr irs::field_id kId = 1;
  constexpr uint64_t kRows = 2 * STANDARD_VECTOR_SIZE;
  const auto mix = [](uint64_t z) {
    z += 0x9E3779B97F4A7C15ULL;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  };
  const auto clustered = [&](uint64_t k) {
    std::string s;
    for (uint64_t i = 0; i < 12; ++i) {
      absl::StrAppend(&s, absl::Hex(mix(k / 4 * 16 + i), absl::kZeroPad16));
    }
    return absl::StrCat(s, "/", k % 4);
  };
  const ValueOf value_of = [&](uint64_t g) {
    return g % 13 == 0 ? duckdb::Value{duckdb::LogicalType::VARCHAR}
                       : duckdb::Value{clustered(mix(g) % 4000)};
  };
  duckdb::Connection con{Db()};
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  WriteColumn(dir, kId, duckdb::LogicalType::VARCHAR, kRows, kRows, value_of,
              {.forced = COMPRESSION_DICT_LZ4});
  irs::SegmentReader r = irs::tests::OpenColReader(dir, "seg");
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_GT(col->DataBlocks().front().tuple_count, STANDARD_VECTOR_SIZE);
  for (size_t block = 0; block != col->DataBlocks().size(); ++block) {
    ASSERT_EQ(col->DataBlocks()[block].codec->type, COMPRESSION_DICT_LZ4);
    const auto segment = col->OpenSegment(block, r.Ctx());
    ASSERT_EQ(segment->function.get_segment_info(*segment).at("sorted"), "true")
      << "block " << block;
  }
  using Cmp = duckdb::ExpressionType;
  for (const auto cmp :
       {Cmp::COMPARE_LESSTHAN, Cmp::COMPARE_GREATERTHANOREQUALTO}) {
    SCOPED_TRACE(duckdb::ExpressionTypeToString(cmp));
    const std::string bound = clustered(2001);
    const duckdb::ExpressionFilter filter{
      duckdb::BoundComparisonExpression::Create(
        cmp,
        std::make_unique<duckdb::BoundReferenceExpression>(
          duckdb::LogicalType::VARCHAR, 0),
        std::make_unique<duckdb::BoundConstantExpression>(
          duckdb::Value{bound}))};
    auto filter_state =
      duckdb::TableFilterState::Initialize(*con.context, filter);
    auto state = col->InitScan(r.Ctx());
    duckdb::Vector scanned{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    ASSERT_EQ(col->Scan(state, scanned, STANDARD_VECTOR_SIZE),
              STANDARD_VECTOR_SIZE);
    for (uint64_t g = 0; g < STANDARD_VECTOR_SIZE; ++g) {
      const auto got = scanned.GetValue(g);
      const auto want = value_of(g);
      ASSERT_EQ(got.IsNull(), want.IsNull()) << "row " << g;
      if (!want.IsNull()) {
        ASSERT_EQ(got.GetValue<std::string>(), want.GetValue<std::string>())
          << "row " << g;
      }
    }
    constexpr uint64_t kAnchor = STANDARD_VECTOR_SIZE;
    constexpr duckdb::idx_t kSpan = STANDARD_VECTOR_SIZE;
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i < kSpan; ++i) {
      sel.set_index(i, i);
    }
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE};
    const auto kept =
      col->GatherFilter(state, kAnchor, kSpan, sel, kSpan, *filter_state,
                        irs::NullCheckKind::None, out);
    std::vector<uint64_t> want;
    for (duckdb::idx_t i = 0; i < kSpan; ++i) {
      const auto v = value_of(kAnchor + i);
      if (v.IsNull()) {
        continue;
      }
      const auto s = v.GetValue<std::string>();
      if (cmp == Cmp::COMPARE_LESSTHAN ? s < bound : s >= bound) {
        want.push_back(i);
      }
    }
    ASSERT_FALSE(want.empty());
    ASSERT_EQ(kept, want.size());
    for (duckdb::idx_t i = 0; i < kept; ++i) {
      ASSERT_EQ(sel.get_index(i), want[i]);
      ASSERT_EQ(out.GetValue(want[i]).GetValue<std::string>(),
                value_of(kAnchor + want[i]).GetValue<std::string>());
    }
  }
}

TEST_F(ColumnFilterTest, FiltersAcrossTheEndOfAValidityBlockReadTheirRows) {
  constexpr irs::field_id kId = 1;
  constexpr uint32_t kRg = STANDARD_VECTOR_SIZE;
  constexpr uint64_t kRows = 2 * kRg;
  constexpr uint64_t kSplit = 1000;
  const ValueOf value_of = [](uint64_t g) {
    return g >= kRg && g % 7 == 0
             ? duckdb::Value{duckdb::LogicalType::BIGINT}
             : duckdb::Value::BIGINT(static_cast<int64_t>(g * 7919 % 1000));
  };
  const auto dir = DatabaseDir(Db(), TestEnv::MemoryRoot());
  WriteColumn(dir, kId, duckdb::LogicalType::BIGINT, kRows, kRg, value_of,
              {.forced = COMPRESSION_BITPACKING});
  auto metas = dir.ReadMeta("seg").columns;
  ASSERT_EQ(metas.size(), 1);
  auto& validity = metas.front().validity;
  ASSERT_EQ(validity.size(), 2);
  ASSERT_EQ(validity.front().codec->type, COMPRESSION_EMPTY);
  ASSERT_EQ(validity.front().tuple_count, kRg);
  ASSERT_NE(validity.back().codec->type, COMPRESSION_EMPTY);
  const auto* empty = validity.front().codec;
  validity.front().tuple_count = kRg - kSplit;
  validity.insert(validity.begin(),
                  irs::ColumnBlockMeta{
                    .statistics = duckdb::BaseStatistics::CreateEmpty(
                      duckdb::LogicalType{duckdb::LogicalTypeId::VALIDITY}),
                    .tuple_count = kSplit,
                    .codec = empty,
                  });
  irs::SegmentReader r{dir.Buffers(),
                       dir.Open(irs::FileName("seg", irs::kColFile),
                                duckdb::MappedFileAccess::SEQUENTIAL),
                       irs::SegmentMeta{.columns = std::move(metas)}};
  const auto* col = r.Column(kId);
  ASSERT_NE(col, nullptr);
  ASSERT_EQ(col->DataBlocks().size(), 2);
  duckdb::Connection con{Db()};
  const duckdb::ExpressionFilter filter{
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_LESSTHAN,
      std::make_unique<duckdb::BoundReferenceExpression>(
        duckdb::LogicalType::BIGINT, 0),
      std::make_unique<duckdb::BoundConstantExpression>(
        duckdb::Value::BIGINT(500)))};
  auto filter_state =
    duckdb::TableFilterState::Initialize(*con.context, filter);
  auto state = col->InitScan(r.Ctx());
  for (uint64_t anchor = 0; anchor < kRows; anchor += kRg) {
    duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
    for (duckdb::idx_t i = 0; i < kRg; ++i) {
      sel.set_index(i, i);
    }
    duckdb::Vector out{duckdb::LogicalType::BIGINT, STANDARD_VECTOR_SIZE};
    const auto kept =
      col->GatherFilter(state, anchor, kRg, sel, kRg, *filter_state,
                        irs::NullCheckKind::None, out);
    std::vector<uint64_t> want;
    for (uint64_t g = anchor; g < anchor + kRg; ++g) {
      const auto v = value_of(g);
      if (!v.IsNull() && v.GetValue<int64_t>() < 500) {
        want.push_back(g);
      }
    }
    ASSERT_EQ(kept, want.size()) << "anchor " << anchor;
    for (duckdb::idx_t k = 0; k < kept; ++k) {
      const auto row = anchor + sel.get_index(k);
      ASSERT_EQ(row, want[k]);
      ASSERT_EQ(out.GetValue(sel.get_index(k)).ToString(),
                value_of(row).ToString())
        << "row " << row;
    }
  }
}

}  // namespace
}  // namespace sdb::test
