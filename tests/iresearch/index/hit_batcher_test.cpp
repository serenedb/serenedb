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
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <functional>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/index/hit_batcher.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/index/table_filter_iterator.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_operator_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "formats/column/test_cs_helpers.hpp"
#include "index_dir.hpp"
#include "test_resources.hpp"
#include "tests_shared.hpp"

namespace {

constexpr irs::field_id kKind = 1;
constexpr irs::field_id kNote = 2;
constexpr irs::field_id kParts = 3;
constexpr uint64_t kRows = 50'000;
constexpr uint64_t kWindow = STANDARD_VECTOR_SIZE;
constexpr uint32_t kRowGroup = 4 * kWindow;

duckdb::LogicalType TypeOf(irs::field_id id) {
  switch (id) {
    case kKind:
      return duckdb::LogicalType::INTEGER;
    case kNote:
      return duckdb::LogicalType::VARCHAR;
    default:
      return duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
  }
}

duckdb::Value ValueOf(irs::field_id id, uint64_t row) {
  switch (id) {
    case kKind:
      return row % 97 == 0
               ? duckdb::Value{TypeOf(id)}
               : duckdb::Value::INTEGER(static_cast<int32_t>(row % 10));
    case kNote:
      return row % 7 == 3
               ? duckdb::Value{TypeOf(id)}
               : duckdb::Value{absl::StrCat("the note of row number ", row)};
    default: {
      if (row % 11 == 5) {
        return duckdb::Value{TypeOf(id)};
      }
      std::vector<duckdb::Value> parts;
      for (uint64_t i = 0; i != row % 4; ++i) {
        parts.push_back(duckdb::Value::INTEGER(static_cast<int32_t>(row + i)));
      }
      return duckdb::Value::LIST(duckdb::LogicalType::INTEGER,
                                 std::move(parts));
    }
  }
}

float ScoreOf(uint64_t row) { return static_cast<float>(row % 1000); }

struct Condition {
  irs::field_id field = 0;
  std::unique_ptr<duckdb::ExpressionFilter> filter;
  std::function<bool(uint64_t)> keeps;
  bool is_score = false;

  irs::ColFilterSpec Spec() const {
    return {.field = field, .filter = filter.get(), .is_score = is_score};
  }
};

std::unique_ptr<duckdb::ExpressionFilter> AtLeast(duckdb::Value bound) {
  const auto type = bound.type();
  return std::make_unique<duckdb::ExpressionFilter>(
    duckdb::BoundComparisonExpression::Create(
      duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
      std::make_unique<duckdb::BoundReferenceExpression>(type, 0),
      std::make_unique<duckdb::BoundConstantExpression>(std::move(bound))));
}

std::unique_ptr<duckdb::ExpressionFilter> NotNull(irs::field_id id) {
  auto test = std::make_unique<duckdb::BoundOperatorExpression>(
    duckdb::ExpressionType::OPERATOR_IS_NOT_NULL, duckdb::LogicalType::BOOLEAN);
  test->GetChildrenMutable().push_back(
    std::make_unique<duckdb::BoundReferenceExpression>(TypeOf(id), 0));
  return std::make_unique<duckdb::ExpressionFilter>(std::move(test));
}

struct Batch {
  size_t size;
  uint64_t scanned;
};

class HitBatcherTest : public ::testing::Test {
 protected:
  HitBatcherTest() {
    irs::ColWriter writer{_dir.Tracker("seg")};
    for (const auto id : {kKind, kNote, kParts}) {
      auto& column =
        writer.OpenColumn(id, TypeOf(id), {.row_group_size = kRowGroup});
      for (uint64_t first = 0; first < kRows; first += kWindow) {
        const auto n = std::min(kRows - first, kWindow);
        duckdb::Vector values{TypeOf(id), kWindow};
        for (uint64_t i = 0; i != n; ++i) {
          values.SetValue(i, ValueOf(id, first + i));
        }
        duckdb::FlatVector::SetSize(values, n);
        column.Append(values, n);
      }
    }
    writer.Commit(kRows);
    _dir.Seal("seg", *writer.TakeReader());
    _written = tests::MakeSegment(1, kRows, kRows, 0,
                                  irs::tests::MakeCsReader(_dir, "seg"));
  }

  void Check(std::span<const irs::field_id> columns,
             std::span<const Condition* const> conditions, uint64_t rows,
             const std::function<bool(uint64_t)>& is_hit,
             std::vector<Batch>& batches) {
    std::vector<irs::ColumnstoreProjection> projections;
    std::vector<duckdb::LogicalType> types;
    for (const auto id : columns) {
      projections.push_back({.output_slot = types.size(), .column_id = id});
      types.push_back(TypeOf(id));
    }
    std::vector<irs::ColFilterSpec> specs;
    for (const auto* condition : conditions) {
      specs.push_back(condition->Spec());
    }
    duckdb::DataChunk output;
    output.Initialize(*_con.context, types);
    irs::ColFilterStateCache states;
    irs::HitBatcher batcher{projections, irs::field_limits::invalid(), true,
                            false};
    const auto segment = _written.View();
    batcher.BeginSegment(0, segment, _con.context.get(), &states, specs);
    std::vector<uint64_t> found;
    const auto emit = [&](uint64_t scanned) {
      output.Reset();
      const auto batch = batcher.Emit(output);
      output.SetChildCardinality(batch.count);
      ASSERT_LE(batch.count, kWindow);
      ASSERT_EQ(batch.count, batch.docs.size());
      ASSERT_EQ(batch.count, batch.scores.size());
      if (batch.count == 0) {
        ASSERT_FALSE(batches.empty());
        ASSERT_LE(32, batches.back().size);
      }
      batches.push_back({.size = batch.count, .scanned = scanned});
      if (batch.count == 0) {
        return;
      }
      for (size_t i = 0; i != batch.count; ++i) {
        const uint64_t row = batch.docs[i];
        found.push_back(row);
        ASSERT_EQ(ScoreOf(row), batch.scores[i]) << "row " << row;
        for (size_t slot = 0; slot != columns.size(); ++slot) {
          ASSERT_TRUE(duckdb::Value::NotDistinctFrom(
            output.data[slot].GetValue(i), ValueOf(columns[slot], row)))
            << "column " << columns[slot] << " of row " << row;
        }
      }
    };
    std::vector<uint64_t> expected;
    for (uint64_t row = 0; row < rows;) {
      const auto span = batcher.OpenWindow(row);
      if (span == 0) {
        ASSERT_NO_FATAL_FAILURE(emit(row));
        continue;
      }
      EXPECT_LE(std::min(kWindow, rows - row), span);
      const auto end = std::min(rows, row + span);
      auto* docs = batcher.WindowHead();
      auto* scores = batcher.ScoreHead();
      duckdb::idx_t n = 0;
      for (; row != end; ++row) {
        if (!is_hit(row)) {
          continue;
        }
        docs[n] = row;
        scores[n] = ScoreOf(row);
        ++n;
        if (absl::c_all_of(conditions, [&](const Condition* condition) {
              return condition->keeps(row);
            })) {
          expected.push_back(row);
        }
      }
      batcher.CommitWindow(n);
    }
    while (!batcher.Empty()) {
      if (!batcher.Ready()) {
        batcher.Finalize();
      }
      if (batcher.Ready()) {
        ASSERT_NO_FATAL_FAILURE(emit(rows));
      }
    }
    ASSERT_EQ(expected, found);
  }

  duckdb::Connection _con;
  tests::IndexDir _dir{TestEnv::MemoryRoot()};
  irs::WrittenSegment _written;
};

TEST_F(HitBatcherTest, FilteredHitsKeepTheirRowsAndValues) {
  const Condition kind{
    .field = kKind,
    .filter = AtLeast(duckdb::Value::INTEGER(4)),
    .keeps = [](uint64_t row) { return row % 97 != 0 && row % 10 >= 4; },
  };
  const Condition every_kind{
    .field = kKind,
    .filter = AtLeast(duckdb::Value::INTEGER(0)),
    .keeps = [](uint64_t row) { return row % 97 != 0; },
  };
  const Condition note{
    .field = kNote,
    .filter = NotNull(kNote),
    .keeps = [](uint64_t row) { return row % 7 != 3; },
  };
  const Condition parts{
    .field = kParts,
    .filter = NotNull(kParts),
    .keeps = [](uint64_t row) { return row % 11 != 5; },
  };
  const Condition score{
    .filter = AtLeast(duckdb::Value::FLOAT(300)),
    .keeps = [](uint64_t row) { return row % 1000 >= 300; },
    .is_score = true,
  };
  const std::vector<std::vector<const Condition*>> filters{
    {},       {&kind},  {&every_kind},   {&note},
    {&parts}, {&score}, {&score, &kind}, {&kind, &note, &parts, &score},
  };
  const std::vector<std::vector<irs::field_id>> projections{
    {kKind, kNote, kParts},
    {kNote},
    {kParts, kKind},
    {},
  };
  struct Hits {
    std::string_view name;
    std::function<bool(uint64_t)> hit;
  };
  const std::vector<Hits> patterns{
    {"one row in 40", [](uint64_t row) { return row % 40 == 0; }},
    {"one row in 900", [](uint64_t row) { return row % 900 == 0; }},
    {"every third row", [](uint64_t row) { return row % 3 == 0; }},
    {"every row", [](uint64_t) { return true; }},
    {"a few rows, then a full window",
     [](uint64_t row) {
       return row / kWindow % 3 == 2 ? row % 2 == 0 : row % 300 == 0;
     }},
    {"runs of 70 rows", [](uint64_t row) { return row % 5000 < 70; }},
    {"the last row", [](uint64_t row) { return row == kRows - 1; }},
    {"none", [](uint64_t) { return false; }},
  };
  for (const auto& pattern : patterns) {
    for (size_t f = 0; f != filters.size(); ++f) {
      for (size_t p = 0; p != projections.size(); ++p) {
        SCOPED_TRACE(testing::Message()
                     << pattern.name << ", filters " << f << ", columns " << p);
        std::vector<Batch> batches;
        Check(projections[p], filters[f], kRows, pattern.hit, batches);
        ASSERT_FALSE(HasFailure());
      }
    }
  }
}

TEST_F(HitBatcherTest, SparseHitsFillBatches) {
  std::vector<Batch> batches;
  Check(
    {}, {}, 1'000'000, [](uint64_t row) { return row % 100 == 0; }, batches);
  ASSERT_FALSE(HasFailure());
  ASSERT_EQ(6, batches.size());
  for (size_t i = 0; i + 1 != batches.size(); ++i) {
    EXPECT_LT(kWindow - 64, batches[i].size) << "batch " << i;
  }
}

TEST_F(HitBatcherTest, OneWindowWithoutRowsFollowsAFullOne) {
  const Condition kind{
    .field = kKind,
    .filter = AtLeast(duckdb::Value::INTEGER(4)),
    .keeps = [](uint64_t row) { return row % 97 != 0 && row % 10 >= 4; },
  };
  const Condition* const conditions[] = {&kind};
  const irs::field_id columns[] = {kKind, kNote};
  std::vector<Batch> batches;
  Check(
    columns, conditions, 24 * kWindow,
    [](uint64_t row) { return row / kWindow % 4 == 0 || row % 10 == 0; },
    batches);
  ASSERT_FALSE(HasFailure());
  ASSERT_EQ(12, batches.size());
  for (size_t i = 0; i != batches.size(); ++i) {
    EXPECT_EQ(i % 2 == 0, batches[i].size != 0) << "batch " << i;
  }
}

TEST_F(HitBatcherTest, FilteredBatchWaitsForAnEighthOfTheHitsBefore) {
  const Condition score{
    .filter = AtLeast(duckdb::Value::FLOAT(300)),
    .keeps = [](uint64_t row) { return row % 1000 >= 300; },
    .is_score = true,
  };
  const Condition* const conditions[] = {&score};
  constexpr uint64_t kEvery = 500;
  constexpr uint64_t kScanned = 2'000'000;
  std::vector<Batch> batches;
  Check(
    {}, conditions, kScanned, [](uint64_t row) { return row % kEvery == 0; },
    batches);
  ASSERT_FALSE(HasFailure());
  ASSERT_LT(1, batches.size());
  EXPECT_GT(kScanned / kWindow / 16, batches.size());
  EXPECT_EQ(kWindow, batches.front().scanned);
  const auto hits = [](uint64_t scanned) {
    return (scanned + kEvery - 1) / kEvery;
  };
  for (size_t i = 1; i != batches.size(); ++i) {
    const auto before = hits(batches[i - 1].scanned);
    EXPECT_GE(before + before / 8 + kWindow / kEvery + 1,
              hits(batches[i].scanned))
      << "batch " << i;
  }
}

}  // namespace
