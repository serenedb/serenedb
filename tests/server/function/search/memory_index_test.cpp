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

#include <gtest/gtest.h>

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/token_sink.hpp"
#include "iresearch/index/inverter/columnar_flush.hpp"
#include "iresearch/index/inverter/fields_inverter.hpp"
#include "iresearch/search/filters/all.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/meta/attribute_provider.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/search/highlight/memory_index.hpp"
#include "server/function/search/highlight/memory_posting.hpp"
#include "server/function/search/ts_offsets.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "tests/server/engine_context.hpp"

namespace sdb::connector {
namespace {

TEST(MemoryIndexTest, PositionsExposeOnlyOffsets) {
  auto& memory = duckdb::Allocator::DefaultAllocator();
  irs::FieldsInverter fields{memory};
  auto* field =
    fields.Emplace(1, irs::StringLayout::kStrings,
                   irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                     irs::IndexFeatures::Offs);
  ASSERT_TRUE(field->InvertKeywords([](auto&& emit) {
    emit(duckdb::string_t{"fox", 3}, 2);
    emit(duckdb::string_t{"fox", 3}, 5);
  }));
  irs::ScatterScratch scratch;
  irs::ScatteredField rows{memory, scratch};
  rows.Reset(*field);
  highlight::MemoryPosting posting{rows, {.docs_count = 2, .freq = 2}};
  ASSERT_EQ(2, posting.Seek(0));
  auto& positions = posting.Positions();
  const auto* offsets = irs::get<irs::OffsAttr>(positions);
  ASSERT_NE(nullptr, offsets);
  EXPECT_EQ(nullptr, irs::get<irs::PayAttr>(positions));
  ASSERT_TRUE(positions.next());
  EXPECT_EQ(0, offsets->start);
  EXPECT_EQ(3, offsets->end);
  EXPECT_FALSE(positions.next());
  ASSERT_EQ(5, posting.Seek(3));
  EXPECT_TRUE(positions.next());
  EXPECT_EQ(irs::doc_limits::kEOF, posting.Seek(6));
}

TEST(MemoryIndexTest, RejectsBackwardsTokenOffsets) {
  auto index =
    highlight::LightweightMemoryIndex::Create(std::make_shared<irs::All>(), 1);
  auto& sink = index.Begin({.offsets = true});
  sink.BeginValue(0, 7);
  sink.Emit<irs::TokenLayout::TermsPosOffs>(duckdb::string_t{"fox", 3},
                                            irs::Offs{4, 7});
  sink.Emit<irs::TokenLayout::TermsPosOffs>(duckdb::string_t{"red", 3},
                                            irs::Offs{0, 3});
  sink.EndValue();
  try {
    sink.Finish();
    FAIL() << "accepted non-monotonic token offsets";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(ERRCODE_INTERNAL_ERROR, e.Code());
    EXPECT_EQ(
      "could not index the text to highlight: the tokenizer produced invalid "
      "token offsets",
      e.Message());
  }
}

TEST(MemoryIndexTest, PreservesPositionLimitError) {
  auto index =
    highlight::LightweightMemoryIndex::Create(std::make_shared<irs::All>(), 1);
  auto& sink = index.Begin({.explicit_pos = true, .offsets = true});
  sink.BeginValue(0, 3);
  sink.Emit<irs::TokenLayout::TermsPosOffs>(
    duckdb::string_t{"fox", 3}, irs::pos_limits::max() + 1, irs::Offs{0, 3});
  sink.EndValue();
  try {
    sink.Finish();
    FAIL() << "accepted a position past the limit";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(ERRCODE_PROGRAM_LIMIT_EXCEEDED, e.Code());
  }
}

TEST(MemoryIndexTest, RejectsOffsetsWithoutSearchFilter) {
  using LT = duckdb::LogicalType;
  duckdb::ScalarFunction fn{"ts_offsets",
                            {LT::VARCHAR, LT::VARCHAR},
                            LT::LIST(LT::INTEGER),
                            OffsetsScalarFn};
  fn.SetFallible();
  fn.SetInitStateCallback(InitOffsetsLocalState);
  std::vector<std::unique_ptr<duckdb::Expression>> args;
  for (const auto* text : {"", "red fox"}) {
    args.emplace_back(
      std::make_unique<duckdb::BoundConstantExpression>(duckdb::Value{text}));
  }
  duckdb::BoundFunctionExpression expr{duckdb::BoundScalarFunction{fn},
                                       std::move(args),
                                       std::make_unique<OffsetsBindData>()};
  try {
    duckdb::ExpressionExecutor::EvaluateScalar(sdb::test::EngineContext(),
                                               expr);
    FAIL() << "computed offsets without a search filter";
  } catch (const irs::SqlException& e) {
    EXPECT_EQ(ERRCODE_INVALID_PARAMETER_VALUE, e.Code());
    EXPECT_EQ(
      "ts_offsets() requires an inverted index scan in the same sub-query",
      e.Message());
  }
}

}  // namespace
}  // namespace sdb::connector
