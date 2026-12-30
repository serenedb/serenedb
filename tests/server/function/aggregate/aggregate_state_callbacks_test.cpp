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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <utility>

#include "iresearch/io/buffer/memory_budget.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {
namespace {

struct OffsetSumBindData : public FunctionData {
  explicit OffsetSumBindData(int64_t offset_p) : offset(offset_p) {}

  int64_t offset;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<OffsetSumBindData>(offset);
  }
  bool Equals(const FunctionData& other_p) const override {
    return offset == downCast<OffsetSumBindData>(other_p).offset;
  }
};

struct OffsetSumState {
  int64_t sum;
  int64_t offset_seen;
};

std::unique_ptr<FunctionData> OffsetSumBind(BindAggregateFunctionInput& input) {
  auto& arguments = input.GetArguments();
  D_ASSERT(arguments.size() == 2);
  if (!arguments[1]->IsFoldable()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("offset_sum: the offset argument must be constant"));
  }
  Value offset_val =
    ExpressionExecutor::EvaluateScalar(input.GetClientContext(), *arguments[1]);
  return std::make_unique<OffsetSumBindData>(offset_val.GetValue<int64_t>());
}

idx_t OffsetSumSize(AggregateStateInput& input) {
  if (!input.bind_data) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("offset_sum: state size callback received no bind data"));
  }
  return sizeof(OffsetSumState);
}

void OffsetSumInit(AggregateStateInput& input, data_ptr_t* states,
                   idx_t count) {
  auto& bind = downCast<OffsetSumBindData>(*input.bind_data);
  for (idx_t i = 0; i < count; i++) {
    auto& state = *reinterpret_cast<OffsetSumState*>(states[i]);
    state.sum = 0;
    state.offset_seen = bind.offset;
  }
}

void OffsetSumUpdate(Vector inputs[], AggregateInputData&, idx_t input_count,
                     Vector& state_vector, idx_t count) {
  D_ASSERT(input_count == 2);
  UnifiedVectorFormat sdata;
  state_vector.ToUnifiedFormat(sdata);
  auto states = UnifiedVectorFormat::GetData<OffsetSumState*>(sdata);

  UnifiedVectorFormat vdata;
  inputs[0].ToUnifiedFormat(vdata);
  auto vals = UnifiedVectorFormat::GetData<int64_t>(vdata);
  for (idx_t i = 0; i < count; i++) {
    auto vidx = vdata.sel->get_index(i);
    if (!vdata.validity.RowIsValid(vidx)) {
      continue;
    }
    auto& state = *states[sdata.sel->get_index(i)];
    state.sum += vals[vidx];
  }
}

void OffsetSumCombine(Vector& source, Vector& target, AggregateInputData&,
                      idx_t count) {
  UnifiedVectorFormat sdata;
  source.ToUnifiedFormat(sdata);
  auto sources = UnifiedVectorFormat::GetData<OffsetSumState*>(sdata);
  auto targets = FlatVector::GetDataMutable<OffsetSumState*>(target);
  for (idx_t i = 0; i < count; i++) {
    auto& s = *sources[sdata.sel->get_index(i)];
    auto& t = *targets[i];

    t.sum += s.sum;
  }
}

void OffsetSumFinalize(Vector& state_vector, AggregateFinalizeInputData&,
                       Vector& result, idx_t count, idx_t offset) {
  UnifiedVectorFormat sdata;
  state_vector.ToUnifiedFormat(sdata);
  auto states = UnifiedVectorFormat::GetData<OffsetSumState*>(sdata);
  auto res = FlatVector::GetDataMutable<int64_t>(result);
  for (idx_t i = 0; i < count; i++) {
    auto& state = *states[sdata.sel->get_index(i)];
    res[offset + i] = state.sum + state.offset_seen;
  }
}

struct HeldState {
  int64_t* value;
};

enum class Stage : uint8_t {
  None,
  Update,
  Combine,
  Finalize,
};

std::atomic<int64_t> gHeld{0};
std::atomic<idx_t> gUpdated{0};
std::atomic<Stage> gStop{Stage::None};
Connection* gConnection = nullptr;

void StopAt(Stage stage) {
  if (gStop != stage) {
    return;
  }
  if (gConnection) {
    gConnection->Interrupt();
  } else {
    SharedBudget budget{1};
    Allocator allocator{&budget};
    auto data = allocator.Allocate(65536);
  }
}

idx_t HeldSize(AggregateStateInput&) { return sizeof(HeldState); }

void HeldInit(AggregateStateInput&, data_ptr_t* states, idx_t count) {
  for (idx_t i = 0; i < count; i++) {
    reinterpret_cast<HeldState*>(states[i])->value = nullptr;
  }
}

void HeldUpdate(Vector inputs[], AggregateInputData&, idx_t,
                Vector& state_vector, idx_t count) {
  UnifiedVectorFormat sdata;
  state_vector.ToUnifiedFormat(sdata);
  auto states = UnifiedVectorFormat::GetData<HeldState*>(sdata);
  auto values = inputs[0].Values<int64_t>();
  for (idx_t i = 0; i < count; i++) {
    auto& state = *states[sdata.sel->get_index(i)];
    if (!state.value) {
      state.value = new int64_t(0);
      gHeld++;
    }
    *state.value += values[i].GetValue();
  }

  if (gUpdated.fetch_add(count) + count >= 150000) {
    StopAt(Stage::Update);
  }
}

void HeldCombine(Vector& source, Vector& target, AggregateInputData&,
                 idx_t count) {
  UnifiedVectorFormat sdata;
  source.ToUnifiedFormat(sdata);
  auto sources = UnifiedVectorFormat::GetData<HeldState*>(sdata);
  auto targets = FlatVector::GetDataMutable<HeldState*>(target);
  for (idx_t i = 0; i < count; i++) {
    auto& from = *sources[sdata.sel->get_index(i)];
    auto& to = *targets[i];
    if (!from.value) {
      continue;
    }
    if (!to.value) {
      to.value = from.value;
      from.value = nullptr;
      continue;
    }
    *to.value += *from.value;
  }
  StopAt(Stage::Combine);
}

void HeldFinalize(Vector& state_vector, AggregateFinalizeInputData&,
                  Vector& result, idx_t count, idx_t offset) {
  UnifiedVectorFormat sdata;
  state_vector.ToUnifiedFormat(sdata);
  auto states = UnifiedVectorFormat::GetData<HeldState*>(sdata);
  auto results = FlatVector::GetDataMutable<int64_t>(result);
  for (idx_t i = 0; i < count; i++) {
    auto& state = *states[sdata.sel->get_index(i)];
    results[offset + i] = state.value ? *state.value : 0;
  }
  StopAt(Stage::Finalize);
}

void HeldDestroy(Vector& state_vector, AggregateInputData&, idx_t count) {
  auto states = FlatVector::GetData<HeldState*>(state_vector);
  for (idx_t i = 0; i < count; i++) {
    if (states[i]->value) {
      delete states[i]->value;
      states[i]->value = nullptr;
      gHeld--;
    }
  }
}

void RegisterStateCallbacks(BuiltinFunctions& loader) {
  for (const bool combine : {false, true}) {
    AggregateFunction offset{combine ? "offset_sum" : "offset_sum_no_combine",
                             {LogicalType::BIGINT, LogicalType::BIGINT},
                             LogicalType::BIGINT,
                             OffsetSumSize,
                             OffsetSumInit,
                             OffsetSumUpdate,
                             combine ? OffsetSumCombine : nullptr,
                             OffsetSumFinalize,
                             FunctionNullHandling::DEFAULT_NULL_HANDLING,
                             nullptr,
                             OffsetSumBind};
    offset.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
    loader.AddFunction(std::move(offset));
  }
  AggregateFunction held{
    "held_sum", {LogicalType::BIGINT}, LogicalType::BIGINT, HeldSize, HeldInit,
    HeldUpdate, HeldCombine,           HeldFinalize};
  held.SetStateDestructorCallback(HeldDestroy);
  loader.AddFunction(std::move(held));
}

SDB_TEST_FUNCTIONS kStateCallbacks{"aggregate state callbacks",
                                   &RegisterStateCallbacks};

TEST(AggregateCallbacksTest, SizeAndInitializationReceiveBindings) {
  Connection con;
  auto simple = con.Query(
    "SELECT offset_sum(v, 100), offset_sum(v, 0), offset_sum(v, 7) FROM "
    "(VALUES (1),(2),(3),(NULL)) t(v)");
  simple->ThrowIfError();
  EXPECT_EQ(simple->Collection().GetValue(0, 0), Value::BIGINT(106));
  EXPECT_EQ(simple->Collection().GetValue(1, 0), Value::BIGINT(6));
  EXPECT_EQ(simple->Collection().GetValue(2, 0), Value::BIGINT(13));

  auto groups = con.Query(
    "SELECT k, offset_sum(v, 10) FROM (VALUES ('a', 1), ('a', 2), ('b', 5)) "
    "t(k,v) GROUP BY k ORDER BY k");
  groups->ThrowIfError();
  ASSERT_EQ(groups->RowCount(), 2);
  EXPECT_EQ(groups->Collection().GetValue(1, 0), Value::BIGINT(13));
  EXPECT_EQ(groups->Collection().GetValue(1, 1), Value::BIGINT(15));

  auto window = con.Query(
    "SELECT offset_sum(v, 1000) OVER () FROM (VALUES (1),(2),(3)) t(v)");
  window->ThrowIfError();
  ASSERT_EQ(window->RowCount(), 3);
  EXPECT_EQ(window->Collection().GetValue(0, 0), Value::BIGINT(1006));
}

TEST(AggregateCallbacksTest, UsingKeyUnionWithoutCombine) {
  Connection con;
  auto result = con.Query(
    "WITH RECURSIVE t(k, v) USING KEY (k, offset_sum_no_combine(v, 0) AS v) AS "
    "("
    "VALUES (1::BIGINT, 1::BIGINT) UNION SELECT k, v + 1 FROM t WHERE v < 4) "
    "TABLE t");
  result->ThrowIfError();
  ASSERT_EQ(result->RowCount(), 1);
  EXPECT_EQ(result->Collection().GetValue(0, 0), Value::BIGINT(1));
  EXPECT_EQ(result->Collection().GetValue(1, 0), Value::BIGINT(7));
}

TEST(AggregateCallbacksTest,
     HashStatesAreDestroyedOnInterruptAndAllocationFailure) {
  const tests::ScopedSetting threads{"threads", Value::BIGINT(4)};
  Connection con;
  absl::Cleanup clear = [] {
    gStop = Stage::None;
    gConnection = nullptr;
  };
  for (const auto* key : {"v % 50000", "[v % 50000]::BIGINT[1]"}) {
    const auto sql = absl::StrCat(
      "SELECT sum(s) FROM (SELECT ", key,
      " AS g, held_sum(v) AS s FROM range(200000) t(v) GROUP BY g)");
    gStop = Stage::None;
    auto complete = con.Query(sql);
    complete->ThrowIfError();
    EXPECT_EQ(complete->Collection().GetValue(0, 0).ToString(), "19999900000");
    EXPECT_EQ(gHeld.load(), 0);
    for (const bool interrupt : {true, false}) {
      gConnection = interrupt ? &con : nullptr;
      for (const auto stage :
           {Stage::Update, Stage::Combine, Stage::Finalize}) {
        SCOPED_TRACE(key);
        SCOPED_TRACE(static_cast<int>(stage));
        SCOPED_TRACE(interrupt);
        gUpdated = 0;
        gStop = stage;
        auto failed = con.Query(sql);
        ASSERT_TRUE(failed->HasError());
        EXPECT_EQ(failed->GetErrorObject().errcode,
                  interrupt ? ERRCODE_QUERY_CANCELED : ERRCODE_OUT_OF_MEMORY);
        EXPECT_EQ(gHeld.load(), 0);
      }
    }
  }
}

}  // namespace
}  // namespace duckdb
