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
#include <absl/synchronization/mutex.h>
#include <absl/synchronization/notification.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <thread>
#include <vector>

#include "iresearch/io/buffer/block_size.hpp"
#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/partition_info.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/scan/column_data_scan.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/server/test_functions.hpp"

namespace duckdb {
namespace {

struct ScanGroup final : GlobalTableFunctionState {
  explicit ScanGroup(idx_t tasks) : tasks{tasks} {}
  idx_t MaxThreads() const final { return tasks; }
  const idx_t tasks;
  std::atomic<idx_t> started{0};
  std::atomic<idx_t> resumed{0};
  absl::Notification ready;
};

struct ScanMember final : LocalTableFunctionState {
  bool parked = false;
};

std::unique_ptr<FunctionData> BindGroup(ClientContext&, TableFunctionBindInput&,
                                        std::vector<LogicalType>& types,
                                        std::vector<Identifier>& names) {
  types.push_back(LogicalType::BIGINT);
  names.emplace_back("i");
  return nullptr;
}

template<idx_t Size>
std::unique_ptr<GlobalTableFunctionState> InitGroup(ClientContext&,
                                                    TableFunctionInitInput&) {
  return std::make_unique<ScanGroup>(Size);
}

std::unique_ptr<LocalTableFunctionState> InitMember(ExecutionContext&,
                                                    TableFunctionInitInput&,
                                                    GlobalTableFunctionState*) {
  return std::make_unique<ScanMember>();
}

void MeetPair(ClientContext&, TableFunctionInput& input, DataChunk&) {
  auto& group = downCast<ScanGroup>(*input.global_state);
  if (++group.started == group.tasks) {
    group.ready.Notify();
  }
  if (!group.ready.WaitForNotificationWithTimeout(absl::Seconds(10))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("scan ran without its peer"));
  }
}

void ParkGroup(ClientContext&, TableFunctionInput& input, DataChunk&) {
  auto& group = downCast<ScanGroup>(*input.global_state);
  auto& member = downCast<ScanMember>(*input.local_state);
  if (member.parked) {
    if (++group.resumed == group.tasks - 1) {
      group.ready.Notify();
    }
    return;
  }
  if (!input.interrupt_state || !input.blockable ||
      input.results_execution_mode !=
        AsyncResultsExecutionMode::TASK_EXECUTOR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("scan does not support parking"));
  }
  {
    absl::MutexLock guard{input.blockable->lock};
    if (++group.started < group.tasks) {
      member.parked = input.blockable->BlockTask(*input.interrupt_state);
      if (!member.parked) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("could not park scan"));
      }
      input.async_result = AsyncResultType::BLOCKED;
      return;
    }
    input.blockable->UnblockTasks();
  }
  if (!group.ready.WaitForNotificationWithTimeout(absl::Seconds(10))) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("tasks did not resume while releaser was running"));
  }
}

struct ScanGate {
  std::thread::id driver = std::this_thread::get_id();
  std::atomic_flag first_worker;
  absl::Notification worker;
  absl::Notification release;
};

std::atomic<ScanGate*> gScanGate = nullptr;

void PassGate(DataChunk& args, ExpressionState&, Vector& result) {
  auto* gate = gScanGate.load();
  if (gate->driver == std::this_thread::get_id()) {
    if (!gate->worker.WaitForNotificationWithTimeout(absl::Seconds(10))) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("no worker took a scan task"));
    }
  } else {
    if (!gate->first_worker.test_and_set()) {
      gate->worker.Notify();
    }
    if (!gate->release.WaitForNotificationWithTimeout(absl::Seconds(10))) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("query driver did not park"));
    }
  }
  result.Reference(args.data[0]);
}

void RegisterDriverProbes(BuiltinFunctions& loader) {
  loader.AddFunction(TableFunction{
    "meet_pair", {}, MeetPair, BindGroup, InitGroup<2>, InitMember});
  loader.AddFunction(TableFunction{
    "park_group", {}, ParkGroup, BindGroup, InitGroup<4>, InitMember});
  loader.AddFunction(ScalarFunction{
    "pass_scan_gate", {LogicalType::BIGINT}, LogicalType::BIGINT, PassGate});
}

SDB_TEST_FUNCTIONS kDriverProbes{"driver probes", &RegisterDriverProbes};

TEST(DriverSchedulingTest, ParkedTasksResumeBeforeTheReleasingTaskReturns) {
  const tests::ScopedSetting threads{"threads", Value::BIGINT(5)};
  Connection con;
  auto result = con.Submit("SELECT count(*) FROM park_group()");
  result->Complete();
  result->ThrowIfError();
  EXPECT_EQ(result->Collection().GetValue(0, 0), Value::BIGINT(0));
}

TEST(DriverSchedulingTest, AWorkerCanDriveAlongsideAnotherScanTask) {
  const tests::ScopedSetting threads{"threads", Value::BIGINT(3)};
  Connection con;
  absl::Notification done;
  TaskExecutor executor{*con.context};
  executor.ScheduleTask(
    [&] {
      auto result =
        con.Submit("SELECT count(*) FROM meet_pair()", {.caller_drives = true});
      result->Complete();
      result->ThrowIfError();
      done.Notify();
    },
    "DriveScan");
  EXPECT_TRUE(done.WaitForNotificationWithTimeout(absl::Seconds(15)));
  executor.WorkOnTasks();
}

TEST(DriverSchedulingTest, ADriverWakesForWorkAndForInterruption) {
  const tests::ScopedSetting threads{"threads", Value::BIGINT(2)};
  Connection con;
  con.Query("CREATE TEMP TABLE gated AS SELECT i FROM range(1000000) t(i)")
    ->ThrowIfError();
  for (const bool interrupt : {false, true}) {
    ScanGate gate;
    gScanGate.store(&gate);
    absl::Cleanup clear = [] { gScanGate.store(nullptr); };
    auto result = con.Submit(
      "SELECT sum(pass_scan_gate(i)) FROM gated",
      {.result_eagerness = ResultEagerness::FORCED, .caller_drives = true});
    result->ThrowIfError();
    bool parked = false;
    bool woke_to_work = false;
    auto state = QueryResultState::NOT_READY;
    while (!IsObservable(state)) {
      auto wake = std::make_shared<absl::Notification>();
      state = result->ExecuteTask([wake] { wake->Notify(); });
      if (state == QueryResultState::NOT_READY) {
        woke_to_work |= parked;
      } else if (!IsObservable(state)) {
        if (!parked) {
          parked = true;
          if (interrupt) {
            con.Interrupt();
          }
          gate.release.Notify();
        }
        ASSERT_TRUE(wake->WaitForNotificationWithTimeout(absl::Seconds(10)));
      }
    }
    EXPECT_TRUE(parked);
    if (interrupt) {
      EXPECT_EQ(state, QueryResultState::EXECUTION_ERROR);
      EXPECT_TRUE(result->HasError());
    } else {
      EXPECT_TRUE(woke_to_work);
      result->ThrowIfError();
      EXPECT_EQ(result->Collection().GetValue(0, 0).ToString(), "499999500000");
    }
  }
}

TEST(DriverSchedulingTest, AsyncPoolFollowsSessionOverrides) {
  Connection con;
  auto& scheduler = irs::Runtime::Get().Scheduler();
  EXPECT_EQ(TaskScheduler::QueryAsyncThreads(*con.context),
            scheduler.NumberOfAsyncThreads());
  con.Query("SET async_threads = 1")->ThrowIfError();
  EXPECT_EQ(TaskScheduler::QueryAsyncThreads(*con.context), 1);
  EXPECT_EQ(TaskScheduler::QueryAsyncPool(*con.context),
            TaskSchedulerType::ASYNC);
  con.Query("SET async_threads = 0")->ThrowIfError();
  EXPECT_EQ(TaskScheduler::QueryAsyncPool(*con.context),
            TaskSchedulerType::REGULAR);
  con.Query("RESET async_threads")->ThrowIfError();
  EXPECT_EQ(TaskScheduler::QueryAsyncThreads(*con.context),
            scheduler.NumberOfAsyncThreads());
}

TEST(DriverSchedulingTest, OrderedBatchesKeepSourceParallelism) {
  const tests::ScopedSetting threads{"threads", Value::BIGINT(8)};
  Connection con;
  ColumnDataCollection rows{irs::Runtime::Get().Buffers(),
                            {LogicalType::BIGINT}};
  DataChunk chunk;
  rows.InitializeScanChunk(chunk);
  chunk.data[0].Sequence(0, 1, STANDARD_VECTOR_SIZE);
  chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
  const auto parallelism = [&](const OperatorPartitionInfo& partition) {
    PhysicalPlan plan{con.context->memory};
    auto& scan = plan.Make<PhysicalColumnDataScan>(
      rows.Types(), PhysicalOperatorType::COLUMN_DATA_SCAN, rows.Count(), rows);
    return scan.GetGlobalSourceState(*con.context, partition)->MaxThreads();
  };
  for (size_t i = 0; i < 16; ++i) {
    rows.Append(chunk);
  }
  EXPECT_EQ(parallelism(OperatorPartitionInfo::NoPartitionInfo()), 16);
  EXPECT_EQ(parallelism(OperatorPartitionInfo::BatchIndex()), 8);
  EXPECT_EQ(
    parallelism(OperatorPartitionInfo::BatchIndex(DEFAULT_ROW_GROUP_SIZE)), 8);
  for (size_t i = 16; i <= DEFAULT_ROW_GROUP_SIZE * 8 / STANDARD_VECTOR_SIZE;
       ++i) {
    rows.Append(chunk);
  }
  EXPECT_EQ(parallelism(OperatorPartitionInfo::BatchIndex()), 9);
}

}  // namespace
}  // namespace duckdb
