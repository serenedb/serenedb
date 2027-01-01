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

#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <thread>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/table_function.hpp"
#include "server/session/connection.hpp"
#include "server/session/query_parameters.hpp"
#include "server/session/result/query_result.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/server/test_functions.hpp"

namespace sdb {
namespace {

constexpr auto kWait = absl::Seconds(30);

class FinishGate {
 public:
  void Reset(bool fail) {
    absl::MutexLock lock{&_mutex};
    _blockable = nullptr;
    _parked = false;
    _resumed = false;
    _open = false;
    _fail = fail;
  }

  void Park(duckdb::StateWithBlockableTasks& state) {
    absl::MutexLock lock{&_mutex};
    _blockable = &state;
    _parked = true;
  }

  bool Resume() {
    absl::MutexLock lock{&_mutex};
    _resumed = true;
    const bool opened = _mutex.AwaitWithTimeout(absl::Condition{&_open}, kWait);
    return _fail || !opened;
  }

  bool AwaitParked() {
    absl::MutexLock lock{&_mutex};
    return _mutex.AwaitWithTimeout(absl::Condition{&_parked}, kWait);
  }

  bool AwaitResumed() {
    absl::MutexLock lock{&_mutex};
    return _mutex.AwaitWithTimeout(absl::Condition{&_resumed}, kWait);
  }

  void Unblock() {
    duckdb::StateWithBlockableTasks* state = nullptr;
    {
      absl::MutexLock lock{&_mutex};
      state = _blockable;
    }
    absl::MutexLock guard{state->lock};
    state->UnblockTasks();
  }

  void Open() {
    absl::MutexLock lock{&_mutex};
    _open = true;
  }

 private:
  absl::Mutex _mutex;
  duckdb::StateWithBlockableTasks* _blockable ABSL_GUARDED_BY(_mutex) = nullptr;
  bool _parked ABSL_GUARDED_BY(_mutex) = false;
  bool _resumed ABSL_GUARDED_BY(_mutex) = false;
  bool _open ABSL_GUARDED_BY(_mutex) = false;
  bool _fail ABSL_GUARDED_BY(_mutex) = false;
};

FinishGate gGate;

struct FinishGateTask final : duckdb::LocalTableFunctionState {
  bool parked = false;
};

std::unique_ptr<duckdb::FunctionData> FinishGateBind(
  duckdb::ClientContext&, duckdb::TableFunctionBindInput&,
  std::vector<duckdb::LogicalType>& return_types,
  std::vector<duckdb::Identifier>& names) {
  return_types.push_back(duckdb::LogicalType::BIGINT);
  names.emplace_back("i");
  return nullptr;
}

std::unique_ptr<duckdb::GlobalTableFunctionState> FinishGateInitGlobal(
  duckdb::ClientContext&, duckdb::TableFunctionInitInput&) {
  return std::make_unique<duckdb::GlobalTableFunctionState>();
}

std::unique_ptr<duckdb::LocalTableFunctionState> FinishGateInitLocal(
  duckdb::ExecutionContext&, duckdb::TableFunctionInitInput&,
  duckdb::GlobalTableFunctionState*) {
  return std::make_unique<FinishGateTask>();
}

void FinishGateScan(duckdb::ClientContext&, duckdb::TableFunctionInput& input,
                    duckdb::DataChunk&) {
  auto& task = irs::utils::downCast<FinishGateTask>(*input.local_state);
  if (task.parked) {
    if (gGate.Resume()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("finish_gate failed"));
    }
    return;
  }
  if (!input.interrupt_state || !input.blockable ||
      input.results_execution_mode !=
        duckdb::AsyncResultsExecutionMode::TASK_EXECUTOR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("finish_gate cannot park"));
  }
  absl::MutexLock guard{input.blockable->lock};
  task.parked = input.blockable->BlockTask(*input.interrupt_state);
  if (!task.parked) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("finish_gate cannot park"));
  }
  gGate.Park(*input.blockable);
  input.async_result = duckdb::AsyncResultType::BLOCKED;
}

void RegisterFinishGate(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(duckdb::TableFunction("finish_gate", {}, FinishGateScan,
                                           FinishGateBind, FinishGateInitGlobal,
                                           FinishGateInitLocal));
}

SDB_TEST_FUNCTIONS kFinishGate{"finish gate", &RegisterFinishGate};

class QueryResultOnFinished : public ::testing::Test {
 private:
  const tests::ScopedSetting _threads{"threads", duckdb::Value::BIGINT(4)};
};

class FinishCount {
 public:
  std::function<void()> Callback() {
    return [this] {
      absl::MutexLock lock{&_mutex};
      ++_count;
      _fired = true;
      _thread = std::this_thread::get_id();
    };
  }

  size_t Count() {
    absl::MutexLock lock{&_mutex};
    return _count;
  }

  std::thread::id Thread() {
    absl::MutexLock lock{&_mutex};
    return _thread;
  }

  bool AwaitFirst() {
    absl::MutexLock lock{&_mutex};
    return _mutex.AwaitWithTimeout(absl::Condition{&_fired}, kWait);
  }

 private:
  absl::Mutex _mutex;
  size_t _count ABSL_GUARDED_BY(_mutex) = 0;
  bool _fired ABSL_GUARDED_BY(_mutex) = false;
  std::thread::id _thread ABSL_GUARDED_BY(_mutex);
};

duckdb::QueryParameters Forced() {
  duckdb::QueryParameters parameters;
  parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
  return parameters;
}

std::unique_ptr<duckdb::QueryResult> Submit(
  duckdb::Connection& con, std::string_view query,
  const duckdb::QueryParameters& parameters = {}) {
  auto handle = con.Submit(query, parameters);
  EXPECT_FALSE(handle->HasError()) << handle->GetError();
  return handle;
}

void ExpectAnswers(duckdb::Connection& con) {
  auto next = con.Query("SELECT 42");
  ASSERT_FALSE(next->HasError()) << next->GetError();
  EXPECT_EQ(next->Collection().GetValue(0, 0), duckdb::Value::INTEGER(42));
}

TEST_F(QueryResultOnFinished, FiresOnceOnAWorkerWhenTheLastPipelineCompletes) {
  gGate.Reset(false);
  duckdb::Connection con;

  auto handle = Submit(con, "SELECT count(*) FROM finish_gate()", Forced());
  ASSERT_TRUE(gGate.AwaitParked());
  FinishCount finished;
  handle->OnFinished(finished.Callback());
  gGate.Unblock();
  ASSERT_TRUE(gGate.AwaitResumed());
  EXPECT_EQ(finished.Count(), 0U);
  gGate.Open();
  ASSERT_TRUE(finished.AwaitFirst());
  EXPECT_NE(finished.Thread(), std::this_thread::get_id());
  EXPECT_EQ(handle->Collection().GetValue(0, 0).GetValue<int64_t>(), 0);
  EXPECT_EQ(finished.Count(), 1U);
}

TEST_F(QueryResultOnFinished, AParkedDriversWakeRunsWithoutTheExecutorLock) {
  gGate.Reset(false);
  duckdb::Connection con;

  auto handle = Submit(con, "SELECT count(*) FROM finish_gate()", Forced());
  ASSERT_TRUE(gGate.AwaitParked());
  FinishCount woken;
  const std::function<void()> wake = [&, count = woken.Callback()] {
    EXPECT_FALSE(duckdb::Executor::Get(*con.context).IsCancelled());
    count();
  };
  auto status = duckdb::QueryResultState::NOT_READY;
  while (status == duckdb::QueryResultState::NOT_READY) {
    status = handle->ExecuteTask(wake);
  }
  ASSERT_FALSE(duckdb::IsObservable(status));
  EXPECT_EQ(woken.Count(), 0U);
  gGate.Unblock();
  ASSERT_TRUE(woken.AwaitFirst());
  gGate.Open();
  handle->Complete();
  ASSERT_FALSE(handle->HasError()) << handle->GetError();
  EXPECT_EQ(handle->Collection().GetValue(0, 0).GetValue<int64_t>(), 0);
  EXPECT_EQ(woken.Count(), 1U);
}

TEST_F(QueryResultOnFinished, FiresOnceWhenAWorkerFailsTheQuery) {
  gGate.Reset(true);
  duckdb::Connection con;

  auto handle = Submit(con, "SELECT count(*) FROM finish_gate()", Forced());
  ASSERT_TRUE(gGate.AwaitParked());
  FinishCount finished;
  handle->OnFinished(finished.Callback());
  gGate.Unblock();
  ASSERT_TRUE(gGate.AwaitResumed());
  EXPECT_EQ(finished.Count(), 0U);
  gGate.Open();
  ASSERT_TRUE(finished.AwaitFirst());
  EXPECT_NE(finished.Thread(), std::this_thread::get_id());
  handle->Complete();
  ASSERT_TRUE(handle->HasError());
  EXPECT_NE(handle->GetError().find("finish_gate failed"), std::string::npos);
  EXPECT_EQ(finished.Count(), 1U);
  ExpectAnswers(con);
}

TEST_F(QueryResultOnFinished,
       FiresOnTheThreadThatClosesOrReplacesARunningQuery) {
  gGate.Reset(false);
  duckdb::Connection con;

  auto closed = Submit(con, "SELECT count(*) FROM finish_gate()", Forced());
  ASSERT_TRUE(gGate.AwaitParked());
  FinishCount on_close;
  closed->OnFinished(on_close.Callback());
  EXPECT_EQ(on_close.Count(), 0U);
  closed->Close();
  EXPECT_EQ(on_close.Count(), 1U);
  EXPECT_EQ(on_close.Thread(), std::this_thread::get_id());

  gGate.Reset(false);
  auto replaced = Submit(con, "SELECT count(*) FROM finish_gate()", Forced());
  ASSERT_TRUE(gGate.AwaitParked());
  FinishCount on_replace;
  replaced->OnFinished(on_replace.Callback());
  EXPECT_EQ(on_replace.Count(), 0U);
  ExpectAnswers(con);
  EXPECT_EQ(on_replace.Count(), 1U);
  EXPECT_EQ(on_replace.Thread(), std::this_thread::get_id());
}

TEST_F(QueryResultOnFinished,
       FiresAtOnceOutsideTheContextLockOnAFinishedQuery) {
  duckdb::Connection con;

  auto handle =
    Submit(con, "SELECT count(*) FROM range(100000) t(i)", Forced());
  FinishCount finished;
  handle->OnFinished(finished.Callback());
  ASSERT_TRUE(finished.AwaitFirst());

  bool completed = false;
  handle->OnFinished([&] {
    handle->Complete();
    completed = true;
  });
  EXPECT_TRUE(completed);
  EXPECT_EQ(handle->Collection().GetValue(0, 0).GetValue<int64_t>(), 100000);

  bool fired = false;
  handle->OnFinished([&] { fired = true; });
  EXPECT_TRUE(fired);
  EXPECT_EQ(finished.Count(), 1U);
}

TEST_F(QueryResultOnFinished, FiresAtOnceOnAFailedOrClosedHandle) {
  duckdb::Connection con;

  auto failed = con.Submit("SELECT * FROM missing_table");
  EXPECT_TRUE(failed->HasError());
  bool fired = false;
  failed->OnFinished([&] { fired = true; });
  EXPECT_TRUE(fired);

  auto closed = Submit(con, "SELECT i FROM range(500000) t(i)");
  closed->Close();
  fired = false;
  closed->OnFinished([&] { fired = true; });
  EXPECT_TRUE(fired);

  auto replaced = Submit(con, "SELECT i FROM range(500000) t(i)");
  ExpectAnswers(con);
  fired = false;
  replaced->OnFinished([&] { fired = true; });
  EXPECT_TRUE(fired);
}

}  // namespace
}  // namespace sdb
