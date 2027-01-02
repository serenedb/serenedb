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
#include <absl/time/time.h>
#include <gtest/gtest.h>

#ifdef __linux__
#include <dirent.h>
#include <pthread.h>
#include <sched.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <deque>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <string>
#include <thread>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/task_scheduler_queue.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/scalar_function.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/result/query_result_stream.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/server/test_functions.hpp"

namespace {

constexpr int64_t kRows = 10'000'000;
#ifdef __linux__
constexpr char kWorkerThreadName[] = "sdb_worker";
#endif
constexpr std::string_view kIdleForAMinute =
  "scheduler_idle_workers_wait_a_minute";
constexpr std::chrono::milliseconds kUntilWorkersIdle{600};

std::atomic<size_t> gRunning{0};
std::atomic<size_t> gPeak{0};

void RecordThread(duckdb::DataChunk&, duckdb::ExpressionState&,
                  duckdb::Vector& result) {
  const auto running = ++gRunning;
  for (auto peak = gPeak.load();
       running > peak && !gPeak.compare_exchange_weak(peak, running);) {
  }
  const auto until =
    std::chrono::steady_clock::now() + std::chrono::microseconds(20);
  while (std::chrono::steady_clock::now() < until) {
  }
  --gRunning;
  result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  duckdb::ConstantVector::GetData<bool>(result)[0] = true;
}

std::atomic<size_t> gProbers{0};

void NeverMatches(duckdb::DataChunk&, duckdb::ExpressionState&,
                  duckdb::Vector& result) {
  thread_local bool counted = false;
  if (!counted) {
    counted = true;
    ++gProbers;
  }
  result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  duckdb::ConstantVector::GetData<bool>(result)[0] = false;
}

size_t PeakThreads(duckdb::Connection& con) {
  gPeak = 0;
  auto result =
    con.Query("SELECT count(*) FROM range(" + std::to_string(kRows) +
              ") t(i) WHERE record_thread(i)");
  EXPECT_FALSE(result->HasError()) << result->GetError();
  EXPECT_EQ(result->Collection().GetValue(0, 0), duckdb::Value::BIGINT(kRows));
  return gPeak;
}

void Exec(duckdb::Connection& con, const std::string& sql) {
  auto result = con.Query(sql);
  ASSERT_FALSE(result->HasError()) << sql << ": " << result->GetError();
}

duckdb::Value CurrentThreads(duckdb::Connection& con) {
  return con.Query("SELECT current_setting('threads')")
    ->Collection()
    .GetValue(0, 0);
}

void RegisterProbes(duckdb::BuiltinFunctions& loader) {
  duckdb::ScalarFunction record{"record_thread",
                                {duckdb::LogicalType::BIGINT},
                                duckdb::LogicalType::BOOLEAN,
                                RecordThread};
  record.SetVolatile();
  loader.AddFunction(std::move(record));
  duckdb::ScalarFunction never{"never_matches",
                               {duckdb::LogicalType::BIGINT},
                               duckdb::LogicalType::BOOLEAN,
                               NeverMatches};
  never.SetVolatile();
  loader.AddFunction(std::move(never));
}

SDB_TEST_FUNCTIONS kProbes{"thread probes", &RegisterProbes};

TEST(DuckDBThreads, SessionValueCapsItsQueries) {
  auto& scheduler = irs::Runtime::Get().Scheduler();
  const auto threads = scheduler.NumberOfThreads();
  duckdb::Connection con;
  duckdb::Connection other;
  Exec(con, "SET GLOBAL threads = 8");
  absl::Cleanup restore = [&] {
    Exec(con, "SET GLOBAL threads = " + std::to_string(threads));
  };

  Exec(con, "SET threads = 1");
  EXPECT_EQ(CurrentThreads(con), duckdb::Value::BIGINT(1));
  EXPECT_EQ(CurrentThreads(other), duckdb::Value::BIGINT(8));
  EXPECT_EQ(scheduler.NumberOfThreads(), 8U);
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*con.context), 1U);
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*other.context), 8U);
  EXPECT_EQ(PeakThreads(con), 1U);
  EXPECT_GT(PeakThreads(other), 1U);

  Exec(con, "SET SESSION threads = 3");
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*con.context), 3U);
  EXPECT_LE(PeakThreads(con), 3U);

  Exec(con, "SET threads = 100");
  EXPECT_EQ(CurrentThreads(con), duckdb::Value::BIGINT(100));
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*con.context), 8U);

  EXPECT_TRUE(con.Query("SET threads = 0")->HasError());
  EXPECT_EQ(CurrentThreads(con), duckdb::Value::BIGINT(100));

  Exec(con, "SET GLOBAL threads = 4");
  EXPECT_EQ(scheduler.NumberOfThreads(), 4U);
  EXPECT_EQ(CurrentThreads(con), duckdb::Value::BIGINT(100));
  EXPECT_EQ(CurrentThreads(other), duckdb::Value::BIGINT(4));
  EXPECT_EQ(duckdb::TaskScheduler::QueryThreads(*con.context), 4U);
  EXPECT_LE(PeakThreads(other), 4U);

  Exec(con, "RESET threads");
  EXPECT_EQ(CurrentThreads(con), duckdb::Value::BIGINT(4));
  EXPECT_EQ(scheduler.NumberOfThreads(), 4U);
}

TEST(DuckDBThreads, SearchParallelForKeepsToTheSessionValue) {
  const tests::ScopedSetting threads{"threads", duckdb::Value::BIGINT(8)};
  duckdb::Connection con;
  const auto peak = [&con] {
    std::atomic<size_t> running{0};
    std::atomic<size_t> peak{0};
    irs::ParallelFor(irs::QueryWorkers(*con.context), 64, [&](size_t) {
      const auto now = ++running;
      for (auto seen = peak.load();
           now > seen && !peak.compare_exchange_weak(seen, now);) {
      }
      const auto until =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(1);
      while (std::chrono::steady_clock::now() < until) {
      }
      --running;
    });
    return peak.load();
  };

  Exec(con, "SET threads = 1");
  EXPECT_EQ(peak(), 1U);

  Exec(con, "SET threads = 3");
  EXPECT_LE(peak(), 3U);
}

class FunctionTask final : public duckdb::Task {
 public:
  explicit FunctionTask(std::function<void()> fn) : _fn{std::move(fn)} {}

  duckdb::TaskExecutionResult Execute(duckdb::TaskExecutionMode) final {
    _fn();
    return duckdb::TaskExecutionResult::TASK_FINISHED;
  }

 private:
  std::function<void()> _fn;
};

class EndingTask final : public duckdb::Task {
 public:
  EndingTask(duckdb::TaskExecutionResult result, std::function<void()> at_end)
    : _result{result}, _at_end{std::move(at_end)} {}
  ~EndingTask() override { _at_end(); }

  duckdb::TaskExecutionResult Execute(duckdb::TaskExecutionMode) final {
    return _result;
  }
  void Deschedule() final {}

 private:
  duckdb::TaskExecutionResult _result;
  std::function<void()> _at_end;
};

void Start(duckdb::TaskScheduler& scheduler, size_t threads) {
  scheduler.SetThreads(threads, 0);
  scheduler.RelaunchThreads();
}

std::unique_ptr<duckdb::ProducerToken> NewQuery(
  duckdb::TaskScheduler& scheduler) {
  return scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
}

#ifdef __linux__
struct ThreadInfo {
  std::string name;
  std::string cpus;
};

std::map<std::string, ThreadInfo> Threads() {
  std::map<std::string, ThreadInfo> threads;
  auto* dir = opendir("/proc/self/task");
  if (!dir) {
    return threads;
  }
  while (auto* entry = readdir(dir)) {
    if (entry->d_name[0] == '.') {
      continue;
    }
    const auto task = std::string{"/proc/self/task/"} + entry->d_name;
    ThreadInfo info;
    std::ifstream comm{task + "/comm"};
    std::getline(comm, info.name);
    std::ifstream status{task + "/status"};
    std::string line;
    while (std::getline(status, line)) {
      if (line.starts_with("Cpus_allowed_list:")) {
        info.cpus = line.substr(line.find(':') + 1);
        info.cpus.erase(0, info.cpus.find_first_not_of(" \t"));
        break;
      }
    }
    threads.emplace(entry->d_name, std::move(info));
  }
  closedir(dir);
  return threads;
}
#endif

TEST(DuckDBThreads, WorkersHaveAtLeastTheStackOfTheProcess) {
#ifdef __linux__
  static constexpr size_t kLarge = size_t{96} << 20;
  static constexpr size_t kSmall = size_t{1} << 20;
  static constexpr size_t kSmallest = size_t{8} << 20;
  pthread_attr_t before;
  ASSERT_EQ(0, pthread_getattr_default_np(&before));
  const absl::Cleanup restore = [&] {
    pthread_setattr_default_np(&before);
    pthread_attr_destroy(&before);
  };
  const auto stack_of_worker = [](size_t of_process) {
    pthread_attr_t attributes;
    pthread_attr_init(&attributes);
    pthread_attr_setstacksize(&attributes, of_process);
    pthread_setattr_default_np(&attributes);
    pthread_attr_destroy(&attributes);
    duckdb::TaskScheduler scheduler;
    Start(scheduler, 2);
    auto producer = scheduler.CreateProducer();
    std::atomic<size_t> stack{0};
    scheduler.ScheduleTask(*producer, std::make_shared<FunctionTask>([&] {
      pthread_attr_t own;
      pthread_getattr_np(pthread_self(), &own);
      size_t size = 0;
      pthread_attr_getstacksize(&own, &size);
      pthread_attr_destroy(&own);
      stack = size;
    }));
    while (stack == 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return stack.load();
  };
  EXPECT_GE(stack_of_worker(kLarge), kLarge);
  const auto small = stack_of_worker(kSmall);
  EXPECT_GE(small, kSmallest);
  EXPECT_LT(small, kLarge);
#else
  GTEST_SKIP() << "Requires the default thread attributes of glibc";
#endif
}

TEST(DuckDBThreads, RelaunchFromPinnedWorkerKeepsWorkersApart) {
#ifdef __linux__
  cpu_set_t mask;
  if (sched_getaffinity(0, sizeof(mask), &mask) != 0 || CPU_COUNT(&mask) < 4) {
    GTEST_SKIP();
  }
  const auto before = Threads();
  const tests::ScopedSetting pin{"pin_threads", duckdb::Value{"on"}};
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 4);
  auto producer = scheduler.CreateProducer();
  std::atomic<bool> done{false};
  scheduler.ScheduleTask(*producer, std::make_shared<FunctionTask>([&] {
    Start(scheduler, 3);
    done = true;
  }));
  while (!done) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_EQ(scheduler.NumberOfThreads(), 3U);
  std::map<std::string, size_t> per_cpu;
  size_t pinned = 0;
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds(30);
  while (true) {
    per_cpu.clear();
    pinned = 0;
    for (const auto& [tid, info] : Threads()) {
      if (before.contains(tid) || info.name != kWorkerThreadName ||
          info.cpus.find_first_of(",-") != std::string::npos) {
        continue;
      }
      ++pinned;
      ++per_cpu[info.cpus];
    }
    if (pinned == 3 || std::chrono::steady_clock::now() > deadline) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_EQ(pinned, 3U);
  for (const auto& [cpu, count] : per_cpu) {
    EXPECT_EQ(count, 1U) << "cpu " << cpu;
  }
#else
  GTEST_SKIP() << "Requires Linux CPU affinity and /proc";
#endif
}

TEST(DuckDBThreads, RelaunchWhileAnotherWorkerRelaunchesDoesNotDeadlock) {
  auto& scheduler = *new duckdb::TaskScheduler;
  Start(scheduler, 4);
  auto producer = scheduler.CreateProducer();
  std::atomic<bool> relaunching{false};
  std::atomic<int> done{0};
  scheduler.ScheduleTask(*producer, std::make_shared<FunctionTask>([&] {
    while (!relaunching) {
      std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    scheduler.RelaunchThreads();
    ++done;
  }));
  scheduler.ScheduleTask(*producer, std::make_shared<FunctionTask>([&] {
    scheduler.SetThreads(3, 0);
    relaunching = true;
    scheduler.RelaunchThreads();
    ++done;
  }));
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds(30);
  while (done < 2 && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_EQ(done.load(), 2);
  EXPECT_EQ(scheduler.NumberOfThreads(), 3U);
  delete &scheduler;
}

struct SpinState {
  std::chrono::microseconds chunk{20};
  std::atomic<bool> stop{false};
  std::atomic<int64_t> chunks{0};
  std::atomic<int64_t> held_ns{0};
  std::atomic<int64_t> yields{0};
  std::atomic<int64_t> running{0};
  std::atomic<int64_t> finished{0};
};

class SpinTask final : public duckdb::Task {
 public:
  explicit SpinTask(SpinState& state) : _state{state} {}

  duckdb::TaskExecutionResult Execute(duckdb::TaskExecutionMode mode) final {
    ++_state.running;
    auto last = std::chrono::steady_clock::now();
    while (!_state.stop) {
      const auto until = last + _state.chunk;
      auto now = last;
      while (now < until) {
        now = std::chrono::steady_clock::now();
      }
      _state.held_ns += std::chrono::nanoseconds{now - last}.count();
      last = now;
      ++_state.chunks;
      if (duckdb::TaskScheduler::ShouldYield(mode)) {
        ++_state.yields;
        --_state.running;
        return duckdb::TaskExecutionResult::TASK_NOT_FINISHED;
      }
    }
    --_state.running;
    ++_state.finished;
    return duckdb::TaskExecutionResult::TASK_FINISHED;
  }

 private:
  SpinState& _state;
};

struct SpinQuery {
  SpinQuery(duckdb::TaskScheduler& scheduler, size_t tasks,
            std::chrono::microseconds chunk = std::chrono::microseconds{20})
    : producer{scheduler.CreateProducer(
        scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND))},
      count{tasks} {
    state.chunk = chunk;
    scheduler.ScheduleTask(
      *producer, std::make_shared<FunctionTask>([this, &scheduler] {
        std::vector<std::shared_ptr<duckdb::Task>> list;
        for (size_t i = 0; i < count; ++i) {
          list.push_back(std::make_shared<SpinTask>(state));
        }
        scheduler.ScheduleConcurrentTasks(*producer, list);
      }));
  }

  ~SpinQuery() {
    state.stop = true;
    const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (state.finished < static_cast<int64_t>(count) &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(state.finished.load(), static_cast<int64_t>(count));
  }

  SpinState state;
  std::unique_ptr<duckdb::ProducerToken> producer;
  size_t count;
};

bool WaitFor(const std::function<bool()>& condition) {
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!condition()) {
    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

void ExpectLightTasksToRunAtOnce(duckdb::TaskScheduler& scheduler) {
  constexpr int kTasks = 20;
  constexpr int kHeldUpByABusyMachine = 3;
  int slow = 0;
  for (int i = 0; i < kTasks; ++i) {
    auto producer = scheduler.CreateProducer(
      scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
    auto ran = std::make_shared<std::atomic<bool>>(false);
    const auto start = std::chrono::steady_clock::now();
    scheduler.ScheduleTask(
      *producer, std::make_shared<FunctionTask>([ran] { *ran = true; }));
    ASSERT_TRUE(WaitFor([&] { return ran->load(); }));
    if (std::chrono::steady_clock::now() - start >=
        std::chrono::milliseconds(100)) {
      ++slow;
    }
  }
  EXPECT_LE(slow, kHeldUpByABusyMachine);
}

TEST(DuckDBScheduler, QueryAloneIsNotInterrupted) {
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 4);
  SpinQuery query{scheduler, 4};
  ASSERT_TRUE(WaitFor([&] { return query.state.running == 4; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  EXPECT_EQ(query.state.yields.load(), 0);
}

TEST(DuckDBScheduler, LightTaskDoesNotWaitForHeavyTasks) {
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 4);
  SpinQuery heavy{scheduler, 4};
  ASSERT_TRUE(WaitFor([&] { return heavy.state.running == 4; }));
  ExpectLightTasksToRunAtOnce(scheduler);
}

TEST(DuckDBScheduler, LightTaskDoesNotWaitForJoinWithoutOutput) {
  auto& scheduler = irs::Runtime::Get().Scheduler();
  const tests::ScopedSetting threads{"threads", duckdb::Value::BIGINT(5)};
  gProbers = 0;
  std::vector<std::unique_ptr<duckdb::Connection>> heavy_cons;
  std::vector<std::thread> heavy;
  absl::Cleanup stop = [&] {
    for (auto& heavy_con : heavy_cons) {
      heavy_con->Interrupt();
    }
    for (auto& thread : heavy) {
      thread.join();
    }
  };
  for (int i = 0; i < 2; ++i) {
    auto& heavy_con =
      *heavy_cons.emplace_back(std::make_unique<duckdb::Connection>());
    heavy.emplace_back([&heavy_con] {
      heavy_con.Query(
        "SELECT count(*) FROM range(1000000) a(i), range(1000000) b(i) "
        "WHERE never_matches(a.i + b.i)");
    });
  }
  ASSERT_TRUE(WaitFor([] { return gProbers >= 4; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  ExpectLightTasksToRunAtOnce(scheduler);
}

TEST(DuckDBScheduler, ArrivalTakenWithoutSelectDoesNotHideNextArrival) {
  duckdb::TaskSchedulerQueue queue;
  auto first = std::make_shared<duckdb::SchedulerAccount>(
    queue, duckdb::SchedulerClass::FOREGROUND);
  queue.Publish(*first);
  ASSERT_TRUE(queue.HasArrivals());
  ASSERT_TRUE(queue.TakeArrival());
  EXPECT_FALSE(queue.HasArrivals());
  EXPECT_FALSE(queue.TakeArrival());
  auto second = std::make_shared<duckdb::SchedulerAccount>(
    queue, duckdb::SchedulerClass::FOREGROUND);
  queue.Publish(*second);
  EXPECT_TRUE(queue.HasArrivals());
  EXPECT_TRUE(queue.TakeArrival());
}

TEST(DuckDBScheduler, AccountGivenAWorkerIsNoLongerAnArrival) {
  duckdb::TaskSchedulerQueue queue;
  auto account = std::make_shared<duckdb::SchedulerAccount>(
    queue, duckdb::SchedulerClass::FOREGROUND);
  queue.Publish(*account);
  ASSERT_TRUE(queue.HasArrivals());
  queue.Attach(*account);
  EXPECT_FALSE(queue.HasArrivals());
  EXPECT_FALSE(queue.TakeArrival());
  queue.Detach(*account);
}

TEST(DuckDBScheduler, ListedAccountWithoutWorkerArrivesWithItsNextTask) {
  duckdb::TaskScheduler scheduler;
  duckdb::TaskSchedulerQueue queue;
  auto account = std::make_shared<duckdb::SchedulerAccount>(
    queue, duckdb::SchedulerClass::FOREGROUND);
  duckdb::ProducerToken producer{account};
  std::shared_ptr<duckdb::Task> task = std::make_shared<FunctionTask>([] {});
  queue.Attach(*account);
  ASSERT_TRUE(queue.Enqueue(producer, &task, 1, false));
  queue.Publish(*account);
  EXPECT_FALSE(queue.HasArrivals());
  ASSERT_TRUE(queue.Dequeue(*account, task));
  queue.Detach(*account);
  task = std::make_shared<FunctionTask>([] {});
  EXPECT_FALSE(queue.Enqueue(producer, &task, 1, false));
  EXPECT_TRUE(queue.HasArrivals());
  EXPECT_TRUE(queue.TakeArrival());
}

struct WaitingQuery {
  explicit WaitingQuery(duckdb::TaskSchedulerQueue& queue)
    : account{std::make_shared<duckdb::SchedulerAccount>(
        queue, duckdb::SchedulerClass::FOREGROUND)},
      producer{account} {
    std::shared_ptr<duckdb::Task> task = std::make_shared<FunctionTask>([] {});
    EXPECT_TRUE(queue.Enqueue(producer, &task, 1, false));
    queue.Publish(*account);
  }

  const std::shared_ptr<duckdb::SchedulerAccount> account;
  duckdb::ProducerToken producer;
};

TEST(DuckDBScheduler, FloorMovesByAFairShareToTheFirstWaitingQuery) {
  constexpr int64_t kTurn = duckdb::TaskSchedulerQueue::TURN_NANOS;
  duckdb::TaskSchedulerQueue queue;
  const auto start = duckdb::TimePoint::Tick();
  const auto floor_after = [&](int milliseconds) {
    const absl::MutexLock guard(queue.lock);
    queue.Refresh(3);
    std::this_thread::sleep_for(std::chrono::milliseconds(milliseconds));
    queue.Refresh(3);
    return queue.Floor();
  };
  EXPECT_EQ(floor_after(2), 0);
  const WaitingQuery waiting{queue};
  queue.Charge(*waiting.account, 100 * kTurn);
  const auto floor = floor_after(2);
  EXPECT_GE(floor, 1'400'000);
  EXPECT_LE(floor, start.ElapsedNanos() * 3 / 4);
  EXPECT_EQ(floor_after(20), kTurn);
}

TEST(DuckDBScheduler, QueryWithOneWorkerOrNoneCountsAtMostATurn) {
  constexpr int64_t kTurn = duckdb::TaskSchedulerQueue::TURN_NANOS;
  duckdb::TaskSchedulerQueue queue;
  const auto account = std::make_shared<duckdb::SchedulerAccount>(
    queue, duckdb::SchedulerClass::FOREGROUND);
  duckdb::ProducerToken producer{account};
  std::vector<std::shared_ptr<duckdb::Task>> tasks;
  for (int i = 0; i < 3; ++i) {
    tasks.push_back(std::make_shared<FunctionTask>([] {}));
  }
  ASSERT_TRUE(queue.Enqueue(producer, tasks.data(), tasks.size(), false));
  queue.Publish(*account);
  const absl::MutexLock guard(queue.lock);
  ASSERT_EQ(queue.Select(), account);
  ASSERT_EQ(queue.Select(), account);
  for (int workers = 2; workers > 0; --workers) {
    queue.Charge(*account, 100 * kTurn);
    queue.Leave(*account);
    queue.Refresh(1);
    EXPECT_EQ(queue.TopKey(), queue.Floor() + kTurn);
  }
}

TEST(DuckDBScheduler, NewConnectionsDoNotHoldTheFloorBack) {
  duckdb::TaskSchedulerQueue queue;
  std::deque<WaitingQuery> waiting;
  for (int i = 0; i < 20; ++i) {
    waiting.emplace_back(queue);
    std::this_thread::sleep_for(std::chrono::microseconds(200));
    const absl::MutexLock guard(queue.lock);
    const auto floor = queue.Floor();
    queue.Refresh(20);
    EXPECT_EQ(queue.Floor() > floor, i > 0);
  }
  const absl::MutexLock guard(queue.lock);
  for (const auto& query : waiting) {
    EXPECT_EQ(queue.Select(), query.account);
  }
}

TEST(DuckDBScheduler, LeavingAClaimedAccountWakesAWorkerForTheTaskItKept) {
  constexpr std::string_view kNoFreeSlot =
    "scheduler_enqueue_finds_no_free_slot";
  constexpr std::string_view kWakeInFlight = "scheduler_woken_worker_pauses";
  if (!duckdb::FaultPoints::Arm(kIdleForAMinute)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  duckdb::TaskScheduler scheduler;
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  Start(scheduler, 3);
  std::this_thread::sleep_for(kUntilWorkersIdle);
  auto starter = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  auto claimed = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  auto arriving = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  std::atomic<bool> kept_ran{false};
  std::atomic<bool> arriving_started{false};
  std::atomic<bool> arriving_done{false};
  scheduler.ScheduleTask(*starter, std::make_shared<FunctionTask>([&] {
    duckdb::FaultPoints::Arm(kNoFreeSlot);
    scheduler.ScheduleTask(*claimed, std::make_shared<FunctionTask>([&] {
      scheduler.ScheduleTask(
        *claimed, std::make_shared<FunctionTask>([&] { kept_ran = true; }));
      duckdb::FaultPoints::Arm(kWakeInFlight);
      scheduler.ScheduleTask(*arriving, std::make_shared<FunctionTask>([&] {
        arriving_started = true;
        EXPECT_TRUE(WaitFor([&] { return kept_ran.load(); }));
        arriving_done = true;
      }));
      const auto until =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(20);
      while (std::chrono::steady_clock::now() < until) {
      }
    }));
    duckdb::FaultPoints::Disarm(kNoFreeSlot);
  }));
  ASSERT_TRUE(WaitFor([&] { return arriving_started.load(); }));
  EXPECT_TRUE(WaitFor([&] { return kept_ran.load(); }));
  duckdb::FaultPoints::Arm(absl::StrCat(kWakeInFlight, ":release"));
  ASSERT_TRUE(WaitFor([&] { return arriving_done.load(); }));
}

TEST(DuckDBScheduler,
     WorkerRunningAStartedTaskInsteadOfQueuedOnesLetsThemWakeAnother) {
  constexpr std::string_view kWakeInFlight = "scheduler_woken_worker_pauses";
  if (!duckdb::FaultPoints::Arm(kIdleForAMinute)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  std::atomic<int> barrier_started{0};
  std::atomic<int> barrier_met{0};
  std::atomic<int> barrier_done{0};
  std::atomic<bool> spinning{false};
  std::atomic<bool> stop{false};
  std::atomic<bool> started_ran{false};
  std::atomic<bool> release{false};
  std::atomic<int> queued_ran{0};
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 2);
  absl::Cleanup finish = [&] {
    release = true;
    stop = true;
    duckdb::FaultPoints::Clear();
    WaitFor([&] { return queued_ran.load() == 2; });
  };
  auto blocking = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  std::vector<std::shared_ptr<duckdb::Task>> barrier;
  for (int i = 0; i < 4; ++i) {
    barrier.push_back(std::make_shared<FunctionTask>([&] {
      ++barrier_started;
      if (WaitFor([&] { return barrier_started.load() == 4; })) {
        ++barrier_met;
      }
      ++barrier_done;
    }));
  }
  scheduler.ScheduleTasks(*blocking, barrier, duckdb::TaskSchedulerType::ASYNC);
  ASSERT_TRUE(WaitFor([&] { return barrier_done.load() == 4; }));
  ASSERT_EQ(barrier_met.load(), 4);
  std::this_thread::sleep_for(kUntilWorkersIdle);
  auto spinner = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  scheduler.ScheduleTask(*spinner, std::make_shared<FunctionTask>([&] {
    spinning = true;
    while (!stop) {
    }
  }));
  ASSERT_TRUE(WaitFor([&] { return spinning.load(); }));
  duckdb::FaultPoints::Arm(kWakeInFlight);
  ASSERT_TRUE(scheduler.StartBlockingTask(std::make_shared<FunctionTask>([&] {
    started_ran = true;
    EXPECT_TRUE(WaitFor([&] { return release.load(); }));
  })));
  ASSERT_TRUE(WaitFor([&] {
    return duckdb::FaultPoints::Armed(absl::StrCat(kWakeInFlight, ":parked"));
  }));
  auto queued = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  scheduler.ScheduleTask(*queued,
                         std::make_shared<FunctionTask>([&] { ++queued_ran; }));
  ASSERT_TRUE(WaitFor([&] { return started_ran.load(); }));
  scheduler.ScheduleTask(*queued,
                         std::make_shared<FunctionTask>([&] { ++queued_ran; }));
  EXPECT_TRUE(WaitFor([&] { return queued_ran.load() == 2; }));
}

#ifdef __linux__
int64_t CpuNanosOf(pthread_t thread) {
  clockid_t clock;
  timespec used;
  EXPECT_EQ(0, pthread_getcpuclockid(thread, &clock));
  EXPECT_EQ(0, clock_gettime(clock, &used));
  return used.tv_sec * 1'000'000'000 + used.tv_nsec;
}

TEST(DuckDBScheduler, WorkerThatChangesQueriesWakesNobodyForItsOwnSlot) {
  if (!duckdb::FaultPoints::Arm(kIdleForAMinute)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  std::array<std::atomic<pthread_t>, 2> workers{};
  std::atomic<pthread_t> ran_on{};
  std::atomic<int> started{0};
  std::atomic<bool> ran{false};
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 1);
  const auto both = NewQuery(scheduler);
  for (auto& worker : workers) {
    scheduler.ScheduleTask(*both, std::make_shared<FunctionTask>([&] {
      worker = pthread_self();
      ++started;
      WaitFor([&] { return started == 2; });
    }),
                           duckdb::TaskSchedulerType::ASYNC);
  }
  ASSERT_TRUE(WaitFor([&] { return started == 2; }));
  SpinQuery heavy{scheduler, 1};
  ASSERT_TRUE(WaitFor([&] { return heavy.state.running == 1; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  const std::array used{CpuNanosOf(workers[0]), CpuNanosOf(workers[1])};
  const auto light = NewQuery(scheduler);
  scheduler.ScheduleTask(*light, std::make_shared<FunctionTask>([&] {
    ran_on = pthread_self();
    ran = true;
  }));
  ASSERT_TRUE(WaitFor([&] { return ran.load(); }));
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  const size_t idle = ran_on == workers[0] ? 1 : 0;
  EXPECT_EQ(CpuNanosOf(workers[idle]), used[idle]);
}
#endif

TEST(DuckDBScheduler, TaskThatComesWhileTheOnlyWorkerGoesToSleepRuns) {
  if (!duckdb::FaultPoints::Arm(kIdleForAMinute)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  std::atomic<int> ran{0};
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 1);
  const auto query = NewQuery(scheduler);
  for (int i = 1; i <= 20000; ++i) {
    const auto last_ended = std::chrono::steady_clock::now();
    while (std::chrono::steady_clock::now() - last_ended <
           std::chrono::nanoseconds(i % 1000)) {
    }
    scheduler.ScheduleTask(*query,
                           std::make_shared<FunctionTask>([&] { ++ran; }));
    while (ran < i) {
      ASSERT_LT(std::chrono::steady_clock::now() - last_ended,
                std::chrono::seconds(10));
      std::this_thread::yield();
    }
  }
}

TEST(DuckDBScheduler, TaskThatWaitsAtItsEndGivesItsSlotAway) {
  std::atomic<bool> ran{false};
  std::atomic<bool> ended{false};
  bool ran_meanwhile = false;
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 1);
  const auto other = NewQuery(scheduler);
  const auto ending = NewQuery(scheduler);
  scheduler.ScheduleTask(
    *ending, std::make_shared<EndingTask>(
               duckdb::TaskExecutionResult::TASK_FINISHED, [&] {
                 scheduler.ScheduleTask(
                   *other, std::make_shared<FunctionTask>([&] { ran = true; }));
                 {
                   duckdb::TaskScheduler::BlockingScope waits;
                   ran_meanwhile = WaitFor([&] { return ran.load(); });
                 }
                 ended = true;
               }));
  ASSERT_TRUE(WaitFor([&] { return ended.load(); }));
  EXPECT_TRUE(ran_meanwhile);
}

TEST(DuckDBScheduler, StartedTaskLeavesTheSlotToQueuedOnes) {
  std::atomic<bool> ran{false};
  std::atomic<bool> ended{false};
  bool ran_meanwhile = false;
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 1);
  const auto query = NewQuery(scheduler);
  std::vector<std::shared_ptr<duckdb::Task>> tasks;
  tasks.push_back(std::make_shared<FunctionTask>([&] {
    EXPECT_TRUE(scheduler.StartBlockingTask(std::make_shared<FunctionTask>([&] {
      ran_meanwhile = WaitFor([&] { return ran.load(); });
      ended = true;
    })));
  }));
  tasks.push_back(std::make_shared<FunctionTask>([&] { ran = true; }));
  scheduler.ScheduleTasks(*query, tasks);
  ASSERT_TRUE(WaitFor([&] { return ended.load(); }));
  EXPECT_TRUE(ran_meanwhile);
}

TEST(DuckDBScheduler, WorkerHandedAnAccountThatRunsAStartedTaskGivesItBack) {
  constexpr std::string_view kNoFreeSlot =
    "scheduler_enqueue_finds_no_free_slot";
  constexpr std::string_view kWakeInFlight = "scheduler_woken_worker_pauses";
  constexpr std::string_view kHandedOff = "scheduler_handed_off_worker_pauses";
  if (!duckdb::FaultPoints::Arm(kIdleForAMinute)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  std::atomic<int> listed_ran{0};
  std::atomic<bool> dispatching{false};
  std::atomic<bool> dispatch{false};
  std::atomic<bool> started_ran{false};
  std::atomic<bool> release{false};
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 2);
  absl::Cleanup finish = [&] {
    dispatch = true;
    release = true;
    duckdb::FaultPoints::Clear();
    WaitFor([&] { return listed_ran.load() == 2; });
  };
  std::this_thread::sleep_for(kUntilWorkersIdle);
  auto first = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  auto second = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  auto dispatcher = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  scheduler.ScheduleTask(*dispatcher, std::make_shared<FunctionTask>([&] {
    dispatching = true;
    while (!dispatch) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }));
  ASSERT_TRUE(WaitFor([&] { return dispatching.load(); }));
  duckdb::FaultPoints::Arm(kNoFreeSlot);
  scheduler.ScheduleTask(*first,
                         std::make_shared<FunctionTask>([&] { ++listed_ran; }));
  scheduler.ScheduleTask(*second,
                         std::make_shared<FunctionTask>([&] { ++listed_ran; }));
  duckdb::FaultPoints::Disarm(kNoFreeSlot);
  duckdb::FaultPoints::Arm(kHandedOff);
  dispatch = true;
  ASSERT_TRUE(WaitFor([&] {
    return duckdb::FaultPoints::Armed(absl::StrCat(kHandedOff, ":parked"));
  }));
  ASSERT_TRUE(WaitFor([&] { return listed_ran.load() == 1; }));
  std::this_thread::sleep_for(kUntilWorkersIdle);
  duckdb::FaultPoints::Arm(kWakeInFlight);
  ASSERT_TRUE(scheduler.StartBlockingTask(std::make_shared<FunctionTask>([&] {
    started_ran = true;
    EXPECT_TRUE(WaitFor([&] { return release.load(); }));
  })));
  ASSERT_TRUE(WaitFor([&] {
    return duckdb::FaultPoints::Armed(absl::StrCat(kWakeInFlight, ":parked"));
  }));
  duckdb::FaultPoints::Arm(absl::StrCat(kHandedOff, ":release"));
  ASSERT_TRUE(WaitFor([&] { return started_ran.load(); }));
  EXPECT_TRUE(WaitFor([&] { return listed_ran.load() == 2; }));
}

TEST(DuckDBScheduler, TwoHeavyQueriesShareWorkers) {
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 4);
  SpinQuery first{scheduler, 4};
  ASSERT_TRUE(WaitFor([&] { return first.state.running == 4; }));
  SpinQuery second{scheduler, 4};
  ASSERT_TRUE(WaitFor([&] { return second.state.chunks > 0; }));
  const auto first_start = first.state.held_ns.load();
  const auto second_start = second.state.held_ns.load();
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  const auto first_done = first.state.held_ns - first_start;
  const auto second_done = second.state.held_ns - second_start;
  EXPECT_GT(first_done * 2, second_done);
  EXPECT_GT(second_done * 2, first_done);
}

void ExpectEvenShares(size_t threads, size_t queries, size_t tasks) {
  SCOPED_TRACE(absl::StrCat(queries, " queries on ", threads, " threads"));
  duckdb::TaskScheduler scheduler;
  Start(scheduler, threads);
  std::vector<std::unique_ptr<SpinQuery>> running;
  for (size_t i = 0; i < queries; ++i) {
    running.push_back(std::make_unique<SpinQuery>(scheduler, tasks));
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
  }
  EXPECT_TRUE(WaitFor([&] {
    std::vector<int64_t> held;
    for (const auto& query : running) {
      held.push_back(-query->state.held_ns);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    for (size_t i = 0; i < queries; ++i) {
      held[i] += running[i]->state.held_ns;
    }
    const auto [least, most] = std::ranges::minmax(held);
    return most * 4 < least * 5;
  }));
}

TEST(DuckDBScheduler, EqualQueriesGetEqualShares) {
  ExpectEvenShares(1, 2, 1);
  ExpectEvenShares(2, 3, 1);
  ExpectEvenShares(4, 2, 4);
  ExpectEvenShares(4, 3, 4);
  ExpectEvenShares(4, 6, 4);
}

TEST(DuckDBScheduler, QueriesThatRarelyAskTakeTurns) {
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 1);
  std::vector<std::unique_ptr<SpinQuery>> queries;
  for (int i = 0; i < 8; ++i) {
    queries.push_back(
      std::make_unique<SpinQuery>(scheduler, 1, std::chrono::milliseconds{12}));
  }
  EXPECT_TRUE(WaitFor([&] {
    return std::ranges::all_of(
      queries, [](const auto& query) { return query->state.chunks >= 5; });
  }));
  std::vector<int64_t> chunks;
  for (const auto& query : queries) {
    query->state.stop = true;
    chunks.push_back(query->state.chunks);
  }
  const auto [least, most] = std::ranges::minmax(chunks);
  EXPECT_LE(most, least * 2);
}

TEST(DuckDBScheduler, QueryKeepsItsOnlyWorkerForATurn) {
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 1);
  SpinQuery heavy{scheduler, 1};
  ASSERT_TRUE(WaitFor([&] { return heavy.state.running == 1; }));
  const auto light = NewQuery(scheduler);
  std::atomic<int> ran{0};
  for (int i = 1; i <= 20; ++i) {
    scheduler.ScheduleTask(*light,
                           std::make_shared<FunctionTask>([&] { ++ran; }));
    ASSERT_TRUE(WaitFor([&] { return ran == i; }));
  }
  EXPECT_GE(heavy.state.held_ns, heavy.state.yields * 9'000'000);
}

TEST(DuckDBScheduler, LongQueryGoesOnWhileShortOnesKeepComing) {
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 1);
  SpinQuery heavy{scheduler, 1};
  ASSERT_TRUE(WaitFor([&] { return heavy.state.running == 1; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  std::atomic<bool> stop{false};
  std::atomic<int> chains{4};
  std::function<void()> next = [&] {
    const auto start = std::chrono::steady_clock::now();
    while (std::chrono::steady_clock::now() - start <
           std::chrono::microseconds(200)) {
    }
    if (stop) {
      --chains;
      return;
    }
    const auto query = NewQuery(scheduler);
    scheduler.ScheduleTask(*query, std::make_shared<FunctionTask>(next));
  };
  for (int i = 0; i < 4; ++i) {
    next();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  const auto before = heavy.state.held_ns.load();
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  EXPECT_GT(heavy.state.held_ns - before, 50'000'000);
  stop = true;
  EXPECT_TRUE(WaitFor([&] { return chains == 0; }));
}

TEST(DuckDBScheduler, MoreQueriesThanWorkersAllProgress) {
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 2);
  std::vector<std::unique_ptr<SpinQuery>> queries;
  for (int i = 0; i < 6; ++i) {
    queries.push_back(std::make_unique<SpinQuery>(scheduler, 1));
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  int64_t least = std::numeric_limits<int64_t>::max();
  int64_t most = 0;
  for (auto& query : queries) {
    least = std::min<int64_t>(least, query->state.held_ns);
    most = std::max<int64_t>(most, query->state.held_ns);
  }
  EXPECT_GT(least * 3, most);
}

TEST(DuckDBScheduler, SessionsSchedulingOneTaskAtATimeAllRun) {
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 4);
  constexpr int64_t kSessions = 64;
  constexpr int64_t kTasks = 500;
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds(30);
  std::atomic<int64_t> ran{0};
  std::vector<std::thread> sessions;
  for (int64_t s = 0; s < kSessions; ++s) {
    sessions.emplace_back([&] {
      auto producer = scheduler.CreateProducer(
        scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
      for (int64_t t = 0; t < kTasks; ++t) {
        auto done = std::make_shared<std::atomic<bool>>(false);
        scheduler.ScheduleTask(*producer,
                               std::make_shared<FunctionTask>([done, &ran] {
                                 ++ran;
                                 *done = true;
                               }));
        while (!done->load()) {
          if (std::chrono::steady_clock::now() >= deadline) {
            return;
          }
          std::this_thread::yield();
        }
      }
    });
  }
  for (auto& session : sessions) {
    session.join();
  }
  EXPECT_EQ(ran.load(), kSessions * kTasks);
}

TEST(DuckDBScheduler, WhatATaskWaitsForAtItsEndHearsItsInterrupt) {
  duckdb::TaskScheduler scheduler;
  Start(scheduler, 2);
  for (const auto result : {duckdb::TaskExecutionResult::TASK_FINISHED,
                            duckdb::TaskExecutionResult::TASK_ERROR,
                            duckdb::TaskExecutionResult::TASK_BLOCKED}) {
    for (const auto pool : {duckdb::TaskSchedulerType::REGULAR,
                            duckdb::TaskSchedulerType::ASYNC}) {
      SCOPED_TRACE(absl::StrCat("result ", static_cast<int>(result), ", pool ",
                                static_cast<int>(pool)));
      const auto account =
        scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND);
      account->interrupts.Interrupt();
      const auto producer = scheduler.CreateProducer(account);
      bool interrupted = false;
      std::atomic<bool> ended{false};
      scheduler.ScheduleTask(
        *producer,
        std::make_shared<EndingTask>(
          result,
          [&] {
            const auto current = duckdb::TaskScheduler::CurrentAccount();
            interrupted =
              current && !current->interrupts.Sleep(absl::Seconds(10));
            ended = true;
          }),
        pool);
      ASSERT_TRUE(WaitFor([&] { return ended.load(); }));
      EXPECT_TRUE(interrupted);
    }
  }
}

}  // namespace
