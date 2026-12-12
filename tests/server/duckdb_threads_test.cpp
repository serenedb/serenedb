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

#ifdef __linux__
#include <dirent.h>
#include <pthread.h>
#include <sched.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <fstream>
#include <functional>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/extension/extension_loader.hpp>
#include <iresearch/parallel/task.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/parallel/task_scheduler_queue.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <iresearch/utils/parallel_for.hpp>
#include <limits>
#include <map>
#include <string>
#include <thread>
#include <vector>
#include <yaclib/exe/job.hpp>

#include "app/embedded.h"

namespace {

constexpr int64_t kRows = 10'000'000;
#ifdef __linux__
constexpr char kWorkerThreadName[] = "sdb_worker";
constexpr char kBlockingThreadName[] = "sdb_blocking";
#endif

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

void Register(duckdb::Connection& con, duckdb::ScalarFunction function) {
  duckdb::ExtensionLoader loader{*con.context->db, "duckdb_threads_test"};
  loader.RegisterFunction(std::move(function));
}

TEST(DuckDBThreads, SessionValueCapsItsQueries) {
  auto& db = irs::Runtime::Get().Db();
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(db);
  const auto threads = scheduler.NumberOfThreads();
  duckdb::Connection con{db};
  duckdb::Connection other{db};
  Exec(con, "SET GLOBAL threads = 8");
  absl::Cleanup restore = [&] {
    Exec(con, "SET GLOBAL threads = " + std::to_string(threads));
  };
  duckdb::ScalarFunction record{"record_thread",
                                {duckdb::LogicalType::BIGINT},
                                duckdb::LogicalType::BOOLEAN,
                                RecordThread};
  record.SetVolatile();
  Register(con, std::move(record));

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
  duckdb::DBConfig config;
  config.options.maximum_threads = 8;
  auto db = sdb::app::NewInstance(config);
  duckdb::Connection con{db};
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

TEST(DuckDBThreads, RelaunchFromPinnedWorkerKeepsWorkersApart) {
#ifdef __linux__
  cpu_set_t mask;
  if (sched_getaffinity(0, sizeof(mask), &mask) != 0 || CPU_COUNT(&mask) < 4) {
    GTEST_SKIP();
  }
  const auto before = Threads();
  duckdb::DBConfig config;
  config.SetOptionByName("threads", duckdb::Value::UBIGINT(4));
  config.SetOptionByName("external_threads", duckdb::Value::UBIGINT(0));
  config.SetOptionByName("pin_threads", duckdb::Value{"on"});
  auto db = sdb::app::NewInstance(config);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db.instance);
  auto producer = scheduler.CreateProducer();
  std::atomic<bool> done{false};
  scheduler.ScheduleTask(*producer, duckdb::make_shared_ptr<FunctionTask>([&] {
    scheduler.SetThreads(3, 0);
    scheduler.RelaunchThreads();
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
  duckdb::DBConfig config;
  config.SetOptionByName("threads", duckdb::Value::UBIGINT(4));
  config.SetOptionByName("external_threads", duckdb::Value::UBIGINT(0));
  auto* db = new duckdb::DuckDB{sdb::app::NewInstance(config)};
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  auto producer = scheduler.CreateProducer();
  std::atomic<bool> relaunching{false};
  std::atomic<int> done{0};
  scheduler.ScheduleTask(*producer, duckdb::make_shared_ptr<FunctionTask>([&] {
    while (!relaunching) {
      std::this_thread::yield();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    scheduler.RelaunchThreads();
    ++done;
  }));
  scheduler.ScheduleTask(*producer, duckdb::make_shared_ptr<FunctionTask>([&] {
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
  delete db;
}

struct SpinState {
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
      const auto until = last + std::chrono::microseconds(20);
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
  SpinQuery(duckdb::TaskScheduler& scheduler, size_t tasks)
    : producer{scheduler.CreateProducer(
        scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND))},
      count{tasks} {
    duckdb::vector<duckdb::shared_ptr<duckdb::Task>> list;
    for (size_t i = 0; i < tasks; ++i) {
      list.push_back(duckdb::make_shared_ptr<SpinTask>(state));
    }
    scheduler.ScheduleTasks(*producer, list);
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
  duckdb::unique_ptr<duckdb::ProducerToken> producer;
  size_t count;
};

duckdb::unique_ptr<duckdb::DuckDB> SchedulerDB(size_t threads) {
  duckdb::DBConfig config;
  config.SetOptionByName("threads", duckdb::Value::UBIGINT(threads));
  config.SetOptionByName("external_threads", duckdb::Value::UBIGINT(0));
  return duckdb::make_uniq<duckdb::DuckDB>(sdb::app::NewInstance(config));
}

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

TEST(DuckDBScheduler, WorkerThreadsAreNamedForWhetherTheyWait) {
#ifdef __linux__
  const auto name = [] {
    char text[16] = {};
    pthread_getname_np(pthread_self(), text, sizeof(text));
    return std::string{text};
  };
  auto db = SchedulerDB(2);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  std::array<std::string, 5> names;
  std::atomic<pid_t> background_tid{0};
  std::atomic<int> done{0};
  auto foreground = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  scheduler.ScheduleTask(*foreground,
                         duckdb::make_shared_ptr<FunctionTask>([&] {
                           names[0] = name();
                           {
                             duckdb::TaskScheduler::BlockingScope blocking;
                             names[1] = name();
                           }
                           names[2] = name();
                           ++done;
                         }));
  auto background = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::BACKGROUND));
  scheduler.ScheduleTask(*background,
                         duckdb::make_shared_ptr<FunctionTask>([&] {
                           names[3] = name();
                           {
                             duckdb::TaskScheduler::BlockingScope nested;
                           }
                           names[4] = name();
                           background_tid = gettid();
                           ++done;
                         }));
  ASSERT_TRUE(WaitFor([&] { return done == 2; }));
  EXPECT_EQ(names[0], kWorkerThreadName);
  EXPECT_EQ(names[1], kBlockingThreadName);
  EXPECT_EQ(names[2], kWorkerThreadName);
  EXPECT_EQ(names[3], kBlockingThreadName);
  EXPECT_EQ(names[4], kBlockingThreadName);
  EXPECT_TRUE(WaitFor([&] {
    const auto threads = Threads();
    const auto thread = threads.find(std::to_string(background_tid.load()));
    return thread != threads.end() && thread->second.name == kWorkerThreadName;
  }));
#else
  GTEST_SKIP() << "Requires Linux thread names";
#endif
}

class FunctionJob final : public yaclib::Job {
 public:
  explicit FunctionJob(std::function<void()> fn) : _fn{std::move(fn)} {}

  void Call() noexcept final { _fn(); }

 private:
  std::function<void()> _fn;
};

TEST(DuckDBScheduler, JobsRunAsWaitingTasksAndDrainWaitsForJobsTheySchedule) {
  auto db = SchedulerDB(2);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  auto account = scheduler.CreateAccount(duckdb::SchedulerClass::BACKGROUND);
  auto producer = scheduler.CreateProducer(account);
  std::atomic<bool> release{false};
  std::atomic<int> ran{0};
  std::string name;
  FunctionJob inner{[&] { ++ran; }};
  FunctionJob outer{[&] {
#ifdef __linux__
    char text[16] = {};
    pthread_getname_np(pthread_self(), text, sizeof(text));
    name = text;
#endif
    while (!release) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    scheduler.ScheduleJob(*producer, inner);
    ++ran;
  }};
  scheduler.ScheduleJob(*producer, outer);
  std::atomic<bool> drained{false};
  std::thread drainer{[&] {
    scheduler.DrainJobs(*account);
    drained = true;
  }};
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_FALSE(drained);
  release = true;
  drainer.join();
  EXPECT_EQ(ran.load(), 2);
#ifdef __linux__
  EXPECT_EQ(name, kBlockingThreadName);
#endif
}

TEST(DuckDBScheduler, ConcurrentDrainsAllReturnAfterTheLastJob) {
  auto db = SchedulerDB(2);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  auto account = scheduler.CreateAccount(duckdb::SchedulerClass::BACKGROUND);
  auto producer = scheduler.CreateProducer(account);
  std::atomic<bool> release{false};
  FunctionJob job{[&] {
    while (!release) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }};
  scheduler.ScheduleJob(*producer, job);
  std::atomic<int> drained{0};
  std::array<std::thread, 3> drainers;
  for (auto& drainer : drainers) {
    drainer = std::thread{[&] {
      scheduler.DrainJobs(*account);
      ++drained;
    }};
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  EXPECT_EQ(drained.load(), 0);
  release = true;
  for (auto& drainer : drainers) {
    drainer.join();
  }
  EXPECT_EQ(drained.load(), 3);
  scheduler.DrainJobs(*account);
}

TEST(DuckDBScheduler, QueryAloneIsNotInterrupted) {
  auto db = SchedulerDB(4);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  SpinQuery query{scheduler, 4};
  ASSERT_TRUE(WaitFor([&] { return query.state.running == 4; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  EXPECT_EQ(query.state.yields.load(), 0);
}

TEST(DuckDBScheduler, LightTaskDoesNotWaitForHeavyTasks) {
  auto db = SchedulerDB(4);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  SpinQuery heavy{scheduler, 4};
  ASSERT_TRUE(WaitFor([&] { return heavy.state.running == 4; }));
  for (int i = 0; i < 20; ++i) {
    auto producer = scheduler.CreateProducer(
      scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
    std::atomic<bool> ran{false};
    const auto start = std::chrono::steady_clock::now();
    scheduler.ScheduleTask(
      *producer, duckdb::make_shared_ptr<FunctionTask>([&] { ran = true; }));
    ASSERT_TRUE(WaitFor([&] { return ran.load(); }));
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(100));
  }
}

TEST(DuckDBScheduler, LightTaskDoesNotWaitForJoinWithoutOutput) {
  auto& db = irs::Runtime::Get().Db();
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(db);
  const auto threads = scheduler.NumberOfThreads();
  duckdb::Connection con{db};
  Exec(con, "SET GLOBAL threads = 5");
  absl::Cleanup restore = [&] {
    Exec(con, "SET GLOBAL threads = " + std::to_string(threads));
  };
  duckdb::ScalarFunction never{"never_matches",
                               {duckdb::LogicalType::BIGINT},
                               duckdb::LogicalType::BOOLEAN,
                               NeverMatches};
  never.SetVolatile();
  Register(con, std::move(never));
  gProbers = 0;
  std::vector<duckdb::unique_ptr<duckdb::Connection>> heavy_cons;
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
      *heavy_cons.emplace_back(duckdb::make_uniq<duckdb::Connection>(db));
    heavy.emplace_back([&heavy_con] {
      heavy_con.Query(
        "SELECT count(*) FROM range(1000000) a(i), range(1000000) b(i) "
        "WHERE never_matches(a.i + b.i)");
    });
  }
  ASSERT_TRUE(WaitFor([] { return gProbers >= 4; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  for (int i = 0; i < 20; ++i) {
    auto producer = scheduler.CreateProducer(
      scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
    auto ran = std::make_shared<std::atomic<bool>>(false);
    const auto start = std::chrono::steady_clock::now();
    scheduler.ScheduleTask(
      *producer, duckdb::make_shared_ptr<FunctionTask>([ran] { *ran = true; }));
    ASSERT_TRUE(WaitFor([&] { return ran->load(); }));
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(100));
  }
}

TEST(DuckDBScheduler, ArrivalTakenWithoutSelectDoesNotHideNextArrival) {
  duckdb::TaskSchedulerQueue queue;
  auto first = duckdb::make_shared_ptr<duckdb::SchedulerAccount>(
    queue, duckdb::SchedulerClass::FOREGROUND);
  queue.Publish(*first);
  ASSERT_TRUE(queue.HasArrivals());
  ASSERT_TRUE(queue.TakeArrival());
  EXPECT_FALSE(queue.HasArrivals());
  EXPECT_FALSE(queue.TakeArrival());
  auto second = duckdb::make_shared_ptr<duckdb::SchedulerAccount>(
    queue, duckdb::SchedulerClass::FOREGROUND);
  queue.Publish(*second);
  EXPECT_TRUE(queue.HasArrivals());
  EXPECT_TRUE(queue.TakeArrival());
}

TEST(DuckDBScheduler, AccountGivenAWorkerIsNoLongerAnArrival) {
  duckdb::TaskSchedulerQueue queue;
  auto account = duckdb::make_shared_ptr<duckdb::SchedulerAccount>(
    queue, duckdb::SchedulerClass::FOREGROUND);
  queue.Publish(*account);
  ASSERT_TRUE(queue.HasArrivals());
  queue.Attach(*account);
  EXPECT_FALSE(queue.HasArrivals());
  EXPECT_FALSE(queue.TakeArrival());
  queue.Detach(*account);
}

TEST(DuckDBScheduler, ListedAccountWithoutWorkerArrivesWithItsNextTask) {
  auto db = SchedulerDB(1);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  duckdb::TaskSchedulerQueue queue;
  auto account = duckdb::make_shared_ptr<duckdb::SchedulerAccount>(
    queue, duckdb::SchedulerClass::FOREGROUND);
  duckdb::ProducerToken producer{scheduler, account};
  duckdb::shared_ptr<duckdb::Task> task =
    duckdb::make_shared_ptr<FunctionTask>([] {});
  queue.Attach(*account);
  ASSERT_TRUE(queue.Enqueue(producer, &task, 1, false));
  queue.Publish(*account);
  EXPECT_FALSE(queue.HasArrivals());
  duckdb::ScheduledTask scheduled;
  ASSERT_TRUE(queue.Dequeue(*account, scheduled));
  queue.Detach(*account);
  task = duckdb::make_shared_ptr<FunctionTask>([] {});
  EXPECT_FALSE(queue.Enqueue(producer, &task, 1, false));
  EXPECT_TRUE(queue.HasArrivals());
  EXPECT_TRUE(queue.TakeArrival());
}

TEST(DuckDBScheduler, LeavingAClaimedAccountWakesAWorkerForTheTaskItKept) {
  constexpr std::string_view kNoFreeSlot =
    "scheduler_enqueue_finds_no_free_slot";
  constexpr std::string_view kWakeInFlight = "scheduler_woken_worker_pauses";
  if (!duckdb::FaultPoints::Arm(kNoFreeSlot)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  duckdb::FaultPoints::Disarm(kNoFreeSlot);
  absl::Cleanup clear = [] { duckdb::FaultPoints::Clear(); };
  auto db = SchedulerDB(3);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  std::this_thread::sleep_for(std::chrono::milliseconds(600));
  auto starter = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  auto claimed = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  auto arriving = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  std::atomic<std::chrono::steady_clock::time_point> claimed_end{};
  std::atomic<std::chrono::steady_clock::time_point> kept_start{};
  std::atomic<bool> kept_ran{false};
  std::atomic<bool> arriving_started{false};
  std::atomic<bool> arriving_done{false};
  scheduler.ScheduleTask(*starter, duckdb::make_shared_ptr<FunctionTask>([&] {
    duckdb::FaultPoints::Arm(kNoFreeSlot);
    scheduler.ScheduleTask(*claimed, duckdb::make_shared_ptr<FunctionTask>([&] {
      scheduler.ScheduleTask(*claimed,
                             duckdb::make_shared_ptr<FunctionTask>([&] {
                               kept_start = std::chrono::steady_clock::now();
                               kept_ran = true;
                             }));
      duckdb::FaultPoints::Arm(kWakeInFlight);
      scheduler.ScheduleTask(*arriving,
                             duckdb::make_shared_ptr<FunctionTask>([&] {
                               arriving_started = true;
                               WaitFor([&] { return kept_ran.load(); });
                               arriving_done = true;
                             }));
      const auto until =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(20);
      while (std::chrono::steady_clock::now() < until) {
      }
      claimed_end = std::chrono::steady_clock::now();
    }));
    duckdb::FaultPoints::Disarm(kNoFreeSlot);
  }));
  ASSERT_TRUE(WaitFor([&] { return arriving_started.load(); }));
  const auto deadline =
    std::chrono::steady_clock::now() + std::chrono::seconds(1);
  while (!kept_ran && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  duckdb::FaultPoints::Arm(absl::StrCat(kWakeInFlight, ":release"));
  ASSERT_TRUE(WaitFor([&] { return arriving_done.load(); }));
  ASSERT_TRUE(kept_ran);
  EXPECT_LT(kept_start.load() - claimed_end.load(),
            std::chrono::milliseconds(100));
}

TEST(DuckDBScheduler,
     WorkerRunningAStartedTaskInsteadOfQueuedOnesLetsThemWakeAnother) {
  constexpr std::string_view kWakeInFlight = "scheduler_woken_worker_pauses";
  if (!duckdb::FaultPoints::Arm(kWakeInFlight)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  duckdb::FaultPoints::Disarm(kWakeInFlight);
  std::atomic<int> barrier_started{0};
  std::atomic<int> barrier_met{0};
  std::atomic<int> barrier_done{0};
  std::atomic<bool> spinning{false};
  std::atomic<bool> stop{false};
  std::atomic<bool> started_ran{false};
  std::atomic<bool> release{false};
  std::atomic<int> queued_ran{0};
  auto db = SchedulerDB(2);
  absl::Cleanup finish = [&] {
    release = true;
    stop = true;
    duckdb::FaultPoints::Clear();
    WaitFor([&] { return queued_ran.load() == 2; });
  };
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  auto blocking = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  duckdb::vector<duckdb::shared_ptr<duckdb::Task>> barrier;
  for (int i = 0; i < 4; ++i) {
    barrier.push_back(duckdb::make_shared_ptr<FunctionTask>([&] {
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
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  auto spinner = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  scheduler.ScheduleTask(*spinner, duckdb::make_shared_ptr<FunctionTask>([&] {
    spinning = true;
    while (!stop) {
    }
  }));
  ASSERT_TRUE(WaitFor([&] { return spinning.load(); }));
  duckdb::FaultPoints::Arm(kWakeInFlight);
  ASSERT_TRUE(
    scheduler.StartBlockingTask(duckdb::make_shared_ptr<FunctionTask>([&] {
      started_ran = true;
      WaitFor([&] { return release.load(); });
    })));
  ASSERT_TRUE(WaitFor([&] {
    return duckdb::FaultPoints::Armed(absl::StrCat(kWakeInFlight, ":parked"));
  }));
  auto queued = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  scheduler.ScheduleTask(
    *queued, duckdb::make_shared_ptr<FunctionTask>([&] { ++queued_ran; }));
  ASSERT_TRUE(WaitFor([&] { return started_ran.load(); }));
  const auto scheduled = std::chrono::steady_clock::now();
  scheduler.ScheduleTask(
    *queued, duckdb::make_shared_ptr<FunctionTask>([&] { ++queued_ran; }));
  while (queued_ran < 2 && std::chrono::steady_clock::now() - scheduled <
                             std::chrono::seconds(1)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_LT(std::chrono::steady_clock::now() - scheduled,
            std::chrono::milliseconds(100));
}

TEST(DuckDBScheduler, WorkerHandedAnAccountThatRunsAStartedTaskGivesItBack) {
  constexpr std::string_view kNoFreeSlot =
    "scheduler_enqueue_finds_no_free_slot";
  constexpr std::string_view kWakeInFlight = "scheduler_woken_worker_pauses";
  constexpr std::string_view kHandedOff = "scheduler_handed_off_worker_pauses";
  if (!duckdb::FaultPoints::Arm(kHandedOff)) {
    GTEST_SKIP() << "this build has no fault injection";
  }
  duckdb::FaultPoints::Disarm(kHandedOff);
  std::atomic<int> listed_ran{0};
  std::atomic<bool> dispatching{false};
  std::atomic<bool> dispatch{false};
  std::atomic<bool> started_ran{false};
  std::atomic<bool> release{false};
  auto db = SchedulerDB(2);
  absl::Cleanup finish = [&] {
    dispatch = true;
    release = true;
    duckdb::FaultPoints::Clear();
    WaitFor([&] { return listed_ran.load() == 2; });
  };
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  std::this_thread::sleep_for(std::chrono::milliseconds(600));
  auto first = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  auto second = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  auto dispatcher = scheduler.CreateProducer(
    scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND));
  scheduler.ScheduleTask(
    *dispatcher, duckdb::make_shared_ptr<FunctionTask>([&] {
      dispatching = true;
      while (!dispatch) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    }));
  ASSERT_TRUE(WaitFor([&] { return dispatching.load(); }));
  duckdb::FaultPoints::Arm(kNoFreeSlot);
  scheduler.ScheduleTask(
    *first, duckdb::make_shared_ptr<FunctionTask>([&] { ++listed_ran; }));
  scheduler.ScheduleTask(
    *second, duckdb::make_shared_ptr<FunctionTask>([&] { ++listed_ran; }));
  duckdb::FaultPoints::Disarm(kNoFreeSlot);
  duckdb::FaultPoints::Arm(kHandedOff);
  dispatch = true;
  ASSERT_TRUE(WaitFor([&] {
    return duckdb::FaultPoints::Armed(absl::StrCat(kHandedOff, ":parked"));
  }));
  ASSERT_TRUE(WaitFor([&] { return listed_ran.load() == 1; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  duckdb::FaultPoints::Arm(kWakeInFlight);
  ASSERT_TRUE(
    scheduler.StartBlockingTask(duckdb::make_shared_ptr<FunctionTask>([&] {
      started_ran = true;
      WaitFor([&] { return release.load(); });
    })));
  ASSERT_TRUE(WaitFor([&] {
    return duckdb::FaultPoints::Armed(absl::StrCat(kWakeInFlight, ":parked"));
  }));
  duckdb::FaultPoints::Arm(absl::StrCat(kHandedOff, ":release"));
  ASSERT_TRUE(WaitFor([&] { return started_ran.load(); }));
  const auto started = std::chrono::steady_clock::now();
  while (listed_ran < 2 &&
         std::chrono::steady_clock::now() - started < std::chrono::seconds(1)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_LT(std::chrono::steady_clock::now() - started,
            std::chrono::milliseconds(100));
}

TEST(DuckDBScheduler, TwoHeavyQueriesShareWorkers) {
  auto db = SchedulerDB(4);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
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

TEST(DuckDBScheduler, MoreQueriesThanWorkersAllProgress) {
  auto db = SchedulerDB(2);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
  std::vector<duckdb::unique_ptr<SpinQuery>> queries;
  for (int i = 0; i < 6; ++i) {
    queries.push_back(duckdb::make_uniq<SpinQuery>(scheduler, 1));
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
  auto db = SchedulerDB(4);
  auto& scheduler = duckdb::TaskScheduler::GetScheduler(*db->instance);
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
        scheduler.ScheduleTask(
          *producer, duckdb::make_shared_ptr<FunctionTask>([done, &ran] {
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

}  // namespace
