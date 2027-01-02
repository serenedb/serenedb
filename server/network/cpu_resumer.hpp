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

#pragma once

#include <atomic>
#include <coroutine>
#include <cstdint>
#include <utility>
#include <yaclib/exe/job.hpp>

#include "iresearch/parallel/task.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "server/network/io/executor.hpp"

namespace sdb::network {

class Resumable {
 public:
  virtual void RequestRun() noexcept = 0;

 protected:
  ~Resumable() = default;
};

// _run coalesces wakes from any thread, wait-free (one atomic, RMWs, no CAS
// loop -- yaclib BaseCore style). 0 = parked; odd = running; even > 0 =
// scheduled. A wake adds 2 and enqueues only on the 0-> edge, so exactly one
// scheduler entry is ever live -- the same coroutine can't run on two workers.
// Enter exchanges to 1; for a park Leave does fetch_sub(1): landing on 0 means
// nobody woke (block), even means a wake arrived (requeue).
//
// All acq_rel, no seq_cst / fence: a wake (fetch_add) and a run (exchange /
// fetch_sub) are RMWs on the SAME word, so the run always reads-from the wake
// in the modification order. That read-from is the synchronizes-with edge, and
// it carries the woken data (published release-before the fetch_add) into the
// run -- so there is no cross-variable store/load race for seq_cst to guard.
// The entry op is an exchange, not a store, precisely so this read-from exists.
class HostedJob {
 public:
  void Set(yaclib::Job& job) noexcept { _job = &job; }

  bool Wake() noexcept {
    return _run.fetch_add(2, std::memory_order_acq_rel) == 0;
  }
  void Start() noexcept { _run.fetch_add(1, std::memory_order_acq_rel); }
  void Enter() noexcept { _run.exchange(1, std::memory_order_acq_rel); }
  void Call() noexcept { _job->Call(); }
  bool Leave() noexcept {
    return _run.fetch_sub(1, std::memory_order_acq_rel) == 1;
  }

 private:
  yaclib::Job* _job = nullptr;
  std::atomic<uint32_t> _run{1};
};

// Hosts one long-lived coroutine (a session's duck-side half) as a duckdb::Task
// on the worker pool. It never migrates: it suspends (Park/Yield) and every
// resume is a fresh Execute() frame the scheduler pulls off its run queue.
//
// Standalone shared_ptr, not embedded in the session and holding no session
// reference: the session keeps one ref, each Enqueue hands the scheduler
// another via shared_from_this() (duckdb::Task is itself an
// enable_shared_from_this). Execute touches only this object's own state after
// Call() returns, so the scheduler co-owns the resumer, never the session --
// the session's lifetime is independent, owned by Run.
class CpuResumer final : public duckdb::Task, public Resumable {
 public:
  explicit CpuResumer(duckdb::TaskScheduler& scheduler)
    : CpuResumer{scheduler,
                 scheduler.CreateAccount(duckdb::SchedulerClass::FOREGROUND)} {}

  CpuResumer(duckdb::TaskScheduler& scheduler,
             std::shared_ptr<duckdb::SchedulerAccount> account)
    : _scheduler{scheduler},
      _account{std::move(account)},
      _producer{scheduler.CreateProducer(_account)} {}

  const std::shared_ptr<duckdb::SchedulerAccount>& Account() const noexcept {
    return _account;
  }

  // The coroutine's two suspends. Park lets Execute decide park-vs-requeue;
  // Yield asks Execute to run it again (fairness between query slices).
  class [[nodiscard]] Awaiter {
   public:
    Awaiter(CpuResumer& runner, bool yield) noexcept
      : _runner{runner}, _yield{yield} {}
    bool await_ready() const noexcept { return false; }
    template<typename Promise>
    void await_suspend(std::coroutine_handle<Promise> handle) noexcept {
      _runner._job.Set(handle.promise());
      if (_yield) {
        _runner._result = duckdb::TaskExecutionResult::TASK_NOT_FINISHED;
      }
    }
    void await_resume() const noexcept {}

   private:
    CpuResumer& _runner;
    bool _yield;
  };

  Awaiter Park() noexcept { return Awaiter{*this, false}; }
  Awaiter Yield() noexcept { return Awaiter{*this, true}; }

  // Called right before the coroutine's final co_return.
  void Finish() noexcept {
    _result = duckdb::TaskExecutionResult::TASK_FINISHED;
  }

  void FinishAndWake(std::shared_ptr<CpuResumer> parent,
                     std::atomic<bool>& done) noexcept {
    _parent = std::move(parent);
    _done = &done;
    Finish();
  }

  // The one wake primitive, callable from any thread. Only the 0-> edge
  // enqueues; while running/scheduled a wake just bumps so Execute requeues.
  void RequestRun() noexcept final {
    if (_job.Wake()) {
      _scheduler.ScheduleTask(*_producer, shared_from_this());
    }
  }

  void Start() noexcept {
    _job.Start();
    _scheduler.ScheduleTask(*_producer, shared_from_this());
  }

  duckdb::TaskExecutionResult Execute(duckdb::TaskExecutionMode) override {
    _job.Enter();
    _result = duckdb::TaskExecutionResult::TASK_BLOCKED;
    _job.Call();
    // Yield / Finish set _result during the Call; otherwise the coroutine
    // parked and the counter decides.
    if (_parent) {
      auto parent = std::move(_parent);
      auto* done = std::exchange(_done, nullptr);
      done->store(true, std::memory_order_release);
      parent->RequestRun();
      return duckdb::TaskExecutionResult::TASK_FINISHED;
    }
    if (_result != duckdb::TaskExecutionResult::TASK_BLOCKED) {
      return _result;
    }
    return _job.Leave() ? duckdb::TaskExecutionResult::TASK_BLOCKED
                        : duckdb::TaskExecutionResult::TASK_NOT_FINISHED;
  }

  void Deschedule() override {}

 private:
  duckdb::TaskScheduler& _scheduler;
  std::shared_ptr<duckdb::SchedulerAccount> _account;
  std::unique_ptr<duckdb::ProducerToken> _producer;
  HostedJob _job;
  std::shared_ptr<CpuResumer> _parent;
  std::atomic<bool>* _done = nullptr;
  duckdb::TaskExecutionResult _result =
    duckdb::TaskExecutionResult::TASK_BLOCKED;
};

}  // namespace sdb::network
