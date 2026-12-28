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

#include "iresearch/parallel/task_scheduler_pool.hpp"

#include <pthread.h>

#include <algorithm>
#include <utility>

#ifdef __linux__
#include <sched.h>
#include <unistd.h>
#endif

#include "iresearch/io/buffer/block_allocator.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/parallel/thread_pin_mode.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "lightweightsemaphore.h"

namespace duckdb {
namespace {

constexpr size_t kSmallestStack = 8 << 20;

#ifdef __linux__

constexpr idx_t kPinnedThreads = 64;

class Affinity final {
 public:
  Affinity() {
    CPU_ZERO(&_cpus);
    sched_getaffinity(getpid(), sizeof(_cpus), &_cpus);
  }

  bool Pins(idx_t count, idx_t external) const {
    const auto mode =
      Settings::Get<PinThreadsSetting>(irs::Runtime::Get().Config());
    return mode != ThreadPinMode::OFF &&
           static_cast<idx_t>(CPU_COUNT(&_cpus)) >= count &&
           (mode == ThreadPinMode::ON || count + external >= kPinnedThreads);
  }

  void Pin(pthread_t thread) {
    do {
      ++_cpu;
    } while (!CPU_ISSET(_cpu, &_cpus));
    cpu_set_t own;
    CPU_ZERO(&own);
    CPU_SET(_cpu, &own);
    Set(thread, own);
  }

  void Release(pthread_t thread) const {
    if (CPU_COUNT(&_cpus) != 0) {
      Set(thread, _cpus);
    }
  }

 private:
  static void Set(pthread_t thread, const cpu_set_t& cpus) {
    pthread_setaffinity_np(thread, sizeof(cpus), &cpus);
  }

  cpu_set_t _cpus;
  int _cpu = -1;
};

#else

struct Affinity final {
  bool Pins(idx_t, idx_t) const { return false; }
  void Pin(pthread_t) {}
  void Release(pthread_t) const {}
};

#endif

}  // namespace

struct TaskSchedulerPool::Worker {
  void Join() { pthread_join(thread, nullptr); }

  std::atomic<bool> marker{true};
  std::atomic<bool> done{false};
  duckdb_moodycamel::LightweightSemaphore wake;
  absl::AnyInvocable<void(Worker&)> run;
  pthread_t thread;
};

TaskSchedulerPool::TaskSchedulerPool() = default;
TaskSchedulerPool::~TaskSchedulerPool() = default;

std::unique_ptr<TaskSchedulerPool::Worker> TaskSchedulerPool::Launch(
  absl::AnyInvocable<void(Worker&)> run) {
  auto worker = std::make_unique<Worker>();
  worker->run = std::move(run);
  const auto entry = [](void* argument) -> void* {
    auto& self = *static_cast<Worker*>(argument);
    self.run(self);
    self.done = true;
    return nullptr;
  };
  pthread_attr_t attributes;
  pthread_attr_init(&attributes);
  size_t stack = 0;
  pthread_attr_getstacksize(&attributes, &stack);
  pthread_attr_setstacksize(&attributes, std::max(stack, kSmallestStack));
  const auto error =
    pthread_create(&worker->thread, &attributes, entry, worker.get());
  pthread_attr_destroy(&attributes);
  return error == 0 ? std::move(worker) : nullptr;
}

void TaskSchedulerPool::Reap(Workers& workers) {
  std::erase_if(workers, [](const std::unique_ptr<Worker>& worker) {
    if (!worker->done) {
      return false;
    }
    worker->Join();
    return true;
  });
}

void TaskSchedulerPool::SetThreads(idx_t count, idx_t external) {
  absl::MutexLock lock{_mutex};
  _requested = count;
  _external = external;
}

void TaskSchedulerPool::Resize(TaskScheduler& scheduler, idx_t count) {
  while (_workers.size() > count) {
    _workers.back()->marker = false;
    _leaving.push_back(std::move(_workers.back()));
    _workers.pop_back();
  }
  while (_workers.size() < count) {
    auto worker = Launch(
      [&scheduler](Worker& self) { scheduler.ExecuteForever(&self.marker); });
    if (!worker) {
      break;
    }
    _workers.push_back(std::move(worker));
  }
  scheduler.SetTargetThreads(_workers.size());
  scheduler.WakeAll();
}

void TaskSchedulerPool::RelaunchThreads(TaskScheduler& scheduler) {
  {
    absl::MutexLock lock{_spare_mutex};
    _spares_stopped = false;
  }
  absl::MutexLock lock{_mutex};
  Reap(_leaving);
  if (_workers.size() != _requested) {
    Resize(scheduler, _requested);
    Affinity affinity;
    const bool pins = affinity.Pins(_workers.size(), _external);
    for (const auto& worker : _workers) {
      pins ? affinity.Pin(worker->thread) : affinity.Release(worker->thread);
    }
    BlockAllocator::Get().FlushAll();
  }
  _current = _workers.size() + _external;
}

void TaskSchedulerPool::Join(TaskScheduler& scheduler) {
  StopSpares(scheduler);
  Workers stopped;
  {
    absl::MutexLock lock{_mutex};
    _requested = 0;
    Resize(scheduler, 0);
    stopped = std::exchange(_leaving, {});
    _current = 0;
  }
  for (const auto& worker : stopped) {
    worker->Join();
  }
}

bool TaskSchedulerPool::Rest(TaskScheduler& scheduler, Worker& spare) {
  {
    absl::MutexLock lock{_spare_mutex};
    if (_spares_stopped || !spare.marker) {
      return false;
    }
    _resting.push_back(&spare);
  }
  if (!spare.wake.wait(TaskScheduler::INITIAL_FLUSH_WAIT)) {
    scheduler.FlushThread();
    spare.wake.wait();
  }
  return spare.marker;
}

void TaskSchedulerPool::StopSpares(TaskScheduler& scheduler) {
  Workers stopped;
  {
    absl::MutexLock lock{_spare_mutex};
    _spares_stopped = true;
    for (const auto& spare : _spares) {
      spare->marker = false;
    }
    for (auto* spare : _resting) {
      spare->wake.signal();
    }
    _resting.clear();
    stopped = std::exchange(_spares, {});
  }
  scheduler.WakeAll();
  for (const auto& spare : stopped) {
    spare->Join();
  }
}

bool TaskSchedulerPool::SpawnSpare(TaskScheduler& scheduler) {
  absl::MutexLock lock{_spare_mutex};
  if (_spares_stopped) {
    return false;
  }
  if (!_resting.empty()) {
    _resting.back()->wake.signal();
    _resting.pop_back();
    return true;
  }
  Reap(_spares);
  auto spare = Launch([this, &scheduler](Worker& self) {
    do {
      scheduler.ExecuteSpare(&self.marker);
    } while (Rest(scheduler, self));
    scheduler.FlushThread();
  });
  if (!spare) {
    return false;
  }
  Affinity{}.Release(spare->thread);
  _spares.push_back(std::move(spare));
  return true;
}

}  // namespace duckdb
