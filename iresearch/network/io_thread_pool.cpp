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

#include <absl/synchronization/notification.h>
#include <pthread.h>

#include <iresearch/network/io_thread_pool.hpp>
#include <iresearch/utils/assert.hpp>
#include <yaclib/async/contract.hpp>

namespace irs::network {
namespace {

constexpr char kIoThreadName[] = "sdb_io";

thread_local bool gOnIoThread = false;

void NameIoThread() {
  gOnIoThread = true;
#if defined(__linux__)
  pthread_setname_np(pthread_self(), kIoThreadName);
#elif defined(__APPLE__)
  pthread_setname_np(kIoThreadName);
#endif
}

}  // namespace

bool IoThreadPool::OnIoThread() noexcept { return gOnIoThread; }

IoThreadPool::IoThreadPool(std::uint32_t threads) {
  if (threads == 0) {
    threads = 1;
  }
  _workers.reserve(threads);
  for (std::uint32_t i = 0; i < threads; ++i) {
    _workers.push_back(std::make_unique<Worker>());
  }
}

IoThreadPool::~IoThreadPool() { Stop(); }

IoExecutor& IoThreadPool::Next() noexcept {
  const auto index =
    _next.fetch_add(1, std::memory_order_relaxed) % _workers.size();
  return *_workers[index];
}

void IoThreadPool::Start() {
  for (auto& worker : _workers) {
    worker->thread = std::jthread{[w = worker.get()] {
      NameIoThread();
      w->Context().run();
    }};
  }
}

yaclib::Future<> IoThreadPool::Delay(
  std::chrono::steady_clock::duration duration) {
  auto [future, promise] = yaclib::MakeContract<>();
  if (duration <= std::chrono::steady_clock::duration::zero()) {
    std::move(promise).Set();
    return std::move(future);
  }
  absl::MutexLock lock{&_mutex};
  if (IsStopping()) {
    std::move(promise).Set();
    return std::move(future);
  }
  auto& worker = *_workers[_next_delay++ % _workers.size()];
  auto timer =
    std::make_shared<asio_ns::steady_timer>(worker.Context(), duration);
  timer->async_wait([this, timer, promise = std::move(promise)](
                      const asio_ns::error_code&) mutable {
    {
      absl::MutexLock lock{&_mutex};
      _delays.erase(timer);
    }
    std::move(promise).Set();
  });
  _delays.insert(std::move(timer));
  return std::move(future);
}

void IoThreadPool::RequestStop() noexcept {
  std::vector<std::shared_ptr<asio_ns::steady_timer>> delays;
  {
    absl::MutexLock lock{&_mutex};
    _stopping.store(true, std::memory_order_release);
    delays.assign(_delays.begin(), _delays.end());
  }
  for (const auto& timer : delays) {
    asio_ns::post(timer->get_executor(), [timer] { timer->cancel(); });
  }
}

void IoThreadPool::WaitForRunningHandlers() {
  SDB_ASSERT(IsStopping());
  {
    absl::MutexLock lock{&_mutex};
    _mutex.Await(absl::Condition{&_delays, &Delays::empty});
  }
  for (auto& worker : _workers) {
    absl::Notification reached;
    asio_ns::post(worker->Context(), [&] { reached.Notify(); });
    reached.WaitForNotification();
  }
}

void IoThreadPool::Stop() noexcept {
  RequestStop();
  for (auto& worker : _workers) {
    worker->guard.reset();
    worker->Context().stop();
  }
  for (auto& worker : _workers) {
    if (worker->thread.joinable()) {
      worker->thread.join();
    }
  }
}

}  // namespace irs::network
