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

#include "server/network/io/thread_pool.hpp"

#include <pthread.h>

#include <yaclib/async/contract.hpp>

#include "iresearch/utils/debug/assert.hpp"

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
    std::move(promise).Set();
    absl::MutexLock lock{&_mutex};
    _delays.erase(timer);
  });
  _delays.insert(std::move(timer));
  return std::move(future);
}

void IoThreadPool::RequestStop() noexcept {
  SDB_ASSERT(!OnIoThread());
  const auto delivered = [this]() ABSL_SHARED_LOCKS_REQUIRED(_mutex) {
    return _delays.empty();
  };
  absl::MutexLock lock{&_mutex};
  _stopping.store(true, std::memory_order_release);
  for (const auto& timer : _delays) {
    asio_ns::post(timer->get_executor(), [timer] { timer->cancel(); });
  }
  _mutex.Await(absl::Condition{&delivered});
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
