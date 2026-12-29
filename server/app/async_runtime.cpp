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

#include "server/app/async_runtime.hpp"

#include <absl/flags/flag.h>

#include <algorithm>
#include <cstdint>

#include "iresearch/utils/system/cpu_groups.hpp"
#include "iresearch/utils/system/number_of_cores.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "server/network/io/asio_ns.hpp"

ABSL_FLAG(uint64_t, io_threads, 0,
          "IO threads for HTTP and pg-wire connections and for timers (0 = one "
          "per eight physical cores).");

namespace irs {
namespace {

uint32_t IoThreads() {
  auto threads = static_cast<uint32_t>(absl::GetFlag(FLAGS_io_threads));
  if (threads == 0) {
    threads = static_cast<uint32_t>(
      std::max<int64_t>(1, (CountPhysicalCores() + 7) / 8));
    absl::SetFlag(&FLAGS_io_threads, threads);
  }
  return threads;
}

}  // namespace

AsyncRuntime::AsyncRuntime(std::vector<duckdb::ConfigurationOption> settings,
                           void (*configure)(duckdb::RuntimeConfig&))
  : Runtime{std::move(settings), configure},
    _io{IoThreads()},
    _background{Scheduler(), duckdb::SchedulerClass::BACKGROUND} {
  _io.Start();
  Run([] { CpuGroups::OfProcess(); }).Detach();
}

AsyncRuntime::~AsyncRuntime() {
  RequestStop();
  _background.Drain();
  StopScheduler();
  _io.Stop();
}

std::shared_ptr<void> AsyncRuntime::CallAt(int64_t ticks,
                                           absl::AnyInvocable<void()> call) {
  auto timer = std::make_shared<asio_ns::steady_timer>(
    _io.Next().Context(), std::chrono::nanoseconds(duckdb::TimePoint::ToNanos(
                            ticks - duckdb::TimePoint::Now())));
  timer->async_wait([timer, call = std::move(call)](
                      const asio_ns::error_code& canceled) mutable {
    if (!canceled) {
      call();
    }
  });
  return {nullptr, [waiting = std::weak_ptr{timer}](void*) {
            if (const auto timer = waiting.lock()) {
              timer->cancel();
            }
          }};
}

}  // namespace irs
