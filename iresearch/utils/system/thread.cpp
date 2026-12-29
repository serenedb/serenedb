////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/system/thread.hpp"

#ifndef _WIN32
#include <sys/resource.h>
#endif

#include <chrono>
#include <ctime>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/system/time_point.hpp"

namespace duckdb {

void ThreadUtil::SleepMs(idx_t sleep_ms, optional_ptr<ClientContext> context) {
  auto start_time = TimePoint::Tick();
  static constexpr idx_t DEFAULT_SLEEP_INTERVAL_MS = 100;

  TaskScheduler::BlockingScope blocking;
  while (true) {
    if (context) {
      context->InterruptCheck();
    }
    auto elapsed_ms = static_cast<idx_t>(start_time.ElapsedMillis());
    if (elapsed_ms >= sleep_ms) {
      break;
    }
    auto remaining_ms = sleep_ms - elapsed_ms;
    std::this_thread::sleep_for(std::chrono::milliseconds(
      std::min(remaining_ms, DEFAULT_SLEEP_INTERVAL_MS)));
  }
}

int64_t ThreadUtil::Preemptions() {
#ifdef RUSAGE_THREAD
  if (rusage usage; ::getrusage(RUSAGE_THREAD, &usage) == 0) {
    return usage.ru_nivcsw;
  }
#endif
  return 0;
}

int64_t ThreadUtil::CpuNanos() {
  timespec time{};
  ::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &time);
  return int64_t{time.tv_sec} * 1'000'000'000 + time.tv_nsec;
}

}  // namespace duckdb
