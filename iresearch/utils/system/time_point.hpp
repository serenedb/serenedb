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

#pragma once

#include <absl/base/internal/cycleclock.h>

#include <chrono>
#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

//! Monotonic clock time point, which is used to measure intervals.
class TimePoint {
 public:
  TimePoint() = default;

  static TimePoint Tick() { return TimePoint(Now()); }
  static int64_t Now() { return absl::base_internal::CycleClock::Now(); }
  static int64_t ThreadNanos();
  static int64_t FromNanos(int64_t nanos);
  static int64_t ToNanos(int64_t ticks);

  // Get current monotonic clock time in milliseconds.
  static int64_t GetTickMs() { return ToNanos(Now()) / 1000000; }
  // Get two timepoints difference in different units
  static double ElapsedSeconds(const TimePoint& start, const TimePoint& end) {
    return static_cast<double>(ElapsedNanos(start, end)) / 1e9;
  }
  static int64_t ElapsedMillis(const TimePoint& start, const TimePoint& end) {
    return ElapsedNanos(start, end) / 1000000;
  }
  static int64_t ElapsedMicros(const TimePoint& start, const TimePoint& end) {
    return ElapsedNanos(start, end) / 1000;
  }
  static int64_t ElapsedNanos(const TimePoint& start, const TimePoint& end) {
    return ToNanos(std::max<int64_t>(end.ticks - start.ticks, 0));
  }

  // Get the elapsed time since the start timepoint in different units
  double ElapsedSeconds() const { return ElapsedSeconds(*this, Tick()); }
  int64_t ElapsedMillis() const { return ElapsedMillis(*this, Tick()); }
  int64_t ElapsedMicros() const { return ElapsedMicros(*this, Tick()); }
  int64_t ElapsedNanos() const { return ElapsedNanos(*this, Tick()); }

 private:
  explicit TimePoint(int64_t ticks_p) : ticks(ticks_p) {}

  int64_t ticks = 0;
};

class Stopwatch {
 public:
  explicit Stopwatch(bool runs_p)
    : runs(runs_p), start(runs ? TimePoint::Tick() : TimePoint()) {}

  //! The nanoseconds since the start or the last lap, 0 when it does not run
  idx_t Lap() {
    if (!runs) {
      return 0;
    }
    const auto last = std::exchange(start, TimePoint::Tick());
    return NumericCast<idx_t>(TimePoint::ElapsedNanos(last, start));
  }

 private:
  const bool runs;
  TimePoint start;
};

}  // namespace duckdb
