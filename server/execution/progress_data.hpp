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

#include <algorithm>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

struct ProgressData {
  double done = 0.0;
  double total = 0.0;
  bool invalid = false;

 public:
  //! `done` of `total` steps, which is everything if there are none
  static ProgressData Of(idx_t done, idx_t total) {
    if (total == 0) {
      return {.done = 1.0, .total = 1.0};
    }
    return {.done = double(std::min(done, total)), .total = double(total)};
  }
  //! The progress of a scan over rows, whose number isn't known before it
  //! starts
  static ProgressData OfRows(bool finished, idx_t rows, idx_t total_rows) {
    return finished || total_rows == 0 ? Of(finished, 1) : Of(rows, total_rows);
  }
  static ProgressData Unknown() {
    return {.done = 0.0, .total = 1.0, .invalid = true};
  }

  double ProgressDone() const {
    // ProgressDone requires a valid state
    D_ASSERT(IsValid());

    return done / total;
  }

  void Add(const ProgressData& other) {
    // Add is unchecked, propagating invalid
    done += other.done;
    total += other.total;
    invalid = invalid || other.invalid;
  }
  void Normalize(const double target = 1.0) {
    // Normalize checks only `target`, propagating invalid
    D_ASSERT(target > 0.0);
    if (IsValid()) {
      if (total > 0.0) {
        done /= total;
      }
      total = 1.0;
      done *= target;
      total *= target;
    } else {
      SetInvalid();
    }
  }
  void SetInvalid() { *this = Unknown(); }
  bool IsValid() const {
    return (!invalid) && (done >= 0.0) && (done <= total) && (total >= 0.0);
  }
};

//! `done` of `total` steps in percent
inline double Percent(idx_t done, idx_t total) {
  return 100.0 * ProgressData::Of(done, total).ProgressDone();
}

//! Keeps an estimated progress from decreasing, for operators whose total is
//! only known once they finish. The highest fraction reported so far is kept as
//! fixed-point, and is only touched when progress is requested.
struct MonotonicProgress {
 public:
  //! Returns the given progress, raised to the highest fraction that was
  //! returned before
  ProgressData Update(const ProgressData& progress) const {
    if (!progress.IsValid() || progress.total <= 0) {
      return progress;
    }
    auto fraction = static_cast<idx_t>(progress.done / progress.total *
                                       static_cast<double>(PRECISION));
    fraction = fraction > PRECISION ? PRECISION : fraction;
    const auto previous =
      max_fraction.fetch_max(fraction, std::memory_order_relaxed);
    auto result_fraction = fraction > previous ? fraction : previous;
    ProgressData result;
    result.done = static_cast<double>(result_fraction) /
                  static_cast<double>(PRECISION) * progress.total;
    result.total = progress.total;
    return result;
  }
  void Reset() { max_fraction.store(0, std::memory_order_relaxed); }

 private:
  static constexpr idx_t PRECISION = 1000000000;
  //! Updated when progress is requested, which only has const access to the
  //! operator state
  mutable std::atomic<idx_t> max_fraction{0};
};

//! Progress of a source that executes a known number of tasks - every task
//! contributes UNITS_PER_TASK units for each unit of its weight once it is
//! finished, and threads report the units of the task they are working on as it
//! advances
struct TaskProgress {
 public:
  static constexpr idx_t UNITS_PER_TASK = 1 << 20;

  void AddUnits(idx_t count) {
    units.fetch_add(count, std::memory_order_relaxed);
  }
  ProgressData GetProgress(idx_t weight_of_tasks) const {
    ProgressData result;
    result.total = static_cast<double>(weight_of_tasks);
    result.done = static_cast<double>(units.load(std::memory_order_relaxed)) /
                  static_cast<double>(UNITS_PER_TASK);
    if (result.done > result.total) {
      result.done = result.total;
    }
    return result;
  }
  void Reset() { units.store(0, std::memory_order_relaxed); }

 private:
  std::atomic<idx_t> units{0};
};

//! Reports the progress of the task a thread is working on to a TaskProgress
struct TaskProgressTracker {
 public:
  //! Starts reporting a new task
  void Start(idx_t weight) {
    task_units = weight * TaskProgress::UNITS_PER_TASK;
    reported_units = 0;
  }
  //! Reports that the current task has done "done" out of "total" work
  void Update(TaskProgress& progress, idx_t done, idx_t total) {
    idx_t done_units = task_units;
    if (total > 0 && done < total) {
      done_units = static_cast<idx_t>(static_cast<double>(task_units) *
                                      static_cast<double>(done) /
                                      static_cast<double>(total));
    }
    if (done_units > reported_units) {
      progress.AddUnits(done_units - reported_units);
      reported_units = done_units;
    }
  }
  //! Reports that the current task is finished
  void Finish(TaskProgress& progress) { Update(progress, 1, 1); }

 private:
  idx_t task_units = TaskProgress::UNITS_PER_TASK;
  idx_t reported_units = 0;
};

}  // namespace duckdb
