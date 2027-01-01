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

#include <absl/synchronization/mutex.h>

#include "iresearch/utils/system/profiler.hpp"
#include "server/execution/pipeline/executor.hpp"
#include "server/session/progress/bar_display.hpp"

namespace duckdb {

using progress_bar_display_create_func_t =
  std::function<std::unique_ptr<ProgressBarDisplay>()>;

struct QueryProgress {
  friend class ProgressBar;

 public:
  QueryProgress();
  void Initialize();
  void Restart();
  double GetPercentage() { return percentage; }
  uint64_t GetRowsProcessed() { return rows_processed; }
  uint64_t GetTotalRowsToProcess() { return total_rows_to_process; }

 private:
  double percentage;
  uint64_t rows_processed;
  uint64_t total_rows_to_process;
};

class ProgressBar {
 public:
  static std::unique_ptr<ProgressBarDisplay> DefaultProgressBarDisplay();

  explicit ProgressBar(
    Executor& executor, idx_t show_progress_after,
    const progress_bar_display_create_func_t& create_display_func =
      ProgressBar::DefaultProgressBarDisplay);

  //! Starts the thread
  void Start();
  //! Updates the progress bar and prints it to the screen
  void Update(bool final);
  QueryProgress GetDetailedQueryProgress() { return query_progress; }
  void PrintProgress(double percentage);
  void FinishProgressBarPrint();
  bool ShouldPrint(bool final) const;
  bool PrintEnabled() const { return display != nullptr; }

 private:
  //! The executor
  Executor& executor;
  //! The profiler used to measure the time since the progress bar was started
  Profiler profiler;
  //! The time in ms after which to start displaying the progress bar
  idx_t show_progress_after;
  //! Keeps track of the total progress of a query
  QueryProgress query_progress;
  //! The display used to print the progress
  std::unique_ptr<ProgressBarDisplay> display;
  //! Whether or not profiling is supported for the current query
  bool supported = true;
  //! Whether the bar has already finished
  bool finished = false;
};

}  // namespace duckdb
