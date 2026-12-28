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

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "server/execution/index_scan/state.hpp"

namespace sdb::connector {
namespace {

bool CanPark(const duckdb::TableFunctionInput& input) noexcept {
  return input.blockable && input.interrupt_state &&
         input.results_execution_mode ==
           duckdb::AsyncResultsExecutionMode::TASK_EXECUTOR;
}

bool ShouldYield() {
  return duckdb::TaskScheduler::ShouldYield() ||
         SDB_FAILURE_ARMED("scan_stage_yields");
}

}  // namespace

bool ScanBarrier::Finish(State state) noexcept {
  auto open = State::Open;
  if (!_state.compare_exchange_strong(open, state, std::memory_order_acq_rel)) {
    return false;
  }
  _state.notify_all();
  return true;
}

void ScanBarrier::Release(duckdb::TableFunctionInput& input) {
  if (!input.blockable) {
    Finish(State::Released);
    return;
  }
  std::vector<duckdb::InterruptState> parked;
  {
    absl::MutexLock guard{input.blockable->lock};
    if (!Finish(State::Released)) {
      return;
    }
    parked = input.blockable->TakeBlockedTasks();
  }
  for (const auto& task : parked) {
    task.Callback();
  }
}

void ScanBarrier::Abandon() noexcept { Finish(State::Failed); }

bool ScanBarrier::Park(duckdb::TableFunctionInput& input) {
  absl::MutexLock guard{input.blockable->lock};
  if (Released() || !input.blockable->BlockTask(*input.interrupt_state)) {
    return false;
  }
  input.async_result = duckdb::AsyncResultType::BLOCKED;
  return true;
}

void ScanBarrier::Wait() const {
  if (Released()) {
    return;
  }
  duckdb::TaskScheduler::BlockingScope blocking;
  for (auto state = _state.load(std::memory_order_acquire);
       state == State::Open; state = _state.load(std::memory_order_acquire)) {
    _state.wait(State::Open, std::memory_order_acquire);
  }
}

bool ScanStage::Agree(StageEnd choice) noexcept {
  auto agreed = StageEnd::Open;
  return end.compare_exchange_strong(agreed, choice) || agreed == choice;
}

bool RunStage(duckdb::TableFunctionInput& input, ScanStage& stage, bool& inside,
              absl::FunctionRef<StagePiece()> run_piece,
              absl::FunctionRef<void()> finish) {
  static constexpr uint32_t kClosed = uint32_t{1} << 31;
  auto& barrier = stage.barrier;
  if (barrier.Released()) {
    return barrier.Passed();
  }
  const bool can_park = CanPark(input);
  if (inside || stage.inside.fetch_add(1) < kClosed) {
    absl::Cleanup abandon = [&] { barrier.Abandon(); };
    inside = true;
    auto piece = run_piece();
    for (; piece == StagePiece::Done; piece = run_piece()) {
      if (can_park && ShouldYield() && stage.Agree(StageEnd::Parks)) {
        input.async_result = duckdb::AsyncResultType::HAVE_MORE_OUTPUT;
        std::move(abandon).Cancel();
        return false;
      }
    }
    inside = false;
    auto others = stage.inside.fetch_sub(1) - 1;
    const bool is_last =
      others == 0 && stage.inside.compare_exchange_strong(others, kClosed);
    if (is_last) {
      finish();
      barrier.Release(input);
    }
    std::move(abandon).Cancel();
    if (piece == StagePiece::Quit && !is_last) {
      return false;
    }
  }
  if (!can_park || stage.Agree(StageEnd::Waits)) {
    barrier.Wait();
  } else if (barrier.Park(input)) {
    return false;
  }
  return barrier.Passed();
}

}  // namespace sdb::connector
