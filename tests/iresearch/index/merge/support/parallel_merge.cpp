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

#include "index/merge/support/parallel_merge.hpp"

#include <iresearch/common/fault_points.hpp>
#include <iresearch/index/merge/merge_executor.hpp>
#include <iresearch/index/merge/merge_work.hpp>
#include <iresearch/main/client_config.hpp>
#include <iresearch/runtime/runtime.hpp>

namespace tests::merge {
namespace {

bool ArmShuffle(bool shuffled) {
#ifdef SDB_FAULT_INJECTION
  return shuffled && duckdb::FaultPoints::Arm("irs::ExecuteMerge::Shuffle");
#else
  return false;
#endif
}

void DisarmShuffle() {
#ifdef SDB_FAULT_INJECTION
  duckdb::FaultPoints::Disarm("irs::ExecuteMerge::Shuffle");
#endif
}

}  // namespace

MergeSession::MergeSession(size_t threads)
  : _connection{irs::Runtime::Get().Db()} {
  duckdb::ClientConfig::GetConfig(*_connection.context).threads = threads;
}

ShuffledUnits::ShuffledUnits(bool shuffled) : _armed{ArmShuffle(shuffled)} {}

ShuffledUnits::~ShuffledUnits() {
  if (_armed) {
    DisarmShuffle();
  }
}

bool AnyUnitFits(size_t) noexcept { return true; }

bool Fits(const irs::MergeMemory& memory, uint64_t bytes) noexcept {
  return memory.Units() == 0 || memory.Within(bytes);
}

bool RunSteps(irs::MergeItem& item, const irs::MergeProgress& progress) {
  do {
    if (!progress()) {
      return false;
    }
  } while (item.Step());
  return true;
}

bool RunSetup(irs::MergePlan& plan, size_t threads) {
  const auto setup = plan.StartSetupUnit(threads);
  while (setup->Step()) {
  }
  return !setup->Failed();
}

bool RunUnit(irs::MergePlan& plan, size_t unit) {
  const auto item = plan.StartUnit(unit);
  while (item->Step()) {
  }
  return !item->Failed();
}

bool ExecuteMerge(duckdb::ClientContext& context, irs::MergePlan& plan) {
  irs::MergeStatement statement{context, plan};
  return statement.Finish();
}

bool ExecuteMerge(irs::MergePlan& plan) {
  const MergeSession session{plan.Threads()};
  return ExecuteMerge(session.Context(), plan);
}

bool RunPrep(irs::MergePlan& plan) {
  irs::PrepWork work{plan.PrepUnits()};
  while (const auto unit = work.Pick(AnyUnitFits)) {
    work.Start(*unit);
    const auto item = plan.StartPrepUnit(*unit);
    while (item->Step()) {
    }
    if (item->Failed()) {
      return false;
    }
    work.Finish(*unit);
  }
  return work.Done() && plan.Stage() == irs::MergeStage::Work;
}

bool PreparePlan(irs::MergePlan& plan, size_t threads) {
  return RunSetup(plan, threads) && RunPrep(plan);
}

irs::Workers MergeWorkers(size_t threads) {
  return {
    .scheduler = &irs::Runtime::Get().Db().GetScheduler(),
    .width = threads,
  };
}

bool ExecutePlan(irs::MergePlan& plan) {
  return irs::RunStages(plan, MergeWorkers(plan.Threads()));
}

bool OrderKeys(irs::KeyOrder& order, size_t partitions,
               const irs::MergeProgress& progress) {
  order.Begin(partitions);
  for (size_t phase = 0; phase != order.Phases().size(); ++phase) {
    for (size_t index = 0; index != order.Phases()[phase].items; ++index) {
      const auto item = order.StartItem(phase, index);
      if (item && !RunSteps(*item, progress)) {
        return false;
      }
    }
  }
  return true;
}

}  // namespace tests::merge
