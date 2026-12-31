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

#include <absl/base/thread_annotations.h>

#include <queue>
#include <span>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/size.hpp"
#include "server/session/result/buffered_data.hpp"

namespace sdb {

class ConnectionContext;

}  // namespace sdb
namespace duckdb {

class SimpleBufferedData : public BufferedData {
 public:
  static constexpr const BufferedData::Type TYPE = BufferedData::Type::SIMPLE;

 public:
  SimpleBufferedData(sdb::ConnectionContext& context, ResultLifetime lifetime,
                     ResultFormatContext format_context,
                     std::shared_ptr<ResultFormat> format)
    : BufferedData(BufferedData::Type::SIMPLE, context, lifetime,
                   std::move(format_context), std::move(format)),
      buffered_count(0) {}

 public:
  //! Buffer the finished unit, or block the sink when the unit does not fit.
  bool AppendOrBlock(std::unique_ptr<ResultUnit> unit,
                     const InterruptState& blocked_sink);
  bool HasBlockedSink() override;
  bool HasObservableUnit() override;
  void UnblockSinks() override;
  std::unique_ptr<ResultUnit> Scan() override;

 protected:
  //! The buffer will not accept more input, and blocking requires a non-empty
  //! buffer, so a saturated buffer always holds a poppable unit
  bool ReplenishSatisfied() override;

 private:
  //! Pop restartable sinks into to_unblock.
  void CollectRestartableSinks(absl::MutexLock& lock,
                               std::vector<BlockedSink>& to_unblock)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(glock);

 private:
  //! Our handles to reschedule the blocked sink tasks
  std::queue<BlockedSink> blocked_sinks ABSL_GUARDED_BY(glock);
  //! The unread units, in arrival order. The buffer owns each unit until its
  //! pop
  std::queue<std::unique_ptr<ResultUnit>,
             irs::TrackedDeque<std::unique_ptr<ResultUnit>>>
    unread_units ABSL_GUARDED_BY(glock);
  //! The bytes currently buffered
  std::atomic<idx_t> buffered_count;
};

}  // namespace duckdb
