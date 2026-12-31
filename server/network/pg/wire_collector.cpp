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

#include "server/network/pg/wire_collector.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <optional>
#include <vector>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/execution/command/execute.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/result/collector.hpp"
#include "server/network/pg/wire_frames.hpp"
#include "server/network/stream_transport.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/prepared_statement_data.hpp"
#include "server/session/result/query_result.hpp"

namespace sdb::network::pg {
namespace {

// The settings template is cloned per lstate (SerializationContext owns a
// per-lstate types cache and buffer pointer, so it is not copyable as-is).
irs::pg::SerializationContext CloneProto(
  const irs::pg::SerializationContext& proto) {
  irs::pg::SerializationContext context;
  static_cast<irs::pg::SerializationSettings&>(context) = proto;
  return context;
}

class PgWireCollectorGlobalState final : public duckdb::GlobalSinkState {
 public:
  std::shared_ptr<WireSinkContext> ctx;
};

class PgWireCollectorLocalState final : public duckdb::LocalSinkState {
 public:
  // Parallel mode encodes into this; direct mode encodes into the session's
  // _send instead and never touches it. Starts tiny: short queries seal one
  // small chain (or none in direct mode).
  message::Buffer buffer{kWireChunkMin, kWireChunkMax};
  std::optional<RowEncoder> encoder;
  duckdb::ColumnDataAppendState append;
  const duckdb::ColumnDataCollection* appended = nullptr;
  // Committed-bytes watermark at the last Seal; the gap to the buffer's
  // TotalCommitted() drives the next seal. Direct mode reads ctx.send instead.
  size_t sealed_total = 0;
  duckdb::idx_t batch = 0;
  // Armed by the session only for COPY ... TO STDOUT (binary/text); the
  // collector then feeds pg_stat_progress_copy per chunk. Null on every other
  // statement.
  sdb::pg::ProgressMetrics* progress = nullptr;
};

class PhysicalPgWireCollector final : public duckdb::PhysicalResultCollector {
 public:
  PhysicalPgWireCollector(duckdb::PhysicalPlan& physical_plan,
                          duckdb::PreparedStatementData& data,
                          std::shared_ptr<WireSinkContext> ctx)
    : PhysicalResultCollector(physical_plan, data), _ctx{std::move(ctx)} {}

  duckdb::SinkResultType Sink(duckdb::ExecutionContext& context,
                              duckdb::DataChunk& chunk,
                              duckdb::OperatorSinkInput& input) const override {
    auto& ctx =
      *irs::utils::downCast<PgWireCollectorGlobalState>(input.global_state).ctx;
    auto& lstate =
      irs::utils::downCast<PgWireCollectorLocalState>(input.local_state);
    if (!lstate.encoder) {
      lstate.encoder.emplace(context.client, ctx, types);
      if (ctx.row_encoding != RowEncoding::DataRow) {
        lstate.progress = &ConnectionContext::Get(context.client).Progress();
      }
    }
    if (ctx.paged) {
      return SinkPage(context.client, chunk, ctx, lstate,
                      input.interrupt_state);
    }
    if (ctx.mode == WireSinkContext::Mode::Ordered) {
      lstate.batch = lstate.partition_info.batch_index.GetIndex();
      ctx.MoveTurn(lstate.partition_info.min_batch_index.GetIndex());
    }
    if (ctx.IsAhead(lstate.batch)) {
      if (ctx.ParkAhead(lstate.batch, input.interrupt_state)) {
        return duckdb::SinkResultType::BLOCKED;
      }
    } else if (OverHighWater(ctx)) {
      ctx.BlockSink(input.interrupt_state);
      return duckdb::SinkResultType::BLOCKED;
    }

    auto& out =
      ctx.mode == WireSinkContext::Mode::Direct ? *ctx.send : lstate.buffer;
    auto& encoder = *lstate.encoder;
    auto& rows = encoder.Render(context.client, chunk);
    switch (ctx.row_encoding) {
      case RowEncoding::DataRow:
        WriteDataChunk(out, rows, encoder.Serializer(), encoder.Settings(), 0,
                       rows.size());
        break;
      case RowEncoding::CopyBinary: {
        const bool header = ctx.mode == WireSinkContext::Mode::Direct &&
                            ctx.copy_binary_header && rows.size() > 0;
        WriteCopyChunk<RowEncoding::CopyBinary>(out, rows, encoder.Serializer(),
                                                encoder.Settings(), header);
        if (header) {
          ctx.copy_binary_header = false;
        }
        break;
      }
      case RowEncoding::CopyText:
        WriteCopyChunk<RowEncoding::CopyText>(out, rows, encoder.Serializer(),
                                              encoder.Settings(), false);
        break;
    }
    ctx.rows.fetch_add(chunk.size(), std::memory_order_relaxed);
    if (lstate.progress) {
      lstate.progress->AddProcessed(
        static_cast<int64_t>(chunk.size()),
        static_cast<int64_t>(chunk.GetAllocationSize()));
      SDB_WAIT_ON_FAILURE("pause_copy_to_mid_stream");
    }

    if (ctx.mode == WireSinkContext::Mode::Direct) {
      // Publish progress for the session's backpressure/unblock checks; the
      // send buffer's own threshold auto-flush streams the bytes out.
      ctx.direct_committed.store(out.TotalCommitted(),
                                 std::memory_order_release);
    } else if (out.TotalCommitted() - lstate.sealed_total >= kSendFlushSize) {
      Seal(ctx, lstate);
    }
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }

  duckdb::SinkCombineResultType Combine(
    duckdb::ExecutionContext& context,
    duckdb::OperatorSinkCombineInput& input) const override {
    auto& ctx =
      *irs::utils::downCast<PgWireCollectorGlobalState>(input.global_state).ctx;
    auto& lstate =
      irs::utils::downCast<PgWireCollectorLocalState>(input.local_state);
    if (lstate.encoder) {
      Seal(ctx, lstate);
    }
    if (ctx.mode == WireSinkContext::Mode::Ordered) {
      ctx.MoveTurn(lstate.partition_info.min_batch_index.GetIndex());
    }
    return duckdb::SinkCombineResultType::FINISHED;
  }

  duckdb::SinkNextBatchType NextBatch(
    duckdb::ExecutionContext&,
    duckdb::OperatorSinkNextBatchInput& input) const override {
    auto& ctx =
      *irs::utils::downCast<PgWireCollectorGlobalState>(input.global_state).ctx;
    auto& lstate =
      irs::utils::downCast<PgWireCollectorLocalState>(input.local_state);
    Seal(ctx, lstate);
    ctx.MoveTurn(lstate.partition_info.min_batch_index.GetIndex());
    return duckdb::SinkNextBatchType::READY;
  }

  duckdb::SinkNextBatchType UpdateMinBatchIndex(
    duckdb::ExecutionContext&,
    duckdb::OperatorSinkNextBatchInput& input) const override {
    irs::utils::downCast<PgWireCollectorGlobalState>(input.global_state)
      .ctx->MoveTurn(
        input.local_state.partition_info.min_batch_index.GetIndex());
    return duckdb::SinkNextBatchType::READY;
  }

  std::unique_ptr<duckdb::GlobalSinkState> GetGlobalSinkState(
    duckdb::ClientContext& context) const override {
    auto state = std::make_unique<PgWireCollectorGlobalState>();
    state->ctx = _ctx;
    return std::move(state);
  }

  std::unique_ptr<duckdb::LocalSinkState> GetLocalSinkState(
    duckdb::ExecutionContext& context) const override {
    return std::make_unique<PgWireCollectorLocalState>();
  }

  // The rows already went to the wire; the session only needs a valid result
  // object for the standard fetch/cleanup path.
  std::unique_ptr<duckdb::QueryResult> GetResult(
    duckdb::GlobalSinkState& state) const override {
    auto collection = std::make_unique<duckdb::ColumnDataCollection>(
      duckdb::Allocator::DefaultAllocator(), types);
    return std::make_unique<duckdb::QueryResult>(statement_type, properties,
                                                 names, std::move(collection));
  }

  bool ParallelSink() const override {
    return _ctx->mode != WireSinkContext::Mode::Direct;
  }

  // Direct depends on receiving chunks in pipeline order (it streams straight
  // to the wire); ParallelSink()==false already serializes it, so this is the
  // matching intent. Parallel does not care -- letting the pipeline
  // cache/reorder is free throughput.
  bool SinkOrderDependent() const override {
    return _ctx->mode == WireSinkContext::Mode::Direct;
  }

  duckdb::OperatorPartitionInfo RequiredPartitionInfo() const override {
    return duckdb::OperatorPartitionInfo{_ctx->mode ==
                                         WireSinkContext::Mode::Ordered};
  }

 private:
  // Protocol max_rows: emit up to the row budget on the single Direct sink,
  // then suspend. DuckDB re-delivers this chunk after BLOCKED, so page_offset
  // resumes a partially emitted chunk on the next Execute.
  duckdb::SinkResultType SinkPage(duckdb::ClientContext& context,
                                  duckdb::DataChunk& chunk,
                                  WireSinkContext& ctx,
                                  PgWireCollectorLocalState& lstate,
                                  const duckdb::InterruptState& state) const {
    auto* rest = ctx.rest.get();
    const auto sent = ctx.rows.load(std::memory_order_relaxed);
    const auto budget = ctx.row_budget.load(std::memory_order_acquire);
    const auto start = ctx.page_offset;
    const auto end =
      start + std::min<duckdb::idx_t>(chunk.size() - start, budget - sent);
    if (start != end) {
      if (OverHighWater(ctx)) {
        ctx.BlockSink(state);
        return duckdb::SinkResultType::BLOCKED;
      }
      auto& encoder = *lstate.encoder;
      WriteDataChunk(*ctx.send, encoder.Render(context, chunk),
                     encoder.Serializer(), encoder.Settings(), start, end);
      ctx.direct_committed.store(ctx.send->TotalCommitted(),
                                 std::memory_order_release);
      ctx.page_offset = end;
      ctx.rows.fetch_add(end - start, std::memory_order_release);
    }
    if (!rest && (end < chunk.size() || sent + (end - start) == budget)) {
      ctx.BlockSink(state);
      return duckdb::SinkResultType::BLOCKED;
    }
    if (end < chunk.size()) {
      Keep(*rest, chunk, end, lstate);
    }
    ctx.page_offset = 0;
    return duckdb::SinkResultType::NEED_MORE_INPUT;
  }

  void Keep(duckdb::ColumnDataCollection& rest, duckdb::DataChunk& chunk,
            duckdb::idx_t begin, PgWireCollectorLocalState& lstate) const {
    if (lstate.appended != &rest) {
      rest.InitializeAppend(lstate.append);
      lstate.appended = &rest;
    }
    if (begin == 0) {
      rest.Append(lstate.append, chunk);
      return;
    }
    duckdb::DataChunk part;
    part.InitializeEmpty(types);
    part.Slice(chunk, begin, chunk.size());
    rest.Append(lstate.append, part);
  }

  bool OverHighWater(const WireSinkContext& ctx) const {
    if (ctx.mode == WireSinkContext::Mode::Direct) {
      return ctx.send->TotalCommitted() -
               ctx.send_written->load(std::memory_order_acquire) >
             kSendHighWater;
    }
    return ctx.queued_bytes.load(std::memory_order_relaxed) > kSendHighWater;
  }

  void Seal(WireSinkContext& ctx, PgWireCollectorLocalState& lstate) const {
    lstate.sealed_total = lstate.buffer.TotalCommitted();
    auto chain = lstate.buffer.ReleaseChain();
    if (chain.head) {
      ctx.PushBatch(lstate.batch, std::move(chain));
    }
  }

  std::shared_ptr<WireSinkContext> _ctx;
};

// Whether the collector's pipeline will actually run on more than one thread:
// multiple threads available AND every pipeline source supports parallel
// execution. A single-thread pool, or a non-parallel source like an in-out
// table function (generate_series/range -- one input row, one local state),
// runs the sink single-threaded, so Parallel mode would only pay its
// queue/splice overhead for a lone encoder. Source-only, mirroring DuckDB's own
// AllSourcesSupportBatchIndex idiom (GetSources walks to the pipeline sources,
// flattening set operations).
// An EXECUTE keeps the prepared plan in a member and leaves `children` empty,
// so it answers GetSources() with itself -- a source that never parallelizes --
// and hides an inner ORDER BY from PreserveInsertionOrder. Both questions are
// about the plan it runs.
duckdb::PhysicalOperator& ExecutedPlan(duckdb::PhysicalOperator& root) {
  auto* op = &root;
  while (op->type == duckdb::PhysicalOperatorType::EXECUTE) {
    op = &irs::utils::downCast<duckdb::PhysicalExecute>(*op).plan;
  }
  return *op;
}

bool PlanRunsParallel(duckdb::ClientContext& context,
                      duckdb::PhysicalOperator& root) {
  if (duckdb::TaskScheduler::QueryThreads(context) <= 1) {
    return false;
  }
  for (auto& source : root.GetSources()) {
    if (!source.get().ParallelSource()) {
      return false;
    }
  }
  return true;
}

bool StreamsInParallel(const duckdb::PhysicalOperator& op) {
  using Type = duckdb::PhysicalOperatorType;
  if (op.IsSource()) {
    return op.ParallelSource();
  }
  if (op.type == Type::CTE) {
    return StreamsInParallel(op.children[1]);
  }
  return (op.type == Type::UNION || op.ParallelOperator()) &&
         absl::c_all_of(op.children, StreamsInParallel);
}

WireSinkContext::Mode ModeOf(duckdb::ClientContext& context,
                             duckdb::PhysicalOperator& plan) {
  using Mode = WireSinkContext::Mode;
  using Planner = duckdb::PhysicalPlanGenerator;
  if (!PlanRunsParallel(context, plan)) {
    return Mode::Direct;
  }
  if (!Planner::PreserveInsertionOrder(context, plan)) {
    return Mode::Parallel;
  }
  return Planner::OrderPreservationRecursive(plan) ==
               duckdb::OrderPreservationType::INSERTION_ORDER &&
             StreamsInParallel(plan) && Planner::UseBatchIndex(context, plan)
           ? Mode::Ordered
           : Mode::Direct;
}

bool FitsDescription(const duckdb::PreparedStatementData& data,
                     const RowShape& described) {
  if (data.types.size() != described.types.size()) {
    return false;
  }
  for (size_t column = 0; column < data.types.size(); ++column) {
    const auto& type = described.types[column];
    if (!type.IsUnknown() &&
        (irs::pg::Type2Oid(data.types[column]) != irs::pg::Type2Oid(type) ||
         data.names[column] != described.names[column])) {
      return false;
    }
  }
  return true;
}

}  // namespace

RowEncoder::RowEncoder(duckdb::ClientContext& context,
                       const WireSinkContext& wire,
                       std::span<const duckdb::LogicalType> types)
  : _settings{CloneProto(wire.proto)} {
  std::vector<irs::pg::VarFormat> formats;
  formats.reserve(types.size());
  for (size_t column = 0; column < types.size(); ++column) {
    formats.push_back(FormatFor(wire.formats, column));
  }
  std::vector<duckdb::LogicalType> sent;
  if (wire.duckdb_rendering) {
    sent.reserve(types.size());
    _rendered.reserve(types.size());
    for (size_t column = 0; column < types.size(); ++column) {
      _rendered.push_back(formats[column] != irs::pg::VarFormat::Binary &&
                          types[column] != duckdb::LogicalType::VARCHAR);
      sent.push_back(_rendered.back() ? duckdb::LogicalType::VARCHAR
                                      : types[column]);
    }
    if (absl::c_linear_search(_rendered, true)) {
      _text.Initialize(duckdb::Allocator::Get(context), sent);
      types = sent;
    } else {
      _rendered.clear();
    }
  }
  _serializer.emplace(types, formats, _settings);
}

duckdb::DataChunk& RowEncoder::Render(duckdb::ClientContext& context,
                                      duckdb::DataChunk& rows) {
  if (_rendered.empty()) {
    return rows;
  }
  _text.Reset();
  for (size_t column = 0; column < _rendered.size(); ++column) {
    if (_rendered[column]) {
      duckdb::VectorOperations::Cast(context, rows.data[column],
                                     _text.data[column], rows.size());
    } else {
      _text.data[column].Reference(rows.data[column]);
    }
  }
  _text.SetCardinalityUnsafe(rows.size());
  return _text;
}

KeptRows::KeptRows(duckdb::ClientContext& context, WireSinkContext& wire)
  : _rows{std::move(wire.rest)},
    _begin{wire.rows.load(std::memory_order_relaxed)} {
  _rows->InitializeScan(_scan);
  _rows->InitializeScanChunk(_scan, _chunk);
  SetFormats(context, wire);
}

void KeptRows::SetFormats(duckdb::ClientContext& context,
                          const WireSinkContext& wire) {
  _encoder.emplace(context, wire, _rows->Types());
  _page = nullptr;
}

uint64_t KeptRows::Write(duckdb::ClientContext& context, message::Buffer& out,
                         uint64_t row, uint64_t limit, bool backward) {
  const auto index = row - _begin;
  if (index >= _rows->Count()) {
    return 0;
  }
  if (!_page || index < _scan.current_row_index ||
      index >= _scan.next_row_index) {
    _rows->Seek(index, _scan, _chunk);
    _page = &_encoder->Render(context, _chunk);
  }
  const auto write = [&](duckdb::idx_t begin, duckdb::idx_t end) {
    WriteDataChunk(out, *_page, _encoder->Serializer(), _encoder->Settings(),
                   begin, end);
  };
  const auto offset = index - _scan.current_row_index;
  if (!backward) {
    const auto count = std::min<uint64_t>(limit, _chunk.size() - offset);
    write(offset, offset + count);
    return count;
  }
  const auto count = std::min<uint64_t>(limit, offset + 1);
  for (uint64_t i = 0; i != count; ++i) {
    write(offset - i, offset - i + 1);
  }
  return count;
}

std::unique_ptr<duckdb::PhysicalOperator> MakeWireCollector(
  duckdb::ClientContext& context, duckdb::PreparedStatementData& data) {
  auto ctx = ConnectionContext::Get(context).wire_sink;
  if (!ctx || data.properties.return_type !=
                duckdb::StatementReturnType::QUERY_RESULT) {
    return duckdb::PhysicalResultCollector::GetResultCollector(context, data);
  }
  ctx->context = ConnectionContext::Get(context).shared_from_this();
  ctx->engaged = true;
  if (ctx->announce_rowdesc) {
    WriteRowDescription(*ctx->send, data.types, data.names, data.origins,
                        ctx->formats);
  } else if (ctx->described && !FitsDescription(data, *ctx->described)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cached plan must not change result type"));
  }
  if (ctx->paged &&
      data.properties.result_eagerness == duckdb::ResultEagerness::FORCED) {
    ctx->rest =
      std::make_unique<duckdb::ColumnDataCollection>(context, data.types);
  }
  auto& physical_plan = *data.physical_plan;
  auto& root = physical_plan.Root();
  // Parallel (workers encode into a completion-order queue the session splices)
  // only when it pays: the plan actually runs multi-threaded AND its output
  // order is not client-observable. Ordered when the rows keep the order of
  // sources that number their batches (preserve_insertion_order on). Everything
  // else is Direct (a single sink encoding straight into _send) -- a paged
  // portal, a plan that won't parallelize (single-thread pool or a non-parallel
  // source), or an ORDER BY / TOP N.
  ctx->mode = ctx->paged ? WireSinkContext::Mode::Direct
                         : ModeOf(context, ExecutedPlan(root));
  ctx->ahead_max =
    std::min<size_t>(duckdb::TaskScheduler::QueryThreads(context) *
                       WireSinkContext::kAheadPerThread,
                     WireSinkContext::kAheadMax);
  return std::make_unique<PhysicalPgWireCollector>(physical_plan, data, ctx);
}

}  // namespace sdb::network::pg
