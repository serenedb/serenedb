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

#include "network/pg/wire_collector.h"

#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/types/column/column_data_collection.hpp>
#include <iresearch/execution/operator/helper/physical_execute.hpp>
#include <iresearch/execution/operator/helper/physical_result_collector.hpp>
#include <iresearch/execution/physical_plan_generator.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/prepared_statement_data.hpp>
#include <iresearch/main/query_result.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/pg/types/mapping.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <optional>
#include <vector>

#include "network/pg/wire_frames.h"
#include "network/stream_transport.h"
#include "pg/connection_context.h"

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
  // Parallel mode encodes into this; direct mode points sctx at the session's
  // _send instead and never touches it. Starts tiny: short queries seal one
  // small chain (or none in direct mode).
  message::Buffer buffer{kWireChunkMin, kWireChunkMax};
  irs::pg::SerializationContext sctx;
  std::optional<irs::pg::ChunkSerializer> serializer;
  // Committed-bytes watermark at the last Seal; the gap to the buffer's
  // TotalCommitted() drives the next seal. Direct mode reads ctx.send instead.
  size_t sealed_total = 0;
  // Armed by the session only for COPY ... TO STDOUT (binary/text); the
  // collector then feeds pg_stat_progress_copy per chunk. Null on every other
  // statement.
  sdb::pg::ProgressMetrics* progress = nullptr;
  std::vector<bool> rendered;
  duckdb::DataChunk text;
  bool initialized = false;
};

bool RenderColumns(duckdb::ClientContext& context, const WireSinkContext& ctx,
                   const std::vector<duckdb::LogicalType>& types,
                   PgWireCollectorLocalState& lstate) {
  if (!ctx.duckdb_rendering) {
    return false;
  }
  lstate.rendered.assign(types.size(), false);
  std::vector<duckdb::LogicalType> text_types;
  text_types.reserve(types.size());
  bool any = false;
  for (size_t column = 0; column < types.size(); ++column) {
    lstate.rendered[column] =
      FormatFor(ctx.formats, column) != irs::pg::VarFormat::Binary &&
      types[column] != duckdb::LogicalType::VARCHAR;
    any = any || lstate.rendered[column];
    text_types.push_back(lstate.rendered[column] ? duckdb::LogicalType::VARCHAR
                                                 : types[column]);
  }
  if (any) {
    lstate.text.Initialize(duckdb::Allocator::Get(context), text_types);
  }
  return any;
}

duckdb::DataChunk& Rendered(duckdb::ClientContext& context,
                            duckdb::DataChunk& chunk,
                            PgWireCollectorLocalState& lstate) {
  if (lstate.rendered.empty()) {
    return chunk;
  }
  lstate.text.Reset();
  for (size_t column = 0; column < lstate.rendered.size(); ++column) {
    if (lstate.rendered[column]) {
      duckdb::VectorOperations::Cast(context, chunk.data[column],
                                     lstate.text.data[column], chunk.size());
    } else {
      lstate.text.data[column].Reference(chunk.data[column]);
    }
  }
  lstate.text.SetCardinalityUnsafe(chunk.size());
  return lstate.text;
}

class PhysicalPgWireCollector final : public duckdb::PhysicalResultCollector {
 public:
  PhysicalPgWireCollector(duckdb::PhysicalPlan& physical_plan,
                          duckdb::PreparedStatementData& data,
                          std::shared_ptr<WireSinkContext> ctx)
    : PhysicalResultCollector(physical_plan, data), _ctx{std::move(ctx)} {}

  duckdb::SinkResultType Sink(duckdb::ExecutionContext& context,
                              duckdb::DataChunk& chunk,
                              duckdb::OperatorSinkInput& input) const override {
    auto& ctx = *input.global_state.Cast<PgWireCollectorGlobalState>().ctx;
    auto& lstate = input.local_state.Cast<PgWireCollectorLocalState>();
    if (!lstate.initialized) {
      lstate.sctx = CloneProto(ctx.proto);
      if (!RenderColumns(context.client, ctx, types, lstate)) {
        lstate.rendered.clear();
      }
      std::vector<duckdb::LogicalType> column_types;
      std::vector<irs::pg::VarFormat> formats;
      column_types.reserve(types.size());
      formats.reserve(types.size());
      for (size_t column = 0; column < types.size(); ++column) {
        const bool rendered =
          !lstate.rendered.empty() && lstate.rendered[column];
        column_types.push_back(rendered ? duckdb::LogicalType::VARCHAR
                                        : types[column]);
        formats.push_back(FormatFor(ctx.formats, column));
      }
      lstate.serializer.emplace(column_types, formats, lstate.sctx);
      if (ctx.row_encoding != RowEncoding::DataRow) {
        lstate.progress = &ConnectionContext::Get(context.client).Progress();
      }
      lstate.initialized = true;
    }

    if (OverHighWater(ctx)) {
      ctx.BlockSink(input.interrupt_state);
      return duckdb::SinkResultType::BLOCKED;
    }

    auto& out =
      ctx.mode == WireSinkContext::Mode::Direct ? *ctx.send : lstate.buffer;
    if (ctx.paged) {
      // Protocol max_rows: emit up to the row budget on the single Direct sink,
      // then suspend. DuckDB re-delivers this chunk after BLOCKED, so
      // page_offset resumes a partially emitted chunk on the next Execute.
      const auto sent = ctx.rows.load(std::memory_order_relaxed);
      const auto budget = ctx.row_budget.load(std::memory_order_acquire);
      if (sent >= budget) {
        ctx.BlockSink(input.interrupt_state);
        return duckdb::SinkResultType::BLOCKED;
      }
      const duckdb::idx_t start = ctx.page_offset;
      const duckdb::idx_t take =
        std::min<duckdb::idx_t>(chunk.size() - start, budget - sent);
      WriteDataChunk(out, Rendered(context.client, chunk, lstate),
                     *lstate.serializer, lstate.sctx, start, start + take);
      ctx.direct_committed.store(out.TotalCommitted(),
                                 std::memory_order_release);
      ctx.rows.fetch_add(take, std::memory_order_release);
      if (start + take < chunk.size() || sent + take == budget) {
        ctx.page_offset = start + take;
        ctx.BlockSink(input.interrupt_state);
        return duckdb::SinkResultType::BLOCKED;
      }
      ctx.page_offset = 0;
      return duckdb::SinkResultType::NEED_MORE_INPUT;
    }

    auto& rows = Rendered(context.client, chunk, lstate);
    switch (ctx.row_encoding) {
      case RowEncoding::DataRow:
        WriteDataChunk(out, rows, *lstate.serializer, lstate.sctx, 0,
                       rows.size());
        break;
      case RowEncoding::CopyBinary: {
        const bool header = ctx.mode == WireSinkContext::Mode::Direct &&
                            ctx.copy_binary_header && rows.size() > 0;
        WriteCopyChunk<RowEncoding::CopyBinary>(out, rows, *lstate.serializer,
                                                lstate.sctx, header);
        if (header) {
          ctx.copy_binary_header = false;
        }
        break;
      }
      case RowEncoding::CopyText:
        WriteCopyChunk<RowEncoding::CopyText>(out, rows, *lstate.serializer,
                                              lstate.sctx, false);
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
    auto& ctx = *input.global_state.Cast<PgWireCollectorGlobalState>().ctx;
    auto& lstate = input.local_state.Cast<PgWireCollectorLocalState>();
    if (lstate.initialized) {
      Seal(ctx, lstate);
    }
    return duckdb::SinkCombineResultType::FINISHED;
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
                                                 names, std::move(collection),
                                                 duckdb::ClientProperties{});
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

 private:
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
      ctx.PushChain(std::move(chain));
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
    op = &op->Cast<duckdb::PhysicalExecute>().plan;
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

bool FitsDescription(const duckdb::PreparedStatementData& data,
                     const duckdb::StatementSignature& described) {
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

std::unique_ptr<duckdb::PhysicalOperator> MakeWireCollector(
  duckdb::ClientContext& context, duckdb::PreparedStatementData& data) {
  auto ctx = ConnectionContext::Get(context).wire_sink;
  if (!ctx || ctx->discard_rows ||
      data.properties.return_type !=
        duckdb::StatementReturnType::QUERY_RESULT) {
    return duckdb::PhysicalResultCollector::GetResultCollector(context, data);
  }
  ctx->context = context.shared_from_this();
  ctx->engaged = true;
  if (ctx->announce_rowdesc) {
    WriteRowDescription(*ctx->send, context, data.types, data.names,
                        ctx->formats);
  } else if (ctx->described && !FitsDescription(data, *ctx->described)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                    ERR_MSG("cached plan must not change result type"));
  }
  auto& physical_plan = *data.physical_plan;
  auto& root = physical_plan.Root();
  // Parallel (workers encode into a completion-order queue the session splices)
  // only when it pays: the plan actually runs multi-threaded AND its output
  // order is not client-observable. Everything else is Direct (a single sink
  // encoding straight into _send) -- a paged portal, a plan that won't
  // parallelize (single-thread pool or a non-parallel source), or any plan
  // whose order DuckDB preserves: preserve_insertion_order on, or an ORDER BY /
  // TOP N (PreserveInsertionOrder returns true on FIXED_ORDER regardless of the
  // setting). Flipping preserve_insertion_order off then routes plain scans to
  // Parallel with no wire-code change; ORDER BY stays Direct.
  auto& plan = ExecutedPlan(root);
  ctx->mode =
    !ctx->paged && PlanRunsParallel(context, plan) &&
        !duckdb::PhysicalPlanGenerator::PreserveInsertionOrder(context, plan)
      ? WireSinkContext::Mode::Parallel
      : WireSinkContext::Mode::Direct;
  return std::make_unique<PhysicalPgWireCollector>(physical_plan, data, ctx);
}

}  // namespace sdb::network::pg
