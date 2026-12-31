// The engine's own tables behind the interface: nothing of them is copied, everything is the class that a statement runs.
//   ours   RadixPartitionedHashTable, the operator's table with all its rules for threads, partitions, resting lookups and the merge
//   single GroupedAggregateHashTable by itself, one growing table, as one thread fills it (one thread only)
#include "lab.hpp"

#include <algorithm>

#include "iresearch/io/buffer/block_allocator.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/aggregate/radix_partitioned_hashtable.hpp"
#include "server/execution/collection/row_operations.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"
#include "server/execution/context.hpp"
#include "server/execution/operator_states.hpp"
#include "server/execution/thread_context.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/session/connection.hpp"
#include "server/session/result/query_result.hpp"

namespace lab {
namespace {

namespace dk = duckdb;

dk::LogicalType TypeOf(KeyType t) {
  switch (t) {
    case KeyType::kInt32: return dk::LogicalType::INTEGER;
    case KeyType::kInt64: return dk::LogicalType::BIGINT;
    case KeyType::kDouble: return dk::LogicalType::DOUBLE;
    case KeyType::kText: return dk::LogicalType::VARCHAR;
  }
  __builtin_unreachable();
}

// Vectors that point to the lab's memory, one set per thread
struct Vectors {
  Vectors(const Setup& s) {
    std::vector<dk::LogicalType> k, p; for (auto t : s.keys) k.push_back(TypeOf(t));
    for (const auto& a : s.aggregates) if (a.kind != AggregateKind::kCountRows) p.push_back(dk::LogicalType::BIGINT);
    keys.InitializeEmpty(k); if (!p.empty()) payload.InitializeEmpty(p);
    for (const auto& t : k) key_vectors.emplace_back(t);
    for (const auto& t : p) payload_vectors.emplace_back(t);
  }
  static void Point(dk::Vector& v, const void* values, const uint64_t* valid, size_t rows) {
    dk::FlatVector::SetData(v, dk::data_ptr_cast(const_cast<void*>(values)), dk::count_t(rows));
    dk::ValidityMask mask; if (valid) mask.Initialize(reinterpret_cast<dk::validity_t*>(const_cast<uint64_t*>(valid)), kChunkRows);
    dk::FlatVector::SetValidity(v, mask);
  }
  void PointKeys(std::span<const KeyColumn> k, size_t rows) {
    for (size_t i = 0; i < k.size(); i++) { Point(key_vectors[i], k[i].values, k[i].valid, rows); keys.data[i].Reference(key_vectors[i]); }
    keys.SetChildCardinality(rows);
  }
  void PointPayload(std::span<const Input> in, size_t rows) {
    size_t at = 0; for (const auto& i : in) if (i.values) { Point(payload_vectors[at], i.values, i.valid, rows); payload.data[at].Reference(payload_vectors[at]); at++; }
    payload.SetChildCardinality(rows);
  }
  dk::DataChunk keys, payload; std::vector<dk::Vector> key_vectors, payload_vectors;
};

dk::Connection& Session() { static dk::Connection con; return con; }

struct Bound {
  explicit Bound(const Setup& s) : context(*Session().context) {
    std::vector<std::unique_ptr<dk::Expression>> groups, aggregates; dk::FunctionBinder binder{context};
    for (size_t i = 0; i < s.keys.size(); i++) { groups.push_back(std::make_unique<dk::BoundReferenceExpression>(TypeOf(s.keys[i]), i)); set.insert(dk::ProjectionIndex(i)); }
    size_t input = 0;
    Session().BeginTransaction();
    for (const auto& a : s.aggregates) {
      std::vector<std::unique_ptr<dk::Expression>> children; const bool counts = a.kind == AggregateKind::kCountRows; std::vector<dk::LogicalType> types;
      if (!counts) { children.push_back(std::make_unique<dk::BoundReferenceExpression>(dk::LogicalType::BIGINT, input++)); types.push_back(dk::LogicalType::BIGINT); }
      aggregates.push_back(binder.BindAggregateFunction(dk::GetBuiltinAggregateFunction(context, counts ? "count_star" : "sum_no_overflow", types), std::move(children)));
      filter.push_back(filter.size());
    }
    Session().Commit();
    data.InitializeGroupby(std::move(groups), std::move(aggregates), {});
    validity = s.keys_have_nulls ? dk::TupleDataValidityType::CAN_HAVE_NULL_VALUES : dk::TupleDataValidityType::CANNOT_HAVE_NULL_VALUES;
  }
  dk::ClientContext& context; dk::GroupedAggregateData data; dk::GroupingSet set; std::vector<dk::idx_t> filter; dk::TupleDataValidityType validity;
};

int64_t LowHalf(const dk::Vector& v, size_t row) { return static_cast<int64_t>(dk::FlatVector::GetData<dk::hugeint_t>(v)[row].lower); }

// a finished chunk: groups, then the values of the aggregates
struct Finished {
  void Give(const Setup& s, dk::DataChunk& chunk, Result& result) {
    const size_t n = chunk.size(); std::vector<KeyColumn> keys; const int64_t* values[8];
    for (size_t k = 0; k < s.keys.size(); k++) {
      auto& v = chunk.data[k]; v.Flatten(); const auto& mask = dk::FlatVector::Validity(v);
      keys.push_back({s.keys[k], dk::FlatVector::GetData(v), mask.CannotHaveNull() ? nullptr : reinterpret_cast<const uint64_t*>(mask.GetData())});
    }
    for (size_t a = 0; a < s.aggregates.size(); a++) {
      auto& v = chunk.data[s.keys.size() + a];
      if (s.aggregates[a].kind == AggregateKind::kCountRows) values[a] = dk::FlatVector::GetData<int64_t>(v);
      else { auto& to = sums[a]; for (size_t i = 0; i < n; i++) to[i] = LowHalf(v, i); values[a] = to; }
    }
    result.TakeValues(n, keys, {values, s.aggregates.size()});
  }
  int64_t sums[8][kChunkRows];
};

std::vector<dk::LogicalType> ResultTypes(const Setup& s, const dk::GroupedAggregateData& d) {
  std::vector<dk::LogicalType> t; for (auto k : s.keys) t.push_back(TypeOf(k)); for (const auto& a : d.aggregate_return_types) t.push_back(a); return t;
}

size_t UsedMemory() { return dk::BufferManager::GetBufferManager(*Session().context).GetUsedMemory(); }

class Ours final : public GroupBy, public DrivesItself {
 public:
  explicit Ours(const Setup& s) : setup_(s), before_(UsedMemory()), bound_(s), table_(bound_.set, bound_.data, bound_.validity) {
    sink_ = table_.GetGlobalSinkState(bound_.context, dk::AggregateInput{.rows = 0, .tables = s.threads, .knows_rows = false});
  }
  struct Mine final : Worker {
    explicit Mine(Ours& o) : all(o), vectors(o.setup_), thread(o.bound_.context), context(o.bound_.context, thread, nullptr), local(o.table_.GetLocalSinkState(context)) {}
    void Add(const Chunk& c) override {
      vectors.PointKeys(c.keys, c.rows); vectors.PointPayload(c.inputs, c.rows); dk::OperatorSinkInput input{*all.sink_, *local, interrupt};
      all.table_.Sink(context, vectors.keys, input, vectors.payload, all.bound_.filter);
    }
    void Finish() override { all.table_.Combine(context, *all.sink_, *local); }
    Ours& all; Vectors vectors; dk::ThreadContext thread; dk::ExecutionContext context; std::unique_ptr<dk::LocalSinkState> local; dk::InterruptState interrupt;
  };
  bool WantsHashes() const override { return false; }  // it hashes by itself, inside Sink
  std::unique_ptr<Worker> NewWorker() override { return std::make_unique<Mine>(*this); }
  size_t PartitionCount() override { return 0; }
  void Merge(size_t) override {}
  void Read(size_t, Sink&) override {}
  void SecondPhase(Result& result) override {
    std::call_once(once_, [&] { table_.Finalize(bound_.context, *sink_); source_ = table_.GetGlobalSourceState(bound_.context); });
    dk::ThreadContext thread(bound_.context); dk::ExecutionContext context(bound_.context, thread, nullptr); auto local = table_.GetLocalSourceState(context); dk::InterruptState interrupt;
    dk::DataChunk chunk; chunk.Initialize(dk::Allocator::DefaultAllocator(), ResultTypes(setup_, bound_.data)); auto finished = std::make_unique<Finished>();
    while (true) {
      chunk.Reset(); dk::OperatorSourceInput input{*source_, *local, interrupt}; const auto got = table_.GetData(context, chunk, *sink_, input);
      if (chunk.size() != 0) finished->Give(setup_, chunk, result);
      if (got == dk::SourceResultType::FINISHED) break;
      if (got == dk::SourceResultType::BLOCKED) std::this_thread::yield();
    }
  }
  size_t Bytes() const override { const size_t now = UsedMemory(); return now > before_ ? now - before_ : 0; }

 private:
  const Setup setup_; const size_t before_; Bound bound_; dk::RadixPartitionedHashTable table_; std::unique_ptr<dk::GlobalSinkState> sink_; std::unique_ptr<dk::GlobalSourceState> source_; std::once_flag once_;
};

class Single final : public GroupBy {
 public:
  explicit Single(const Setup& s) : setup_(s), before_(UsedMemory()), bound_(s) {
    std::vector<dk::LogicalType> k; for (auto t : s.keys) k.push_back(TypeOf(t));
    table_ = std::make_unique<dk::GroupedAggregateHashTable>(bound_.context, dk::BufferAllocator::Get(bound_.context), k, bound_.data.payload_types, bound_.data.bindings, dk::GroupedAggregateHashTable::InitialCapacity(), 0, bound_.validity);
  }
  struct Mine final : Worker {
    explicit Mine(Single& s) : all(s), vectors(s.setup_) {}
    void Add(const Chunk& c) override { vectors.PointKeys(c.keys, c.rows); vectors.PointPayload(c.inputs, c.rows); all.table_->AddChunk(vectors.keys, vectors.payload, all.bound_.filter); }
    void Finish() override {}
    Single& all; Vectors vectors;
  };
  bool WantsHashes() const override { return false; }
  std::unique_ptr<Worker> NewWorker() override { if (setup_.threads != 1) { std::fprintf(stderr, "lab: single is for one thread\n"); std::exit(1); } return std::make_unique<Mine>(*this); }
  size_t PartitionCount() override { return 1; }
  void Merge(size_t) override {}
  void Read(size_t, Sink& sink) override {
    auto data = table_->AcquirePartitionedData(); const auto& layout = data->GetLayout(); dk::ArenaAllocator arena(dk::BufferAllocator::Get(bound_.context)); dk::RowOperationsState row_state(arena);
    std::vector<dk::column_t> columns; for (size_t i = 0; i < setup_.keys.size(); i++) columns.push_back(i);
    dk::DataChunk chunk; chunk.Initialize(dk::Allocator::DefaultAllocator(), ResultTypes(setup_, bound_.data)); auto finished = std::make_unique<Finished>();
    for (auto& part : data->GetPartitions()) {
      dk::TupleDataScanState state; part->InitializeScan(state, columns, dk::TupleDataPinProperties::DESTROY_AFTER_DONE); dk::DataChunk keys; part->InitializeScanChunk(state, keys);
      while (part->Scan(state, keys)) {
        chunk.Reset(); const auto n = keys.size(); for (size_t k = 0; k < setup_.keys.size(); k++) chunk.data[k].Reference(keys.data[k]);
        if (!setup_.aggregates.empty()) dk::RowOperations::FinalizeStates(row_state, layout, state.chunk_state.row_locations, chunk, setup_.keys.size());
        chunk.SetChildCardinality(n); finished->Give(setup_, chunk, static_cast<Result&>(sink));
      }
    }
  }
  size_t Bytes() const override { const size_t now = UsedMemory(); return now > before_ ? now - before_ : 0; }

 private:
  const Setup setup_; const size_t before_; Bound bound_; std::unique_ptr<dk::GroupedAggregateHashTable> table_;
};

LAB_TABLE(ours, [](const Setup& s) -> std::unique_ptr<GroupBy> { Session().Query("SET threads = " + std::to_string(s.threads)); return std::make_unique<Ours>(s); })
LAB_TABLE(single, [](const Setup& s) -> std::unique_ptr<GroupBy> { return std::make_unique<Single>(s); })

}  // namespace

void HashChunk(std::span<const KeyColumn> keys, size_t rows, uint64_t* hashes) {
  thread_local std::unique_ptr<Vectors> vectors; thread_local std::vector<KeyType> of; thread_local std::unique_ptr<dk::Vector> out;
  std::vector<KeyType> now; for (const auto& k : keys) now.push_back(k.type);
  if (!vectors || of != now) { vectors = std::make_unique<Vectors>(Setup{now, true, {}, 1, 0, 0}); of = now; out = std::make_unique<dk::Vector>(dk::LogicalType::HASH); }
  vectors->PointKeys(keys, rows); dk::FlatVector::SetData(*out, dk::data_ptr_cast(hashes), dk::count_t(rows)); vectors->keys.Hash(*out);
}

void GiveMemoryBack() { dk::BlockAllocator::Get().FlushAll(); }

// columns of ClickBench from its Parquet files: <dir>/<name>.i32, .i64, or .len and .txt. One thread and one statement for all of them, so that a row is the same row in every column and stands where it stands in the files
void MakeColumns(const std::string& dir, const std::vector<std::string>& files) {
  struct Of { const char *name, *type; size_t width; FILE *values, *bytes; } columns[] = {{"UserID", "BIGINT", 8}, {"RegionID", "INTEGER", 4}, {"ClientIP", "INTEGER", 4}, {"WatchID", "BIGINT", 8}, {"SearchPhrase", "VARCHAR", 0}, {"URL", "VARCHAR", 0}};
  const auto create = [&](const Of& c, const char* end) { const std::string path = dir + "/" + c.name + end; FILE* f = fopen(path.c_str(), "w"); if (!f) { std::fprintf(stderr, "lab: can't write %s\n", path.c_str()); std::exit(1); } return f; };
  std::string sql; for (auto& c : columns) { sql += (sql.empty() ? "SELECT " : ", ") + std::string(c.name) + "::" + c.type; c.values = create(c, c.width == 8 ? ".i64" : c.width == 4 ? ".i32" : ".len"); c.bytes = c.width ? nullptr : create(c, ".txt"); }
  sql += " FROM read_parquet(["; for (const auto& f : files) sql += (&f == files.data() ? "'" : ", '") + f + "'"; sql += "], binary_as_string=true)";
  Session().Query("SET threads = 1"); auto result = Session().Query(sql); if (result->HasError()) { std::fprintf(stderr, "lab: %s\n", result->GetError().c_str()); std::exit(1); }
  size_t rows = 0;
  while (auto chunk = result->Fetch()) {
    const size_t n = chunk->size(); if (!n) break; rows += n;
    for (size_t i = 0; i < std::size(columns); i++) {
      const auto& c = columns[i]; const auto& v = chunk->data[i]; if (c.width) { fwrite(dk::FlatVector::GetData(v), c.width, n, c.values); continue; }
      const auto* t = dk::FlatVector::GetData<dk::string_t>(v); for (size_t r = 0; r < n; r++) { const uint32_t size = t[r].GetSize(); fwrite(&size, 4, 1, c.values); fwrite(t[r].GetData(), 1, size, c.bytes); }
    }
  }
  for (const auto& c : columns) { fclose(c.values); if (c.bytes) fclose(c.bytes); }
  std::printf("columns of %zu rows\n", rows);
}

}  // namespace lab
