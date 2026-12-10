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

#include <benchmark/benchmark.h>
#include <unistd.h>

#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <duckdb.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/common/memory_mapped_file.hpp>
#include <duckdb/common/query_context.hpp>
#include <filesystem>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/column_writer.hpp>
#include <iresearch/formats/column/internal/gather_arms.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/index/segment_meta.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/string.hpp>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "test_alloc.hpp"

namespace {

enum class Shape : uint8_t {
  ListRepeated,
  ListUnique,
  MapRepeated,
  MapUnique,
  StructRepeated,
  MapWide,
  VariantShredded,
  ListLongRepeated,
  ListLongUnique,
  ListIntRepeated,
  ListIntUnique,
};

constexpr size_t kShapes = 11;
constexpr irs::field_id kField = 0;
constexpr std::string_view kSeg = "bench_seg";
constexpr std::string_view kRoot = "memory://bench";

uint64_t Rows() {
  static const uint64_t rows = [] {
    if (const char* e = std::getenv("SDB_BENCH_ROWS")) {
      return static_cast<uint64_t>(std::strtoull(e, nullptr, 10));
    }
    return static_cast<uint64_t>(1'000'000);
  }();
  return rows;
}

duckdb::DatabaseInstance& CsDb() {
  return irs::DuckDBEngine::Instance().instance();
}

std::string ValueSql(Shape shape) {
  switch (shape) {
    case Shape::ListRepeated:
      return "['service.' || (i % 50), 'env.' || (i % 7), 'zone.' || ((i // "
             "11) % 3)]";
    case Shape::ListUnique:
      return "['id.' || i, 'env.' || (i % 7), 'trace.' || ((i * 7919) % "
             "1000003)]";
    case Shape::MapRepeated:
      return "map_from_entries(list_transform(range(8), lambda k: {'key': "
             "'attribute.' || k, 'value': 'v' || ((i // 37) % 300) || '-' || "
             "k}))";
    case Shape::MapUnique:
      return "map_from_entries(list_transform(range(8), lambda k: {'key': "
             "'attribute.' || k, 'value': 'v' || i || '-' || k}))";
    case Shape::StructRepeated:
      return "{'tags': " + ValueSql(Shape::ListRepeated) +
             ", 'attrs': " + ValueSql(Shape::MapRepeated) + "}";
    case Shape::MapWide:
      return "map_from_entries(list_transform(range(4), lambda k: {'key': "
             "'attribute.' || k, 'value': 'v' || ((i * 7919) % 30011) || '-' "
             "|| k}))";
    case Shape::VariantShredded:
      return "{'service': 'service.' || (i % 50), 'latency': i % 1000, "
             "'trace': 'trace.' || i}::VARIANT";
    case Shape::ListLongRepeated:
      return "list_transform(range(64), lambda k: ((i // 37) % 300) * 64 + k)";
    case Shape::ListLongUnique:
      return "list_transform(range(64), lambda k: i * 64 + k)";
    case Shape::ListIntRepeated:
      return "[i % 50, i % 7, (i // 11) % 3]";
    case Shape::ListIntUnique:
      return "[i, i % 7, (i * 7919) % 1000003]";
  }
  return {};
}

std::string EmptySql(Shape shape) {
  if (shape == Shape::StructRepeated) {
    return "{'tags': []::VARCHAR[], 'attrs': map([], [])::MAP(VARCHAR, "
           "VARCHAR)}";
  }
  if (shape == Shape::MapRepeated || shape == Shape::MapUnique ||
      shape == Shape::MapWide) {
    return "map([], [])::MAP(VARCHAR, VARCHAR)";
  }
  if (shape == Shape::VariantShredded) {
    return "('leftover.' || i)::VARIANT";
  }
  if (shape == Shape::ListLongRepeated || shape == Shape::ListLongUnique ||
      shape == Shape::ListIntRepeated || shape == Shape::ListIntUnique) {
    return "[]::BIGINT[]";
  }
  return "[]::VARCHAR[]";
}

struct Data {
  duckdb::LogicalType type;
  std::vector<duckdb::unique_ptr<duckdb::DataChunk>> chunks;
};

const Data& GetData(Shape shape) {
  static std::array<std::unique_ptr<Data>, kShapes> cache;
  auto& slot = cache[static_cast<size_t>(shape)];
  if (slot) {
    return *slot;
  }
  slot = std::make_unique<Data>();
  duckdb::Connection con{CsDb()};
  if (shape == Shape::VariantShredded) {
    con.Query("SET variant_minimum_shredding_size = 0");
  }
  auto result =
    con.Query("SELECT CASE WHEN i % 20 = 0 THEN NULL WHEN i % 13 = 0 THEN " +
              EmptySql(shape) + " ELSE " + ValueSql(shape) +
              " END FROM range(" + std::to_string(Rows()) + ") t(i)");
  if (result->HasError()) {
    std::fprintf(stderr, "data query failed: %s\n", result->GetError().c_str());
    std::abort();
  }
  slot->type = result->GetTypes()[0];
  while (auto chunk = result->Fetch()) {
    if (chunk->size() == 0) {
      continue;
    }
    slot->chunks.emplace_back(std::move(chunk));
  }
  return *slot;
}

void Write(irs::FileTracker& tracker, const Data& data, uint64_t gap = 0,
           std::optional<irs::SegmentMeta>* meta = nullptr) {
  irs::ColWriter w{CsDb(), tracker, TestAlloc(), irs::WriteTier::Merge};
  auto& cw = w.OpenColumn(kField, data.type);
  uint64_t row = 0;
  for (size_t i = 0; i < data.chunks.size(); ++i) {
    const auto& chunk = data.chunks[i];
    if (gap == 0) {
      cw.Append(chunk->data[0], chunk->size());
    } else {
      if (i % 3 == 0) {
        row += gap;
      }
      cw.Append(row, chunk->data[0], chunk->size());
    }
    row += chunk->size();
  }
  w.Commit(row);
  if (meta) {
    const auto reader = w.TakeReader();
    auto buffers = irs::DuckAllocator(TestAlloc());
    meta->emplace(
      irs::ParseSegmentBody(CsDb(), tracker.Written(0),
                            irs::format_utils::View(irs::WriteSegment(
                              tracker,
                              [&](duckdb::BinarySerializer& out) {
                                irs::WriteSegmentColumns(out, *reader);
                              },
                              TestAlloc(), buffers)),
                            TestAlloc()));
  }
}

const std::filesystem::path& SegRoot() {
  static const std::filesystem::path root =
    std::filesystem::temp_directory_path() /
    ("sdb_nested_columns_" + std::to_string(::getpid()));
  return root;
}

std::filesystem::path SegPath(Shape shape) {
  auto path = SegRoot() / ("shape" + std::to_string(static_cast<int>(shape)));
  std::filesystem::remove_all(path);
  std::filesystem::create_directories(path);
  return path;
}

struct Seg {
  explicit Seg(Shape shape) : root{SegPath(shape).string()} {}

  std::string root;
  std::unique_ptr<irs::SegmentReader> reader;
  const irs::ColumnReader* col = nullptr;
};

void HashBlocks(const irs::ColumnReader& col, irs::bytes_view file,
                uint64_t& hash) {
  const auto mix = [&](uint64_t byte) {
    hash = (hash ^ byte) * 0x100000001b3ULL;
  };
  for (const auto& block : col.DataBlocks()) {
    mix(static_cast<uint64_t>(block.codec->type));
    mix(block.tuple_count);
    for (uint64_t i = 0; i < block.byte_size; ++i) {
      mix(file[block.file_offset + i]);
    }
  }
  col.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    HashBlocks(sub.column, file, hash);
  });
}

void PrintHash(Shape shape, const Seg& seg) {
  if (!std::getenv("SDB_BENCH_HASH")) {
    return;
  }
  const auto file = irs::ReadWhole<irs::bstring>(
    duckdb::QueryContext{}, duckdb::FileSystem::GetFileSystem(CsDb()),
    duckdb::FileSystem::JoinPath(seg.root, irs::FileName(kSeg, irs::kColFile)));
  uint64_t hash = 0xcbf29ce484222325ULL;
  HashBlocks(*seg.col, file, hash);
  std::fprintf(stderr, "hash shape%d %016llx\n", static_cast<int>(shape),
               static_cast<unsigned long long>(hash));
}

void PrintSegmentInfo(const Seg& seg, const irs::ColumnReader& col,
                      const std::string& path) {
  std::map<std::string, uint64_t> rows;
  std::map<std::string, uint64_t> bytes;
  irs::ReadContext ctx{*seg.reader, TestAlloc()};
  irs::BlockWindow window{};
  uint64_t row = 0;
  for (const auto& block : col.DataBlocks()) {
    std::string key{duckdb::CompressionTypeToString(block.codec->type)};
    if (block.codec->decompression.get_segment_info && block.byte_size != 0) {
      window = col.Locate(row, window);
      auto segment = col.OpenSegment(window.block, ctx);
      auto info = block.codec->decompression.get_segment_info(*segment);
      for (const auto* name :
           {"transform", "leaf", "stored", "shuffled", "codec", "shape",
            "dictionary", "codes_transform"}) {
        if (info.contains(name)) {
          key += std::string{" "} + name + "=" + info[name];
        }
      }
    }
    rows[key] += block.tuple_count;
    bytes[key] += block.byte_size;
    row += block.tuple_count;
  }
  for (const auto& [key, count] : rows) {
    std::fprintf(stderr, "seginfo %s %s %s rows %llu bytes %llu\n",
                 path.c_str(), col.Type().ToString().c_str(), key.c_str(),
                 static_cast<unsigned long long>(count),
                 static_cast<unsigned long long>(bytes[key]));
  }
  col.VisitSubColumns([&](const irs::ColumnReader::SubColumn& sub) {
    PrintSegmentInfo(seg, sub.column, path + "/" + std::to_string(sub.index));
  });
}

const Seg& GetSeg(Shape shape) {
  static std::array<std::unique_ptr<Seg>, kShapes> cache;
  auto& slot = cache[static_cast<size_t>(shape)];
  if (slot) {
    return *slot;
  }
  slot = std::make_unique<Seg>(shape);
  auto& fs = duckdb::FileSystem::GetFileSystem(CsDb());
  irs::FileTracker tracker{fs, slot->root, kSeg};
  std::optional<irs::SegmentMeta> meta;
  Write(tracker, GetData(shape), 0, &meta);
  slot->reader = std::make_unique<irs::SegmentReader>(
    TestAlloc(), CsDb(),
    irs::format_utils::OpenInput(
      fs, slot->root, irs::FileName(kSeg, irs::kColFile),
      tracker.Written(0).Size(irs::kColFile), duckdb::MappedFileAccess::RANDOM),
    std::move(*meta));
  slot->col = slot->reader->Column(kField);
  if (slot->col == nullptr) {
    std::fprintf(stderr, "column missing\n");
    std::abort();
  }
  PrintHash(shape, *slot);
  if (std::getenv("SDB_BENCH_SEGINFO")) {
    PrintSegmentInfo(*slot, *slot->col,
                     "shape" + std::to_string(static_cast<int>(shape)));
  }
  return *slot;
}

const std::vector<uint64_t>& ScatteredRows() {
  static const std::vector<uint64_t> v = [] {
    std::vector<uint64_t> out;
    for (uint64_t r = 0; r < Rows(); r += 37) {
      out.emplace_back(r);
    }
    return out;
  }();
  return v;
}

struct RowSpan {
  const uint64_t* p;
  size_t n;
  size_t size() const noexcept { return n; }
  uint64_t operator[](size_t i) const noexcept { return p[i]; }
};

void WriteSealGap(benchmark::State& state, Shape shape, uint64_t gap) {
  const auto& data = GetData(shape);
  uint64_t bytes = 0;
  for (auto _ : state) {
    duckdb::MemoryFileSystem fs;
    irs::FileTracker tracker{fs, kRoot, kSeg};
    Write(tracker, data, gap);
    bytes = tracker.Bytes();
    benchmark::DoNotOptimize(&fs);
  }
  state.counters["bytes"] = static_cast<double>(bytes);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(Rows()));
}

void WriteSeal(benchmark::State& state, Shape shape) {
  WriteSealGap(state, shape, 0);
}

void WriteSealSparse(benchmark::State& state, Shape shape) {
  WriteSealGap(state, shape, 1500);
}

void FullScan(benchmark::State& state, Shape shape) {
  const auto& seg = GetSeg(shape);
  const auto rows = seg.col->RowCount();
  irs::ReadContext ctx{*seg.reader, TestAlloc()};
  for (auto _ : state) {
    auto st = seg.col->InitScan(ctx);
    uint64_t pos = 0;
    while (pos < rows) {
      duckdb::Vector batch{seg.col->Type(), STANDARD_VECTOR_SIZE};
      const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
      seg.col->Scan(st, batch, take);
      benchmark::DoNotOptimize(batch);
      pos += take;
    }
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(rows));
}

void Rewrite(benchmark::State& state, Shape shape) {
  const auto& seg = GetSeg(shape);
  const auto rows = seg.col->RowCount();
  irs::ReadContext ctx{*seg.reader, TestAlloc()};
  uint64_t bytes = 0;
  for (auto _ : state) {
    duckdb::MemoryFileSystem fs;
    irs::FileTracker tracker{fs, kRoot, kSeg};
    irs::ColWriter w{CsDb(), tracker, TestAlloc(), irs::WriteTier::Merge};
    auto& cw = w.OpenColumn(kField, seg.col->Type());
    auto st = seg.col->InitScan(ctx);
    uint64_t pos = 0;
    while (pos < rows) {
      duckdb::Vector batch{seg.col->Type(), STANDARD_VECTOR_SIZE};
      const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
      seg.col->Scan(st, batch, take);
      cw.Append(batch, take);
      pos += take;
    }
    w.Commit(rows);
    bytes = tracker.Bytes();
    benchmark::DoNotOptimize(&fs);
  }
  state.counters["bytes"] = static_cast<double>(bytes);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(rows));
}

void SparseGather(benchmark::State& state, Shape shape) {
  const auto& seg = GetSeg(shape);
  const auto& rows = ScatteredRows();
  irs::ReadContext ctx{*seg.reader, TestAlloc()};
  for (auto _ : state) {
    auto st = seg.col->InitScan(ctx);
    size_t i = 0;
    while (i < rows.size()) {
      duckdb::Vector batch{seg.col->Type(), STANDARD_VECTOR_SIZE};
      const auto take = std::min<size_t>(rows.size() - i, STANDARD_VECTOR_SIZE);
      irs::column_internal::GatherRows(*seg.col, st, RowSpan{&rows[i], take},
                                       batch, 0);
      benchmark::DoNotOptimize(batch);
      i += take;
    }
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(rows.size()));
}

void DenseGather(benchmark::State& state, Shape shape) {
  const auto& seg = GetSeg(shape);
  std::vector<uint64_t> rows;
  for (uint64_t r = 0; r < Rows(); r += 3) {
    rows.emplace_back(r);
  }
  irs::ReadContext ctx{*seg.reader, TestAlloc()};
  for (auto _ : state) {
    auto st = seg.col->InitScan(ctx);
    size_t i = 0;
    while (i < rows.size()) {
      const auto window = rows[i] / STANDARD_VECTOR_SIZE;
      size_t take = 0;
      while (i + take < rows.size() &&
             rows[i + take] / STANDARD_VECTOR_SIZE == window) {
        ++take;
      }
      duckdb::Vector batch{seg.col->Type(), STANDARD_VECTOR_SIZE};
      irs::column_internal::GatherRows(*seg.col, st, RowSpan{&rows[i], take},
                                       batch, 0, true);
      benchmark::DoNotOptimize(batch);
      i += take;
    }
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(rows.size()));
}

void PointGather(benchmark::State& state, Shape shape) {
  constexpr size_t kPointRows = 8;
  const auto& seg = GetSeg(shape);
  const auto& rows = ScatteredRows();
  irs::ReadContext ctx{*seg.reader, TestAlloc()};
  duckdb::VectorCache cache{duckdb::Allocator::DefaultAllocator(),
                            seg.col->Type(), STANDARD_VECTOR_SIZE};
  duckdb::Vector batch{cache};
  for (auto _ : state) {
    auto st = seg.col->InitScan(ctx);
    for (size_t i = 0; i < rows.size(); i += kPointRows) {
      batch.ResetFromCache(cache);
      irs::column_internal::GatherRows(
        *seg.col, st, RowSpan{&rows[i], std::min(rows.size() - i, kPointRows)},
        batch, 0);
      benchmark::DoNotOptimize(batch);
    }
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(rows.size()));
}

}  // namespace

#define NESTED_CASES(fn)                                             \
  BENCHMARK_CAPTURE(fn, list_repeated, Shape::ListRepeated)          \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime();                                                 \
  BENCHMARK_CAPTURE(fn, list_unique, Shape::ListUnique)              \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime();                                                 \
  BENCHMARK_CAPTURE(fn, map_repeated, Shape::MapRepeated)            \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime();                                                 \
  BENCHMARK_CAPTURE(fn, map_unique, Shape::MapUnique)                \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime();                                                 \
  BENCHMARK_CAPTURE(fn, struct_repeated, Shape::StructRepeated)      \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime();                                                 \
  BENCHMARK_CAPTURE(fn, map_wide, Shape::MapWide)                    \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime();                                                 \
  BENCHMARK_CAPTURE(fn, variant_shredded, Shape::VariantShredded)    \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime();                                                 \
  BENCHMARK_CAPTURE(fn, list_long_repeated, Shape::ListLongRepeated) \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime();                                                 \
  BENCHMARK_CAPTURE(fn, list_long_unique, Shape::ListLongUnique)     \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime();                                                 \
  BENCHMARK_CAPTURE(fn, list_int_repeated, Shape::ListIntRepeated)   \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime();                                                 \
  BENCHMARK_CAPTURE(fn, list_int_unique, Shape::ListIntUnique)       \
    ->Unit(benchmark::kMillisecond)                                  \
    ->UseRealTime()

NESTED_CASES(WriteSeal);
NESTED_CASES(WriteSealSparse);
NESTED_CASES(Rewrite);
NESTED_CASES(FullScan);
NESTED_CASES(SparseGather);
NESTED_CASES(DenseGather);
NESTED_CASES(PointGather);

static int Main(int argc, char** argv) {
  irs::DuckDBEngine::Instance().Initialize();
  benchmark::Initialize(&argc, argv);
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  std::error_code ec;
  std::filesystem::remove_all(SegRoot(), ec);
  irs::DuckDBEngine::Instance().Shutdown();
  return 0;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
