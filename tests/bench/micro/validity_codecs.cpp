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

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <duckdb.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/common/memory_mapped_file.hpp>
#include <duckdb/common/types/vector_cache.hpp>
#include <filesystem>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/column_writer.hpp>
#include <iresearch/formats/column/internal/gather_arms.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment_meta.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "test_alloc.hpp"

namespace {

using enum duckdb::CompressionType;

uint64_t Rows() {
  static const uint64_t rows = [] {
    if (const char* e = std::getenv("SDB_BENCH_ROWS")) {
      return static_cast<uint64_t>(std::strtoull(e, nullptr, 10));
    }
    return static_cast<uint64_t>(2'000'000);
  }();
  return rows;
}

constexpr irs::field_id kField = 0;
constexpr std::string_view kSeg = "bench_seg";
constexpr std::string_view kRoot = "memory://bench";

duckdb::DatabaseInstance& CsDb() {
  return irs::DuckDBEngine::Instance().instance();
}

struct Layout {
  const char* name;
  uint32_t nulls_per_million;
  uint32_t run;
};

constexpr Layout kLayouts[] = {
  {"valid", 0, 1},
  {"null0.1", 1'000, 1},
  {"null1", 10'000, 1},
  {"null10", 100'000, 1},
  {"null50", 500'000, 1},
  {"null90", 900'000, 1},
  {"null99.9", 999'000, 1},
  {"runs1x64", 10'000, 64},
  {"runs10x512", 100'000, 512},
};

enum class Arm : uint8_t {
  Auto,
  Plain,
  Roaring,
};

constexpr const char* kArmNames[] = {"auto", "plain", "roaring"};

uint64_t Mix(uint64_t x) {
  x += 0x9E3779B97F4A7C15ULL;
  x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
  x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
  return x ^ (x >> 31);
}

bool IsNull(const Layout& layout, uint64_t row) {
  return Mix(row / layout.run) % 1'000'000 < layout.nulls_per_million;
}

void FillBatch(duckdb::Vector& vec, const Layout& layout, uint64_t base,
               uint64_t take) {
  auto& validity = duckdb::FlatVector::ValidityMutable(vec);
  validity.Reset(STANDARD_VECTOR_SIZE);
  auto* d = duckdb::FlatVector::GetDataMutable<int32_t>(vec);
  for (uint64_t k = 0; k < take; ++k) {
    d[k] = static_cast<int32_t>(base + k);
    if (IsNull(layout, base + k)) {
      validity.SetInvalid(k);
    }
  }
}

void Check(const duckdb::unique_ptr<duckdb::QueryResult>& r) {
  if (r->HasError()) {
    std::fprintf(stderr, "validity_codecs: %s\n", r->GetError().c_str());
    std::abort();
  }
}

void SetArm(Arm arm) {
  duckdb::Connection con{CsDb()};
  Check(con.Query(arm == Arm::Plain
                    ? "SET GLOBAL disabled_compression_methods = 'roaring'"
                    : "RESET GLOBAL disabled_compression_methods"));
  Check(con.Query(arm == Arm::Roaring
                    ? "SET GLOBAL force_compression = 'roaring'"
                    : "RESET GLOBAL force_compression"));
}

const std::filesystem::path& SegRoot() {
  static const std::filesystem::path root = [] {
    if (const char* e = std::getenv("SDB_BENCH_MMAP_DIR")) {
      return std::filesystem::path{e};
    }
    return std::filesystem::temp_directory_path() /
           ("sdb_validity_codecs_" + std::to_string(::getpid()));
  }();
  return root;
}

struct Built {
  uint64_t data_bytes = 0;
  uint64_t validity_bytes = 0;
  uint64_t validity_blocks = 0;
  uint64_t roaring_blocks = 0;
};

const std::vector<duckdb::Vector>& Batches(size_t layout) {
  static std::map<size_t, std::vector<duckdb::Vector>> cache;
  auto& batches = cache[layout];
  if (batches.empty()) {
    for (uint64_t pos = 0; pos < Rows(); pos += STANDARD_VECTOR_SIZE) {
      auto& vec = batches.emplace_back(duckdb::LogicalType::INTEGER,
                                       STANDARD_VECTOR_SIZE);
      FillBatch(vec, kLayouts[layout], pos,
                std::min<uint64_t>(Rows() - pos, STANDARD_VECTOR_SIZE));
    }
  }
  return batches;
}

Built Build(irs::FileTracker& tracker, size_t layout,
            std::optional<irs::SegmentMeta>* meta = nullptr) {
  const auto& batches = Batches(layout);
  irs::ColWriter w{CsDb(), tracker, TestAlloc(), irs::WriteTier::Merge};
  auto& cw = w.OpenColumn(kField, duckdb::LogicalType::INTEGER,
                          {.compression = COMPRESSION_UNCOMPRESSED});
  uint64_t pos = 0;
  for (const auto& vec : batches) {
    const auto take = std::min<uint64_t>(Rows() - pos, STANDARD_VECTOR_SIZE);
    cw.Append(pos, vec, take);
    pos += take;
  }
  w.Commit(Rows());
  const auto reader = w.TakeReader();
  const auto* col = reader->Column(kField);
  Built out;
  for (const auto& block : col->DataBlocks()) {
    out.data_bytes += block.byte_size;
  }
  if (const auto* validity = col->Validity()) {
    for (const auto& block : validity->DataBlocks()) {
      out.validity_bytes += block.byte_size;
      ++out.validity_blocks;
      out.roaring_blocks += block.codec->type == COMPRESSION_ROARING;
    }
  }
  if (meta) {
    auto buffers = irs::DuckAllocator(TestAccount());
    meta->emplace(
      irs::ParseSegmentBody(CsDb(), tracker.Written(0),
                            irs::format_utils::View(irs::WriteSegment(
                              tracker,
                              [&](duckdb::BinarySerializer& out) {
                                irs::WriteSegmentColumns(out, *reader);
                              },
                              TestAlloc(), buffers)),
                            TestAccount()));
  }
  return out;
}

struct Seg {
  std::unique_ptr<irs::SegmentReader> reader;
  const irs::ColumnReader* col = nullptr;
  Built built;
};

const Seg& GetSeg(size_t layout, Arm arm) {
  static std::map<std::pair<size_t, Arm>, std::unique_ptr<Seg>> cache;
  auto& slot = cache[{layout, arm}];
  if (!slot) {
    slot = std::make_unique<Seg>();
    auto& fs = duckdb::FileSystem::GetFileSystem(CsDb());
    const auto root = SegRoot() / (std::string{kLayouts[layout].name} + "_" +
                                   kArmNames[static_cast<size_t>(arm)]);
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root);
    irs::FileTracker tracker{fs, root.string(), kSeg};
    SetArm(arm);
    std::optional<irs::SegmentMeta> meta;
    slot->built = Build(tracker, layout, &meta);
    SetArm(Arm::Auto);
    slot->reader = std::make_unique<irs::SegmentReader>(
      TestAccount(), CsDb(),
      irs::format_utils::OpenInput(fs, root.string(),
                                   irs::FileName(kSeg, irs::kColFile),
                                   tracker.Written(0).Size(irs::kColFile),
                                   duckdb::MappedFileAccess::RANDOM),
      std::move(*meta));
    slot->col = slot->reader->Column(kField);
    if (!slot->col) {
      std::fprintf(stderr, "validity_codecs: column missing\n");
      std::abort();
    }
  }
  return *slot;
}

void Report(benchmark::State& state, const Built& built) {
  state.counters["validity_bytes"] = static_cast<double>(built.validity_bytes);
  state.counters["validity_blocks"] =
    static_cast<double>(built.validity_blocks);
  state.counters["roaring_blocks"] = static_cast<double>(built.roaring_blocks);
}

const std::vector<uint64_t>& EveryRow(uint64_t step) {
  static std::map<uint64_t, std::vector<uint64_t>> cache;
  auto& rows = cache[step];
  if (rows.empty()) {
    for (uint64_t r = 0; r < Rows(); r += step) {
      rows.push_back(r);
    }
  }
  return rows;
}

struct RowSpan {
  const uint64_t* p;
  size_t n;
  size_t size() const noexcept { return n; }
  uint64_t operator[](size_t i) const noexcept { return p[i]; }
};

void Seal(benchmark::State& state, size_t layout, Arm arm) {
  Built built;
  Batches(layout);
  SetArm(arm);
  for (auto _ : state) {
    duckdb::MemoryFileSystem fs;
    irs::FileTracker tracker{fs, kRoot, kSeg};
    built = Build(tracker, layout);
    benchmark::DoNotOptimize(&fs);
  }
  SetArm(Arm::Auto);
  Report(state, built);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(Rows()));
}

void Scan(benchmark::State& state, size_t layout, Arm arm) {
  const auto& seg = GetSeg(layout, arm);
  irs::ReadContext ctx{*seg.reader, TestAlloc()};
  for (auto _ : state) {
    state.PauseTiming();
    auto st = seg.col->InitScan(ctx);
    duckdb::VectorCache cache{duckdb::Allocator::DefaultAllocator(),
                              duckdb::LogicalType::INTEGER,
                              STANDARD_VECTOR_SIZE};
    duckdb::Vector batch{cache};
    state.ResumeTiming();
    for (uint64_t pos = 0; pos < Rows(); pos += STANDARD_VECTOR_SIZE) {
      batch.ResetFromCache(cache);
      seg.col->Scan(st, batch,
                    std::min<uint64_t>(Rows() - pos, STANDARD_VECTOR_SIZE));
      benchmark::DoNotOptimize(batch);
    }
  }
  Report(state, seg.built);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(Rows()));
}

void Gather(benchmark::State& state, size_t layout, Arm arm, uint64_t step) {
  const auto& seg = GetSeg(layout, arm);
  const auto& rows = EveryRow(step);
  irs::ReadContext ctx{*seg.reader, TestAlloc()};
  for (auto _ : state) {
    state.PauseTiming();
    auto st = seg.col->InitScan(ctx);
    duckdb::VectorCache cache{duckdb::Allocator::DefaultAllocator(),
                              duckdb::LogicalType::INTEGER,
                              STANDARD_VECTOR_SIZE};
    duckdb::Vector batch{cache};
    state.ResumeTiming();
    for (size_t i = 0; i < rows.size(); i += STANDARD_VECTOR_SIZE) {
      const RowSpan sub{
        &rows[i], std::min<size_t>(rows.size() - i, STANDARD_VECTOR_SIZE)};
      batch.ResetFromCache(cache);
      irs::column_internal::GatherRows(*seg.col, st, sub, batch, 0);
      benchmark::DoNotOptimize(batch);
    }
  }
  Report(state, seg.built);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(rows.size()));
}

void Point(benchmark::State& state, size_t layout, Arm arm) {
  const auto& seg = GetSeg(layout, arm);
  const auto& rows = EveryRow(37);
  for (auto _ : state) {
    state.PauseTiming();
    irs::ColumnReader::PointReader cursor{*seg.reader, *seg.col, TestAlloc()};
    duckdb::Vector out{duckdb::LogicalType::INTEGER, 1};
    state.ResumeTiming();
    for (const auto r : rows) {
      duckdb::FlatVector::ValidityMutable(out).Reset();
      cursor.FetchRow(r, out, 0);
      benchmark::DoNotOptimize(out);
    }
  }
  Report(state, seg.built);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(rows.size()));
}

void Register() {
  for (size_t layout = 0; layout < std::size(kLayouts); ++layout) {
    for (const auto arm : {Arm::Auto, Arm::Plain, Arm::Roaring}) {
      const std::string suffix = std::string{"/"} + kLayouts[layout].name +
                                 "/" + kArmNames[static_cast<size_t>(arm)];
      benchmark::RegisterBenchmark(("Seal" + suffix).c_str(), Seal, layout, arm)
        ->Unit(benchmark::kMillisecond);
      benchmark::RegisterBenchmark(("Scan" + suffix).c_str(), Scan, layout, arm)
        ->Unit(benchmark::kMillisecond);
      benchmark::RegisterBenchmark(("Gather4" + suffix).c_str(), Gather, layout,
                                   arm, uint64_t{4})
        ->Unit(benchmark::kMillisecond);
      benchmark::RegisterBenchmark(("Gather37" + suffix).c_str(), Gather,
                                   layout, arm, uint64_t{37})
        ->Unit(benchmark::kMillisecond);
      benchmark::RegisterBenchmark(("Point" + suffix).c_str(), Point, layout,
                                   arm)
        ->Unit(benchmark::kMillisecond);
    }
  }
}

}  // namespace

static int Main(int argc, char** argv) {
  irs::DuckDBEngine::Instance().Initialize();
  Register();
  benchmark::Initialize(&argc, argv);
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  if (!std::getenv("SDB_BENCH_MMAP_DIR")) {
    std::error_code ec;
    std::filesystem::remove_all(SegRoot(), ec);
  }
  irs::DuckDBEngine::Instance().Shutdown();
  return 0;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
