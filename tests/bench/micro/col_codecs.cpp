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
#include <cstring>
#include <duckdb.hpp>
#include <duckdb/common/file_system.hpp>
#include <duckdb/common/memory_file_system.hpp>
#include <duckdb/common/memory_mapped_file.hpp>
#include <duckdb/common/types/vector_cache.hpp>
#include <filesystem>
#include <iresearch/formats/column/codecs/text/fsst.hpp>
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
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "test_alloc.hpp"

namespace {

using enum duckdb::CompressionType;

enum class Corpus {
  Dict,
  Text,
  Random,
};

uint64_t Rows() {
  static const uint64_t rows = [] {
    if (const char* e = std::getenv("SDB_BENCH_ROWS")) {
      return static_cast<uint64_t>(std::strtoull(e, nullptr, 10));
    }
    return static_cast<uint64_t>(2'000'000);
  }();
  return rows;
}

uint32_t SegmentTarget() {
  static const uint32_t target = [] {
    if (const char* e = std::getenv("SDB_BENCH_SEGMENT_TARGET")) {
      return static_cast<uint32_t>(std::strtoul(e, nullptr, 10));
    }
    return irs::ColCodecParams{}.segment_target;
  }();
  return target;
}

constexpr irs::field_id kField = 0;
constexpr std::string_view kSeg = "bench_seg";
constexpr std::string_view kRoot = "memory://bench";

duckdb::DatabaseInstance& CsDb() {
  return irs::DuckDBEngine::Instance().instance();
}

struct Arm {
  const char* name;
  duckdb::CompressionType codec;
  uint8_t level;
};

constexpr Arm kArms[] = {
  {"dict_fsst", COMPRESSION_DICT_FSST, 0},
  {"dict_lz4", COMPRESSION_DICT_LZ4, 0},
  {"dict_zstd1", COMPRESSION_DICT_ZSTD, 1},
  {"dict_zstd3", COMPRESSION_DICT_ZSTD, 3},
  {"lz4", COMPRESSION_LZ4, 0},
  {"fsst", COMPRESSION_FSST, 0},
  {"auto", COMPRESSION_AUTO, 0},
  {"zstd1", COMPRESSION_ZSTD, 1},
  {"zstd3", COMPRESSION_ZSTD, 3},
  {"uncompressed", COMPRESSION_UNCOMPRESSED, 0},
};

std::string Value(Corpus corpus, uint64_t g) {
  if (corpus == Corpus::Dict) {
    return "https://example.org/section/" + std::to_string(g % 5000) +
           "/page?id=" + std::to_string(g % 97);
  }
  if (corpus == Corpus::Random) {
    static constexpr std::string_view kAlphabet =
      "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 -_/";
    std::mt19937_64 rng{g * 0x9E3779B97F4A7C15ULL + 1};
    std::string s(1400 + g % 300, ' ');
    for (auto& c : s) {
      c = kAlphabet[rng() % kAlphabet.size()];
    }
    return s;
  }
  std::string s;
  s.reserve(160);
  for (int k = 0; k < 6; ++k) {
    s += "event " + std::to_string((g * 7919 + k * 104729) % 1000003) +
         " host-" + std::to_string(g % 1024) + " status ok; ";
  }
  return s;
}

void FillBatch(duckdb::Vector& vec, Corpus corpus, uint64_t base,
               uint64_t take) {
  duckdb::FlatVector::ValidityMutable(vec).Reset(STANDARD_VECTOR_SIZE);
  auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
  for (uint64_t k = 0; k < take; ++k) {
    d[k] = duckdb::StringVector::AddString(vec, Value(corpus, base + k));
  }
}

const std::filesystem::path& SegRoot() {
  static const std::filesystem::path root = [] {
    if (const char* e = std::getenv("SDB_BENCH_MMAP_DIR")) {
      return std::filesystem::path{e};
    }
    return std::filesystem::temp_directory_path() /
           ("sdb_col_codecs_" + std::to_string(::getpid()));
  }();
  return root;
}

std::string MakeSegDirectory(Corpus corpus, size_t arm) {
  const auto path =
    SegRoot() / ("col_codecs_" + std::to_string(static_cast<int>(corpus)) +
                 "_" + std::to_string(arm));
  std::filesystem::remove_all(path);
  std::filesystem::create_directories(path);
  return path.string();
}

struct Seg {
  std::unique_ptr<irs::SegmentReader> reader;
  const irs::ColumnReader* col = nullptr;
  uint64_t rows = 0;
  uint64_t bytes = 0;
};

uint64_t Build(irs::FileTracker& tracker, Corpus corpus, const Arm& arm,
               uint64_t rows, std::optional<irs::SegmentMeta>* meta = nullptr) {
  irs::ColWriter w{CsDb(), tracker, TestAlloc(), irs::WriteTier::Merge};
  auto& cw = w.OpenColumn(
    kField, duckdb::LogicalType::VARCHAR,
    {.compression = arm.codec,
     .codec_params = irs::ColCodecParams{.compression_level = arm.level,
                                         .segment_target = SegmentTarget()}});
  uint64_t pos = 0;
  while (pos < rows) {
    const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
    duckdb::Vector vec{duckdb::LogicalType::VARCHAR, STANDARD_VECTOR_SIZE,
                       duckdb::VectorDataInitialization::UNINITIALIZED};
    FillBatch(vec, corpus, pos, take);
    cw.Append(pos, vec, take);
    pos += take;
  }
  w.Commit(rows);
  const auto reader = w.TakeReader();
  uint64_t bytes = 0;
  for (const auto& block : reader->Column(kField)->DataBlocks()) {
    bytes += block.byte_size;
  }
  if (meta) {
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
  return bytes;
}

const Seg& GetSeg(Corpus corpus, size_t arm) {
  static std::map<std::pair<int, size_t>, std::unique_ptr<Seg>> cache;
  auto& slot = cache[{static_cast<int>(corpus), arm}];
  if (!slot) {
    slot = std::make_unique<Seg>();
    slot->rows = Rows();
    auto& fs = duckdb::FileSystem::GetFileSystem(CsDb());
    const auto root = MakeSegDirectory(corpus, arm);
    irs::FileTracker tracker{fs, root, kSeg};
    std::optional<irs::SegmentMeta> meta;
    slot->bytes = Build(tracker, corpus, kArms[arm], slot->rows, &meta);
    slot->reader = std::make_unique<irs::SegmentReader>(
      TestAlloc(), CsDb(),
      irs::format_utils::OpenInput(fs, root, irs::FileName(kSeg, irs::kColFile),
                                   tracker.Written(0).Size(irs::kColFile),
                                   duckdb::MappedFileAccess::RANDOM),
      std::move(*meta));
    slot->col = slot->reader->Column(kField);
    if (slot->col == nullptr) {
      std::fprintf(stderr, "col_codecs: column missing\n");
      std::abort();
    }
  }
  return *slot;
}

const std::vector<uint64_t>& ScatteredRows() {
  static const std::vector<uint64_t> v = [] {
    std::vector<uint64_t> out;
    for (uint64_t r = 0; r < Rows(); r += 37) {
      out.push_back(r);
    }
    return out;
  }();
  return v;
}

struct Rows2 {
  const uint64_t* p;
  size_t n;
  size_t size() const noexcept { return n; }
  uint64_t operator[](size_t i) const noexcept { return p[i]; }
};

void Seal(benchmark::State& state, Corpus corpus, size_t arm) {
  const uint64_t n = Rows();
  uint64_t bytes = 0;
  for (auto _ : state) {
    duckdb::MemoryFileSystem fs;
    irs::FileTracker tracker{fs, kRoot, kSeg};
    bytes = Build(tracker, corpus, kArms[arm], n);
    benchmark::DoNotOptimize(&fs);
  }
  state.counters["bytes"] = static_cast<double>(bytes);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(n));
}

void FullScan(benchmark::State& state, Corpus corpus, size_t arm) {
  const auto& seg = GetSeg(corpus, arm);
  irs::ReadContext ctx{*seg.reader, TestAlloc()};
  for (auto _ : state) {
    state.PauseTiming();
    auto st = seg.col->InitScan(ctx);
    duckdb::VectorCache cache{duckdb::Allocator::DefaultAllocator(),
                              duckdb::LogicalType::VARCHAR,
                              STANDARD_VECTOR_SIZE};
    duckdb::Vector batch{cache};
    state.ResumeTiming();
    uint64_t pos = 0;
    while (pos < seg.rows) {
      const auto take =
        std::min<uint64_t>(seg.rows - pos, STANDARD_VECTOR_SIZE);
      batch.ResetFromCache(cache);
      seg.col->Scan(st, batch, take);
      benchmark::DoNotOptimize(batch);
      pos += take;
    }
  }
  state.counters["bytes"] = static_cast<double>(seg.bytes);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(seg.rows));
}

void SparseGather(benchmark::State& state, Corpus corpus, size_t arm) {
  const auto& seg = GetSeg(corpus, arm);
  const auto& rows = ScatteredRows();
  irs::ReadContext ctx{*seg.reader, TestAlloc()};
  for (auto _ : state) {
    state.PauseTiming();
    auto st = seg.col->InitScan(ctx);
    duckdb::VectorCache cache{duckdb::Allocator::DefaultAllocator(),
                              duckdb::LogicalType::VARCHAR,
                              STANDARD_VECTOR_SIZE};
    duckdb::Vector batch{cache};
    state.ResumeTiming();
    size_t i = 0;
    while (i < rows.size()) {
      const auto take = std::min<size_t>(rows.size() - i, STANDARD_VECTOR_SIZE);
      const Rows2 sub{&rows[i], take};
      batch.ResetFromCache(cache);
      irs::column_internal::GatherRows(*seg.col, st, sub, batch, 0);
      benchmark::DoNotOptimize(batch);
      i += take;
    }
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(rows.size()));
}

void PointLookup(benchmark::State& state, Corpus corpus, size_t arm) {
  const auto& seg = GetSeg(corpus, arm);
  const auto& rows = ScatteredRows();
  for (auto _ : state) {
    state.PauseTiming();
    irs::ColumnReader::PointReader cursor{*seg.reader, *seg.col, TestAlloc()};
    duckdb::Vector out{duckdb::LogicalType::VARCHAR, 1};
    state.ResumeTiming();
    for (const auto r : rows) {
      duckdb::FlatVector::ValidityMutable(out).Reset();
      cursor.FetchRow(r, out, 0);
      benchmark::DoNotOptimize(out);
    }
  }
  state.counters["segments"] =
    static_cast<double>(seg.col->DataBlocks().size());
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(rows.size()));
}

struct FsstFrames {
  std::vector<std::string> strings;
  std::vector<duckdb::string_t> views;
  std::string encoded;
  std::vector<uint32_t> lengths;
  irs::codecs::text::fsst::Encoder<irs::codecs::text::fsst::Fsst8> encoder{
    TestAlloc()};
  irs::codecs::text::fsst::Decoder<irs::codecs::text::fsst::Fsst8> decoder;
  size_t raw = 0;
  static constexpr size_t kPerFrame = 400;
  static constexpr size_t kFrames = 64;

  FsstFrames() {
    for (size_t i = 0; i < kPerFrame * kFrames; ++i) {
      strings.push_back(Value(Corpus::Dict, i));
      raw += strings.back().size();
    }
    for (const auto& s : strings) {
      views.emplace_back(s.data(), static_cast<uint32_t>(s.size()));
    }
    const std::vector<uint32_t> skip(views.size(), 0);
    encoded.resize(2 * raw + 8);
    lengths.resize(views.size());
    encoded.resize(
      encoder.Encode(views, skip, encoded.data(), encoded.size(), lengths)
        .bytes);
    decoder.Import(encoder.SymbolTable());
  }
};

const FsstFrames& Frames() {
  static const FsstFrames frames;
  return frames;
}

void FsstDecodePerEntry(benchmark::State& state) {
  const auto& f = Frames();
  std::string out(f.raw + 64, '\0');
  for (auto _ : state) {
    size_t in = 0;
    size_t off = 0;
    for (size_t i = 0; i < f.lengths.size(); ++i) {
      off += f.decoder.Decode(f.encoded.data() + in, f.lengths[i],
                              out.data() + off, out.size() - off);
      in += f.lengths[i];
    }
    benchmark::DoNotOptimize(out.data());
  }
  state.SetBytesProcessed(static_cast<int64_t>(state.iterations() * f.raw));
}

void FsstDecodeBulk(benchmark::State& state) {
  const auto& f = Frames();
  std::string out(f.raw + 64, '\0');
  for (auto _ : state) {
    size_t in = 0;
    size_t off = 0;
    for (size_t fr = 0; fr < FsstFrames::kFrames; ++fr) {
      size_t comp = 0;
      for (size_t i = fr * FsstFrames::kPerFrame;
           i < (fr + 1) * FsstFrames::kPerFrame; ++i) {
        comp += f.lengths[i];
      }
      off += f.decoder.Decode(f.encoded.data() + in, comp, out.data() + off,
                              out.size() - off);
      in += comp;
    }
    benchmark::DoNotOptimize(out.data());
  }
  state.SetBytesProcessed(static_cast<int64_t>(state.iterations() * f.raw));
}

void FsstDecodeBulkCopy(benchmark::State& state) {
  const auto& f = Frames();
  std::string out(f.raw + 64, '\0');
  std::string scratch(f.raw + 64, '\0');
  for (auto _ : state) {
    size_t in = 0;
    size_t off = 0;
    for (size_t fr = 0; fr < FsstFrames::kFrames; ++fr) {
      size_t comp = 0;
      for (size_t i = fr * FsstFrames::kPerFrame;
           i < (fr + 1) * FsstFrames::kPerFrame; ++i) {
        comp += f.lengths[i];
      }
      f.decoder.Decode(f.encoded.data() + in, comp, scratch.data(),
                       scratch.size());
      in += comp;
      size_t soff = 0;
      for (size_t i = fr * FsstFrames::kPerFrame;
           i < (fr + 1) * FsstFrames::kPerFrame; ++i) {
        const auto len = f.strings[i].size();
        std::memcpy(out.data() + off, scratch.data() + soff, len);
        soff += len;
        off += len;
      }
    }
    benchmark::DoNotOptimize(out.data());
  }
  state.SetBytesProcessed(static_cast<int64_t>(state.iterations() * f.raw));
}

void Register() {
  benchmark::RegisterBenchmark("FsstDecode/per-entry", FsstDecodePerEntry)
    ->Unit(benchmark::kMicrosecond);
  benchmark::RegisterBenchmark("FsstDecode/bulk", FsstDecodeBulk)
    ->Unit(benchmark::kMicrosecond);
  benchmark::RegisterBenchmark("FsstDecode/bulk-copy", FsstDecodeBulkCopy)
    ->Unit(benchmark::kMicrosecond);
  for (const auto corpus : {Corpus::Dict, Corpus::Text, Corpus::Random}) {
    const std::string c = corpus == Corpus::Dict   ? "dict"
                          : corpus == Corpus::Text ? "text"
                                                   : "random";
    for (size_t arm = 0; arm < std::size(kArms); ++arm) {
      const std::string suffix = "/" + c + "/" + kArms[arm].name;
      benchmark::RegisterBenchmark(("Seal" + suffix).c_str(), Seal, corpus, arm)
        ->Unit(benchmark::kMillisecond);
      benchmark::RegisterBenchmark(("FullScan" + suffix).c_str(), FullScan,
                                   corpus, arm)
        ->Unit(benchmark::kMillisecond);
      benchmark::RegisterBenchmark(("SparseGather" + suffix).c_str(),
                                   SparseGather, corpus, arm)
        ->Unit(benchmark::kMillisecond);
      benchmark::RegisterBenchmark(("PointLookup" + suffix).c_str(),
                                   PointLookup, corpus, arm)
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
