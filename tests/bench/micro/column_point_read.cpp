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

#include <absl/strings/str_cat.h>
#include <benchmark/benchmark.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "column_parts.hpp"
#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/column/writer.hpp"
#include "iresearch/formats/segment_file.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/segment/meta.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/meta/enum_name.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"

namespace {

enum class Shape {
  Numbers,
  Steps,
  EvenSteps,
  Runs,
  Decimals,
  Doubles,
  Categories,
  Titles,
  NullsSparse,
  NullsDense,
};

constexpr std::pair<Shape, const char*> kShapes[] = {
  {Shape::Numbers, "numbers"},        {Shape::Steps, "steps"},
  {Shape::EvenSteps, "even_steps"},   {Shape::Runs, "runs"},
  {Shape::Decimals, "decimals"},      {Shape::Doubles, "doubles"},
  {Shape::Categories, "categories"},  {Shape::Titles, "titles"},
  {Shape::NullsSparse, "nulls_1pct"}, {Shape::NullsDense, "nulls_30pct"},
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

constexpr irs::field_id kField = 0;
constexpr std::string_view kSeg = "point_seg";
constexpr size_t kSample = 1 << 17;
constexpr size_t kColdRows = 2048;

duckdb::LogicalType TypeOf(Shape shape) {
  switch (shape) {
    case Shape::Decimals:
    case Shape::Doubles:
      return duckdb::LogicalType::DOUBLE;
    case Shape::Categories:
    case Shape::Titles:
      return duckdb::LogicalType::VARCHAR;
    default:
      return duckdb::LogicalType::BIGINT;
  }
}

uint64_t Mix(uint64_t x) {
  x ^= x >> 33;
  x *= 0xff51afd7ed558ccdULL;
  x ^= x >> 33;
  x *= 0xc4ceb9fe1a85ec53ULL;
  x ^= x >> 33;
  return x;
}

struct Generator {
  Shape shape;
  int64_t running = 0;
  int64_t run_value = 0;
  uint64_t run_left = 0;

  bool IsNull(uint64_t g) const {
    if (shape == Shape::NullsSparse) {
      return Mix(g) % 100 == 0;
    }
    if (shape == Shape::NullsDense) {
      return Mix(g) % 100 < 30;
    }
    return false;
  }

  void Fill(duckdb::Vector& vec, uint64_t base, uint64_t take) {
    auto& validity = duckdb::FlatVector::ValidityMutable(vec);
    validity.Reset(STANDARD_VECTOR_SIZE);
    switch (shape) {
      case Shape::Decimals:
      case Shape::Doubles: {
        auto* d = duckdb::FlatVector::GetDataMutable<double>(vec);
        for (uint64_t k = 0; k < take; ++k) {
          const auto g = base + k;
          if (shape == Shape::Decimals) {
            d[k] = g % 97 == 0 ? M_PI * static_cast<double>(g)
                               : static_cast<double>(Mix(g) % 100000) / 8.0;
          } else {
            d[k] = std::sin(static_cast<double>(g));
          }
        }
        return;
      }
      case Shape::Categories:
      case Shape::Titles: {
        auto* d = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec);
        for (uint64_t k = 0; k < take; ++k) {
          const auto h = Mix(base + k);
          d[k] = duckdb::StringVector::AddString(
            vec, shape == Shape::Categories
                   ? absl::StrCat("language_", h % 30)
                   : absl::StrCat("document title ", h % 1000, " about topic ",
                                  (h >> 20) % 5000, " in section ",
                                  (h >> 40) % 300));
        }
        return;
      }
      default: {
        auto* d = duckdb::FlatVector::GetDataMutable<int64_t>(vec);
        for (uint64_t k = 0; k < take; ++k) {
          const auto g = base + k;
          if (IsNull(g)) {
            validity.SetInvalid(k);
            continue;
          }
          switch (shape) {
            case Shape::Steps:
              running += static_cast<int64_t>(Mix(g) % 1000);
              d[k] = running;
              break;
            case Shape::EvenSteps:
              d[k] = static_cast<int64_t>(g) * 3;
              break;
            case Shape::Runs:
              if (run_left == 0) {
                run_left = 1 + Mix(g) % 50;
                run_value = static_cast<int64_t>(Mix(g + 1) % 1000);
              }
              --run_left;
              d[k] = run_value;
              break;
            default:
              d[k] = static_cast<int64_t>(Mix(g) % 1'000'000);
              break;
          }
        }
        return;
      }
    }
  }
};

std::filesystem::path BenchDir(Shape shape, irs::Compression compression) {
  std::filesystem::path root = std::filesystem::temp_directory_path();
  if (const char* e = std::getenv("SDB_BENCH_DIR")) {
    root = e;
  }
  auto dir = root / absl::StrCat("column_point_read_", static_cast<int>(shape),
                                 "_", magic_enum::enum_name(compression.kind));
  std::filesystem::remove_all(dir);
  std::filesystem::create_directories(dir);
  return dir;
}

struct Seg {
  std::unique_ptr<irs::SegmentReader> reader;
  const irs::ColumnReader* col = nullptr;
};

std::unique_ptr<Seg> BuildSeg(Shape shape, irs::Compression compression) {
  auto seg = std::make_unique<Seg>();
  auto& fs = irs::Runtime::Get().Files();
  const auto root = BenchDir(shape, compression).string();
  const auto rows = Rows();
  const auto type = TypeOf(shape);
  irs::SegmentMeta meta;
  uint64_t col_size = 0;
  {
    irs::FileTracker tracker{fs, root, kSeg};
    irs::ColWriter w{tracker};
    auto& cw = w.OpenColumn(kField, type, {.compression = compression});
    Generator gen{shape};
    uint64_t pos = 0;
    while (pos < rows) {
      const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
      duckdb::Vector vec{type, STANDARD_VECTOR_SIZE,
                         duckdb::VectorDataInitialization::UNINITIALIZED};
      gen.Fill(vec, pos, take);
      cw.Append(pos, vec, take);
      pos += take;
    }
    w.Commit(rows);
    const auto reader = w.TakeReader();
    meta = irs::ParseSegmentBody(tracker.Written(0),
                                 irs::format_utils::View(irs::WriteSegment(
                                   tracker, [&](duckdb::BinarySerializer& out) {
                                     irs::WriteSegmentColumns(out, *reader);
                                   })));
    col_size = tracker.Written(0).Size(irs::kColFile);
  }
  seg->reader = std::make_unique<irs::SegmentReader>(
    irs::format_utils::OpenInput(fs, root, irs::FileName(kSeg, irs::kColFile),
                                 col_size, {},
                                 duckdb::MappedFileAccess::SEQUENTIAL),
    std::move(meta));
  seg->col = seg->reader->Column(kField);
  if (!seg->col) {
    std::fprintf(stderr, "BuildSeg: column missing\n");
    std::abort();
  }
  irs::ReadContext ctx{*seg->reader};
  std::fprintf(stderr, "shape %d %s: %s\n", static_cast<int>(shape),
               std::string{magic_enum::enum_name(compression.kind)}.c_str(),
               sdb::bench::PartName(*seg->col, 0, ctx).c_str());
  return seg;
}

std::map<std::pair<Shape, irs::Compression>, std::unique_ptr<Seg>> gSegs;

const Seg& GetSeg(Shape shape, irs::Compression compression) {
  auto& seg = gSegs[{shape, compression}];
  if (!seg) {
    seg = BuildSeg(shape, compression);
  }
  return *seg;
}

const std::vector<uint64_t>& RandomRows() {
  static const std::vector<uint64_t> rows = [] {
    std::vector<uint64_t> out(kSample);
    std::mt19937_64 rng{42};
    for (auto& r : out) {
      r = rng() % Rows();
    }
    return out;
  }();
  return rows;
}

const std::vector<uint64_t>& StrideRows() {
  static const std::vector<uint64_t> rows = [] {
    std::vector<uint64_t> out;
    for (uint64_t r = 0; r < Rows() && out.size() < kSample; r += 37) {
      out.push_back(r);
    }
    return out;
  }();
  return rows;
}

const std::vector<uint64_t>& DenseRows() {
  static const std::vector<uint64_t> rows = [] {
    std::vector<uint64_t> out;
    for (uint64_t r = Rows() / 3; r < Rows() && out.size() < kSample; ++r) {
      out.push_back(r);
    }
    return out;
  }();
  return rows;
}

void FetchAll(irs::ColumnReader::PointReader& reader,
              const std::vector<uint64_t>& rows, size_t begin, size_t end,
              duckdb::Vector& out) {
  for (size_t i = begin; i < end; ++i) {
    duckdb::FlatVector::ValidityMutable(out).Reset();
    benchmark::DoNotOptimize(reader.FetchRow(rows[i], out, 0));
    if (out.GetType().InternalType() == duckdb::PhysicalType::VARCHAR &&
        (i & 1023) == 0) {
      duckdb::StringVector::GetStringAllocator(out).Reset();
    }
  }
}

void Warm(benchmark::State& state, Shape shape, irs::Compression compression,
          const std::vector<uint64_t>& (*rows_of)()) {
  const auto& seg = GetSeg(shape, compression);
  const auto& rows = rows_of();
  irs::ColumnReader::PointReader reader{*seg.reader, *seg.col};
  duckdb::Vector out{TypeOf(shape), 1};
  FetchAll(reader, rows, 0, rows.size(), out);
  for (auto _ : state) {
    FetchAll(reader, rows, 0, rows.size(), out);
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(rows.size()));
}

void Cold(benchmark::State& state, Shape shape, irs::Compression compression) {
  const auto& seg = GetSeg(shape, compression);
  const auto& rows = RandomRows();
  duckdb::Vector out{TypeOf(shape), 1};
  size_t begin = 0;
  for (auto _ : state) {
    irs::ColumnReader::PointReader reader{*seg.reader, *seg.col};
    FetchAll(reader, rows, begin, begin + kColdRows, out);
    begin = (begin + kColdRows) % (rows.size() - kColdRows);
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) *
                          static_cast<int64_t>(kColdRows));
}

void Register() {
  for (const auto compression :
       {irs::Compression::Default, irs::Compression::Compact,
        irs::Compression::None}) {
    for (const auto& [shape, name] : kShapes) {
      const auto suffix =
        absl::StrCat("/", name, "/", magic_enum::enum_name(compression.kind));
      benchmark::RegisterBenchmark(absl::StrCat("RandomWarm", suffix), Warm,
                                   shape, compression, &RandomRows);
      benchmark::RegisterBenchmark(absl::StrCat("Cold", suffix), Cold, shape,
                                   compression);
      benchmark::RegisterBenchmark(absl::StrCat("StrideWarm", suffix), Warm,
                                   shape, compression, &StrideRows);
      benchmark::RegisterBenchmark(absl::StrCat("DenseWarm", suffix), Warm,
                                   shape, compression, &DenseRows);
    }
  }
}

}  // namespace

static int Main(int argc, char** argv) {
  sdb::bench::InitEngine();
  Register();
  benchmark::Initialize(&argc, argv);
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  gSegs.clear();
  sdb::bench::StopEngine();
  return 0;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
