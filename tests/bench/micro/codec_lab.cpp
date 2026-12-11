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

#include <absl/container/flat_hash_set.h>
#include <absl/hash/hash.h>
#include <absl/strings/str_split.h>
#include <benchmark/benchmark.h>
#include <fnmatch.h>
#include <pthread.h>
#include <sched.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/memory_file_system.hpp>
#include <iresearch/common/types/vector_cache.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/duckdb.hpp>
#include <iresearch/formats/column/codecs/registry.hpp>
#include <iresearch/formats/column/col_writer.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/formats/column/column_writer.hpp>
#include <iresearch/formats/column/internal/gather_arms.hpp>
#include <iresearch/formats/column/read_context.hpp>
#include <iresearch/function/scalar/string_functions.hpp>
#include <iresearch/index/segment_reader.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/planner/expression/bound_comparison_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/table_filter_state.hpp>
#include <iresearch/storage/object_cache.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <vector>

#include "codec_x.h"

namespace {

using CodecType = duckdb::CompressionType;
using Clock = std::chrono::steady_clock;

constexpr irs::field_id kField = 0;
constexpr std::string_view kSeg = "lab_seg";
constexpr std::string_view kRoot = "memory://lab";

duckdb::DatabaseInstance& Db() {
  return irs::DuckDBEngine::Instance().instance();
}

struct Arm {
  std::string name;
  CodecType codec;
  uint8_t level;
};

const std::map<std::string, CodecType, std::less<>>& CodecNames() {
  static const std::map<std::string, CodecType, std::less<>> names{
    {"auto", CodecType::COMPRESSION_AUTO},
    {"uncompressed", CodecType::COMPRESSION_UNCOMPRESSED},
    {"constant", CodecType::COMPRESSION_CONSTANT},
    {"bitpacking", CodecType::COMPRESSION_BITPACKING},
    {"rle", CodecType::COMPRESSION_RLE},
    {"alp", CodecType::COMPRESSION_ALP},
    {"alprd", CodecType::COMPRESSION_ALPRD},
    {"roaring", CodecType::COMPRESSION_ROARING},
    {"delta", CodecType::COMPRESSION_COL_DELTA},
    {"dict", CodecType::COMPRESSION_COL_DICT},
    {"lz4", CodecType::COMPRESSION_LZ4},
    {"zstd", CodecType::COMPRESSION_ZSTD},
    {"fsst", CodecType::COMPRESSION_FSST},
    {"fsst_plus", CodecType::COMPRESSION_COL_FSST_PLUS},
    {"onpair", CodecType::COMPRESSION_COL_ONPAIR},
    {"fsst12", CodecType::COMPRESSION_COL_FSST12},
    {"dict_lz4", CodecType::COMPRESSION_DICT_LZ4},
    {"dict_zstd", CodecType::COMPRESSION_DICT_ZSTD},
    {"dict_fsst", CodecType::COMPRESSION_DICT_FSST},
    {"dict_fsst_plus", CodecType::COMPRESSION_COL_DICT_FSST_PLUS},
    {"dict_onpair", CodecType::COMPRESSION_COL_DICT_ONPAIR},
    {"dict_fsst12", CodecType::COMPRESSION_COL_DICT_FSST12},
    {"delta_lz4", CodecType::COMPRESSION_COL_DELTA_LZ4},
    {"delta_zstd", CodecType::COMPRESSION_COL_DELTA_ZSTD},
    {"rle_lz4", CodecType::COMPRESSION_COL_RLE_LZ4},
    {"rle_zstd", CodecType::COMPRESSION_COL_RLE_ZSTD},
  };
  return names;
}

constexpr std::string_view kDefaultArms =
  "auto,uncompressed,constant,bitpacking,rle,alp,alprd,delta,dict,lz4,zstd:1,"
  "zstd:3,zstd:9,zstd:19,delta_lz4,delta_zstd,rle_lz4,rle_zstd,dict_lz4,"
  "dict_zstd:1,dict_zstd:3,dict_zstd:9,dict_zstd:19,fsst,dict_fsst,fsst_plus,"
  "dict_fsst_plus,onpair,dict_onpair,fsst12,dict_fsst12,lz4:9,dict_lz4:9";

std::vector<Arm> ParseArms(std::string_view list) {
  std::vector<Arm> arms;
  for (const auto item : absl::StrSplit(list, ',', absl::SkipEmpty())) {
    const auto colon = item.find(':');
    const auto base = item.substr(0, colon);
    const auto it = CodecNames().find(base);
    if (it == CodecNames().end()) {
      std::fprintf(stderr, "codec_lab: unknown codec %.*s\n",
                   static_cast<int>(base.size()), base.data());
      std::exit(2);
    }
    uint8_t level = 0;
    if (colon != std::string_view::npos) {
      level = static_cast<uint8_t>(
        std::strtoul(std::string{item.substr(colon + 1)}.c_str(), nullptr, 10));
    }
    arms.push_back({std::string{item}, it->second, level});
  }
  return arms;
}

struct Options {
  std::string corpus;
  std::string out = "-";
  std::string tables = "*";
  std::string columns = "*";
  bool timed = false;
  std::vector<Arm> arms;
  std::vector<int> cpus;
  int jobs = 0;
  uint32_t row_group = DEFAULT_ROW_GROUP_SIZE;
  uint32_t segment_target = irs::kDefaultColSegmentTarget;
  irs::WriteTier tier = irs::WriteTier::Merge;
  double min_ms = 30;
  bool object_cache = false;
  bool warm = false;
  std::string xarms;
};

struct Job {
  std::string dataset;
  std::string table;
  std::string file;
  std::string column;
};

struct Column {
  duckdb::LogicalType type;
  std::vector<std::unique_ptr<duckdb::Vector>> vectors;
  std::vector<duckdb::idx_t> counts;
  uint64_t rows = 0;
};

struct Profile {
  uint64_t nulls = 0;
  uint64_t distinct = 0;
  uint64_t runs = 0;
  uint64_t pairs = 0;
  uint64_t sorted_pairs = 0;
  uint64_t raw_bytes = 0;
  uint64_t max_len = 0;
};

std::string Quote(std::string_view name) {
  std::string out{"\""};
  for (const auto c : name) {
    if (c == '"') {
      out += '"';
    }
    out += c;
  }
  return out + '"';
}

std::string Csv(std::string_view text) {
  if (text.find_first_of(",\"\n") == std::string_view::npos) {
    return std::string{text};
  }
  std::string out{"\""};
  for (const auto c : text) {
    if (c == '"') {
      out += '"';
    }
    out += c;
  }
  return out + '"';
}

Column Load(const Job& job) {
  Column out;
  duckdb::Connection con{Db()};
  con.Query("SET threads = 1");
  auto result = con.Query("SELECT " + Quote(job.column) +
                          " FROM read_parquet('" + job.file + "')");
  if (result->HasError()) {
    throw std::runtime_error{result->GetError()};
  }
  out.type = result->GetTypes()[0];
  while (auto chunk = result->Fetch()) {
    if (chunk->size() == 0) {
      break;
    }
    const auto count = chunk->size();
    auto vec = std::make_unique<duckdb::Vector>(out.type, count);
    duckdb::VectorOperations::Copy(chunk->data[0], *vec, count, 0, 0);
    out.counts.push_back(count);
    out.rows += count;
    out.vectors.push_back(std::move(vec));
  }
  return out;
}

template<typename T>
uint64_t HashOf(const T& value) {
  if constexpr (std::is_same_v<T, duckdb::string_t>) {
    return absl::HashOf(
      std::string_view{value.GetData(), static_cast<size_t>(value.GetSize())});
  } else if constexpr (std::is_same_v<T, duckdb::hugeint_t> ||
                       std::is_same_v<T, duckdb::uhugeint_t>) {
    return absl::HashOf(value.lower, value.upper);
  } else if constexpr (std::is_same_v<T, duckdb::interval_t>) {
    return absl::HashOf(value.months, value.days, value.micros);
  } else if constexpr (std::is_floating_point_v<T>) {
    if constexpr (sizeof(T) == 4) {
      return absl::HashOf(std::bit_cast<uint32_t>(value));
    } else {
      return absl::HashOf(std::bit_cast<uint64_t>(value));
    }
  } else {
    return absl::HashOf(value);
  }
}

template<typename T>
void ProfileValues(const Column& column, Profile& p) {
  absl::flat_hash_set<uint64_t> hashes;
  bool have_prev = false;
  bool prev_null = false;
  T prev{};
  for (size_t v = 0; v < column.vectors.size(); ++v) {
    const auto count = column.counts[v];
    duckdb::UnifiedVectorFormat format;
    column.vectors[v]->ToUnifiedFormat(count, format);
    const auto* data = duckdb::UnifiedVectorFormat::GetData<T>(format);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = format.sel->get_index(i);
      if (!format.validity.RowIsValid(idx)) {
        ++p.nulls;
        if (!have_prev || !prev_null) {
          ++p.runs;
        }
        prev_null = true;
        have_prev = true;
        continue;
      }
      const T& value = data[idx];
      hashes.insert(HashOf(value));
      if constexpr (std::is_same_v<T, duckdb::string_t>) {
        p.raw_bytes += value.GetSize();
        p.max_len = std::max<uint64_t>(p.max_len, value.GetSize());
      } else {
        p.raw_bytes += sizeof(T);
      }
      if (!have_prev || prev_null || !(value == prev)) {
        ++p.runs;
      }
      if (have_prev && !prev_null) {
        ++p.pairs;
        if constexpr (std::is_same_v<T, bool>) {
          p.sorted_pairs += value >= prev;
        } else {
          p.sorted_pairs += !(value < prev);
        }
      }
      prev = value;
      prev_null = false;
      have_prev = true;
    }
  }
  p.distinct = hashes.size();
}

Profile ProfileOf(const Column& column) {
  Profile p;
  switch (column.type.InternalType()) {
    case duckdb::PhysicalType::BOOL:
      ProfileValues<bool>(column, p);
      break;
    case duckdb::PhysicalType::INT8:
      ProfileValues<int8_t>(column, p);
      break;
    case duckdb::PhysicalType::INT16:
      ProfileValues<int16_t>(column, p);
      break;
    case duckdb::PhysicalType::INT32:
      ProfileValues<int32_t>(column, p);
      break;
    case duckdb::PhysicalType::INT64:
      ProfileValues<int64_t>(column, p);
      break;
    case duckdb::PhysicalType::UINT8:
      ProfileValues<uint8_t>(column, p);
      break;
    case duckdb::PhysicalType::UINT16:
      ProfileValues<uint16_t>(column, p);
      break;
    case duckdb::PhysicalType::UINT32:
      ProfileValues<uint32_t>(column, p);
      break;
    case duckdb::PhysicalType::UINT64:
      ProfileValues<uint64_t>(column, p);
      break;
    case duckdb::PhysicalType::INT128:
      ProfileValues<duckdb::hugeint_t>(column, p);
      break;
    case duckdb::PhysicalType::UINT128:
      ProfileValues<duckdb::uhugeint_t>(column, p);
      break;
    case duckdb::PhysicalType::FLOAT:
      ProfileValues<float>(column, p);
      break;
    case duckdb::PhysicalType::DOUBLE:
      ProfileValues<double>(column, p);
      break;
    case duckdb::PhysicalType::INTERVAL:
      ProfileValues<duckdb::interval_t>(column, p);
      break;
    case duckdb::PhysicalType::VARCHAR:
      ProfileValues<duckdb::string_t>(column, p);
      break;
    default:
      break;
  }
  return p;
}

struct Built {
  uint64_t bytes = 0;
  uint64_t validity_bytes = 0;
  uint64_t blocks = 0;
  std::map<std::string, uint64_t> chosen;
  double encode_ns = 0;
};

std::shared_ptr<irs::SegmentReader> Write(duckdb::FileSystem& fs,
                                          const Column& column, const Arm& arm,
                                          const Options& o) {
  irs::FileTracker tracker{fs, kRoot, kSeg};
  irs::ColWriter w{Db(), tracker, o.tier};
  auto& cw = w.OpenColumn(
    kField, column.type,
    {.row_group_size = o.row_group,
     .compression = arm.codec,
     .codec_params = irs::ColCodecParams{.compression_level = arm.level,
                                         .segment_target = o.segment_target,
                                         .tier = o.tier}});
  uint64_t pos = 0;
  for (size_t i = 0; i < column.vectors.size(); ++i) {
    cw.Append(pos, *column.vectors[i], column.counts[i]);
    pos += column.counts[i];
  }
  w.Commit(pos);
  auto reader = w.TakeReader();
  if (!reader) {
    throw std::runtime_error{"no segment reader"};
  }
  return reader;
}

void Measure(const irs::SegmentReader& reader, Built& built) {
  const auto* col = reader.Column(kField);
  if (col == nullptr) {
    throw std::runtime_error{"column missing"};
  }
  auto shared = std::numeric_limits<uint64_t>::max();
  for (const auto& block : col->DataBlocks()) {
    built.bytes += block.byte_size;
    ++built.blocks;
    if (block.shared_size != 0 && block.shared_offset != shared) {
      shared = block.shared_offset;
      built.bytes += block.shared_size;
    }
    const auto name = block.codec
                        ? std::string{magic_enum::enum_name(block.codec->type)}
                        : std::string{"none"};
    built.chosen[name] += block.tuple_count;
  }
  if (const auto* validity = col->Validity()) {
    for (const auto& block : validity->DataBlocks()) {
      built.validity_bytes += block.byte_size;
    }
  }
}

template<typename F>
double BestNs(const Options& o, F&& f) {
  double best = std::numeric_limits<double>::max();
  double total = 0;
  for (int reps = 0; reps < 3 || (total < o.min_ms * 1e6 && reps < 200);
       ++reps) {
    const auto start = Clock::now();
    f();
    const auto ns = static_cast<double>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start)
        .count());
    best = std::min(best, ns);
    total += ns;
    if (ns > 100e6) {
      break;
    }
  }
  return best;
}

duckdb::Value ValueNear(const Column& column, uint64_t row) {
  const bool text = column.type.InternalType() == duckdb::PhysicalType::VARCHAR;
  uint64_t base = 0;
  for (size_t v = 0; v < column.vectors.size(); ++v) {
    const auto count = column.counts[v];
    if (row < base + count) {
      for (auto i = row - base; i < count; ++i) {
        auto value = column.vectors[v]->GetValue(i);
        if (!value.IsNull() &&
            (!text || !value.GetValue<std::string>().empty())) {
          return value;
        }
      }
      row = base + count;
    }
    base += count;
  }
  return duckdb::Value{column.type};
}

std::unique_ptr<duckdb::TableFilter> MakeFilter(const Column& column,
                                                bool contains) {
  auto ref =
    duckdb::make_uniq<duckdb::BoundReferenceExpression>(column.type, 0);
  if (!contains) {
    return std::make_unique<duckdb::ExpressionFilter>(
      duckdb::BoundComparisonExpression::Create(
        duckdb::ExpressionType::COMPARE_EQUAL, std::move(ref),
        duckdb::make_uniq<duckdb::BoundConstantExpression>(
          ValueNear(column, column.rows / 3))));
  }
  const auto source =
    ValueNear(column, column.rows / 2).GetValue<std::string>();
  const auto continuation = [&](size_t i) {
    return i < source.size() &&
           (static_cast<unsigned char>(source[i]) & 0xC0) == 0x80;
  };
  auto begin = source.size() / 3;
  while (continuation(begin)) {
    --begin;
  }
  auto end = std::min(source.size(), begin + 4);
  while (continuation(end)) {
    ++end;
  }
  duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> args;
  args.push_back(std::move(ref));
  args.push_back(duckdb::make_uniq<duckdb::BoundConstantExpression>(
    duckdb::Value{source.substr(begin, end - begin)}));
  return std::make_unique<duckdb::ExpressionFilter>(
    duckdb::make_uniq<duckdb::BoundFunctionExpression>(
      duckdb::BoundScalarFunction(
        duckdb::ContainsFun::GetFunctions().GetFunctionByOffset(0)),
      std::move(args), nullptr));
}

struct Rows {
  const uint64_t* p;
  size_t n;
  size_t size() const noexcept { return n; }
  uint64_t operator[](size_t i) const noexcept { return p[i]; }
};

constexpr std::array<double, 5> kGatherDensities{0.5, 0.1, 0.01, 0.001, 0.0001};
constexpr std::string_view kGatherHeader =
  "gather_50,gather_10,gather_1,gather_01,gather_001";

// Sorted row ids, each row kept with probability `density` (at least one).
std::vector<uint64_t> GatherIds(uint64_t rows, double density) {
  std::mt19937_64 rng{static_cast<uint64_t>(density * 1e9) + 7};
  std::vector<uint64_t> ids;
  if (density >= 0.01) {
    std::bernoulli_distribution keep{density};
    for (uint64_t r = 0; r < rows; ++r) {
      if (keep(rng)) {
        ids.push_back(r);
      }
    }
  } else {
    const auto n = std::max<uint64_t>(
      1, static_cast<uint64_t>(static_cast<double>(rows) * density));
    absl::flat_hash_set<uint64_t> picked;
    while (picked.size() < n) {
      picked.insert(rng() % rows);
    }
    ids.assign(picked.begin(), picked.end());
    std::ranges::sort(ids);
  }
  if (ids.empty() && rows != 0) {
    ids.push_back(rows / 2);
  }
  return ids;
}

struct Timed {
  double scan = 0;
  double flat = 0;
  double gather = 0;
  double point = 0;
  double filter_eq = 0;
  double filter_contains = 0;
  uint64_t kept_eq = 0;
  std::array<double, kGatherDensities.size()> gathers{};
};

std::string GatherFields(const Timed& t);

Timed Time(const irs::SegmentReader& reader, const Column& column,
           const Options& o) {
  Timed t;
  const auto* col = reader.Column(kField);
  const auto rows = column.rows;
  const auto per_row = [&](double ns, uint64_t n) {
    return n == 0 ? 0.0 : ns / static_cast<double>(n);
  };
  const auto scan = [&](bool flat) {
    irs::ReadContext ctx{reader, true};
    auto st = col->InitScan(ctx);
    duckdb::VectorCache cache{duckdb::Allocator::DefaultAllocator(),
                              column.type, STANDARD_VECTOR_SIZE};
    duckdb::Vector batch{cache};
    for (uint64_t pos = 0; pos < rows;) {
      const auto take = std::min<uint64_t>(rows - pos, STANDARD_VECTOR_SIZE);
      batch.ResetFromCache(cache);
      col->Scan(st, batch, take);
      if (flat) {
        batch.Flatten(take);
      }
      benchmark::DoNotOptimize(batch);
      pos += take;
    }
  };
  t.scan = per_row(BestNs(o, [&] { scan(false); }), rows);
  t.flat = per_row(BestNs(o, [&] { scan(true); }), rows);

  const auto gather = [&](const std::vector<uint64_t>& scattered) {
    return per_row(
      BestNs(o,
             [&] {
               irs::ReadContext ctx{reader, true};
               auto st = col->InitScan(ctx);
               duckdb::VectorCache cache{duckdb::Allocator::DefaultAllocator(),
                                         column.type, STANDARD_VECTOR_SIZE};
               duckdb::Vector batch{cache};
               for (size_t i = 0; i < scattered.size();) {
                 const auto take =
                   std::min<size_t>(scattered.size() - i, STANDARD_VECTOR_SIZE);
                 batch.ResetFromCache(cache);
                 irs::column_internal::GatherRows(
                   *col, st, Rows{&scattered[i], take}, batch, 0);
                 benchmark::DoNotOptimize(batch);
                 i += take;
               }
             }),
      scattered.size());
  };
  {
    std::vector<uint64_t> scattered;
    for (uint64_t r = 0; r < rows; r += 37) {
      scattered.push_back(r);
    }
    t.gather = gather(scattered);
  }
  for (size_t g = 0; g < kGatherDensities.size(); ++g) {
    t.gathers[g] = gather(GatherIds(rows, kGatherDensities[g]));
  }

  std::vector<uint32_t> ids;
  {
    std::mt19937_64 rng{42};
    absl::flat_hash_set<uint32_t> picked;
    const auto n = std::min<uint64_t>(rows, 4096);
    while (picked.size() < n) {
      picked.insert(static_cast<uint32_t>(rng() % rows));
    }
    ids.assign(picked.begin(), picked.end());
    std::ranges::sort(ids);
  }
  t.point = per_row(
    BestNs(o,
           [&] {
             irs::ColumnReader::PointReader cursor{reader, *col};
             duckdb::VectorCache cache{duckdb::Allocator::DefaultAllocator(),
                                       column.type, STANDARD_VECTOR_SIZE};
             duckdb::Vector out{cache};
             for (size_t i = 0; i < ids.size(); i += STANDARD_VECTOR_SIZE) {
               const auto take =
                 std::min<size_t>(ids.size() - i, STANDARD_VECTOR_SIZE);
               out.ResetFromCache(cache);
               cursor.FetchRows(std::span<const uint32_t>{&ids[i], take}, 0,
                                out, 0);
               benchmark::DoNotOptimize(out);
             }
           }),
    ids.size());

  const auto run_filter = [&](bool contains, uint64_t& kept_out) {
    const auto filter = MakeFilter(column, contains);
    duckdb::Connection con{Db()};
    auto filter_state =
      duckdb::TableFilterState::Initialize(*con.context, *filter);
    return BestNs(o, [&] {
      irs::ReadContext ctx{reader, true};
      auto st = col->InitScan(ctx);
      duckdb::VectorCache cache{duckdb::Allocator::DefaultAllocator(),
                                column.type, STANDARD_VECTOR_SIZE};
      duckdb::Vector out{cache};
      const auto sel_data =
        duckdb::make_buffer<duckdb::SelectionData>(STANDARD_VECTOR_SIZE);
      duckdb::SelectionVector sel;
      uint64_t kept = 0;
      for (uint64_t anchor = 0; anchor < rows; anchor += STANDARD_VECTOR_SIZE) {
        const auto span = static_cast<duckdb::idx_t>(
          std::min<uint64_t>(rows - anchor, STANDARD_VECTOR_SIZE));
        sel.Initialize(sel_data);
        for (duckdb::idx_t i = 0; i < span; ++i) {
          sel.set_index(i, i);
        }
        out.ResetFromCache(cache);
        kept += col->GatherFilter(st, anchor, span, sel, span, *filter,
                                  *filter_state, irs::NullCheckKind::None, out);
      }
      kept_out = kept;
    });
  };
  t.filter_eq = per_row(run_filter(false, t.kept_eq), rows);
  if (column.type.id() == duckdb::LogicalTypeId::VARCHAR) {
    uint64_t kept = 0;
    t.filter_contains = per_row(run_filter(true, kept), rows);
  }
  return t;
}

class Output {
 public:
  explicit Output(const std::string& path)
    : _file{path == "-" ? stdout : std::fopen(path.c_str(), "w")} {
    if (_file == nullptr) {
      std::fprintf(stderr, "codec_lab: cannot open %s\n", path.c_str());
      std::exit(2);
    }
    std::fprintf(
      _file,
      "dataset,table,column,type,rows,nulls,distinct,runs,sorted,raw_bytes,"
      "max_len,arm,bytes,validity_bytes,blocks,chosen,encode_ns_row,scan_ns_"
      "row,flat_ns_row,gather_ns_row,point_ns_row,filter_eq_ns_row,filter_"
      "contains_ns_row,kept_eq,error,%.*s\n",
      static_cast<int>(kGatherHeader.size()), kGatherHeader.data());
    std::fflush(_file);
  }

  void Line(const std::string& line) {
    std::lock_guard lock{_mutex};
    std::fputs(line.c_str(), _file);
    std::fputc('\n', _file);
    std::fflush(_file);
  }

 private:
  std::FILE* _file;
  std::mutex _mutex;
};

std::string Fixed(double value) {
  char buf[64];
  std::snprintf(buf, sizeof(buf), "%.3f", value);
  return buf;
}

std::string GatherFields(const Timed& t) {
  std::string out;
  for (const auto ns : t.gathers) {
    out += "," + Fixed(ns);
  }
  return out;
}

bool Selected(std::string_view globs, std::string_view name) {
  const std::string n{name};
  for (const auto glob : absl::StrSplit(globs, ',', absl::SkipEmpty())) {
    if (fnmatch(std::string{glob}.c_str(), n.c_str(), 0) == 0) {
      return true;
    }
  }
  return false;
}

template<typename T>
void FillInts(const Column& column, codec_x::IntColumn& out) {
  out.width = sizeof(T);
  out.is_signed = std::is_signed_v<T>;
  out.values.reserve(column.rows);
  out.valid.reserve(column.rows);
  int64_t prev = 0;
  for (size_t v = 0; v < column.vectors.size(); ++v) {
    const auto count = column.counts[v];
    duckdb::UnifiedVectorFormat format;
    column.vectors[v]->ToUnifiedFormat(count, format);
    const auto* data = duckdb::UnifiedVectorFormat::GetData<T>(format);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = format.sel->get_index(i);
      const bool valid = format.validity.RowIsValid(idx);
      if (valid) {
        prev = static_cast<int64_t>(data[idx]);
      } else {
        ++out.nulls;
      }
      out.values.push_back(prev);
      out.valid.push_back(valid);
    }
  }
}

bool ToInts(const Column& column, codec_x::IntColumn& out) {
  switch (column.type.InternalType()) {
    case duckdb::PhysicalType::INT8:
      FillInts<int8_t>(column, out);
      return true;
    case duckdb::PhysicalType::INT16:
      FillInts<int16_t>(column, out);
      return true;
    case duckdb::PhysicalType::INT32:
      FillInts<int32_t>(column, out);
      return true;
    case duckdb::PhysicalType::INT64:
      FillInts<int64_t>(column, out);
      return true;
    case duckdb::PhysicalType::UINT8:
      FillInts<uint8_t>(column, out);
      return true;
    case duckdb::PhysicalType::UINT16:
      FillInts<uint16_t>(column, out);
      return true;
    case duckdb::PhysicalType::UINT32:
      FillInts<uint32_t>(column, out);
      return true;
    case duckdb::PhysicalType::UINT64:
      FillInts<uint64_t>(column, out);
      return true;
    default:
      return false;
  }
}

template<typename T>
void FillFloats(const Column& column, codec_x::FloatColumn& out) {
  out.width = sizeof(T);
  out.values.reserve(column.rows);
  out.valid.reserve(column.rows);
  double prev = 0;
  for (size_t v = 0; v < column.vectors.size(); ++v) {
    const auto count = column.counts[v];
    duckdb::UnifiedVectorFormat format;
    column.vectors[v]->ToUnifiedFormat(count, format);
    const auto* data = duckdb::UnifiedVectorFormat::GetData<T>(format);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = format.sel->get_index(i);
      const bool valid = format.validity.RowIsValid(idx);
      if (valid) {
        prev = static_cast<double>(data[idx]);
      } else {
        ++out.nulls;
      }
      out.values.push_back(prev);
      out.valid.push_back(valid);
    }
  }
}

bool ToFloats(const Column& column, codec_x::FloatColumn& out) {
  switch (column.type.InternalType()) {
    case duckdb::PhysicalType::FLOAT:
      FillFloats<float>(column, out);
      return true;
    case duckdb::PhysicalType::DOUBLE:
      FillFloats<double>(column, out);
      return true;
    default:
      return false;
  }
}

void ToText(const Column& column, codec_x::TextColumn& out) {
  uint64_t bytes = 0;
  for (size_t v = 0; v < column.vectors.size(); ++v) {
    duckdb::UnifiedVectorFormat format;
    column.vectors[v]->ToUnifiedFormat(column.counts[v], format);
    const auto* data =
      duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
    for (duckdb::idx_t i = 0; i < column.counts[v]; ++i) {
      const auto idx = format.sel->get_index(i);
      if (format.validity.RowIsValid(idx)) {
        bytes += data[idx].GetSize();
      }
    }
  }
  out.arena.reserve(bytes);
  out.values.reserve(column.rows);
  out.valid.reserve(column.rows);
  for (size_t v = 0; v < column.vectors.size(); ++v) {
    duckdb::UnifiedVectorFormat format;
    column.vectors[v]->ToUnifiedFormat(column.counts[v], format);
    const auto* data =
      duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
    for (duckdb::idx_t i = 0; i < column.counts[v]; ++i) {
      const auto idx = format.sel->get_index(i);
      const bool valid = format.validity.RowIsValid(idx);
      if (valid) {
        const auto at = out.arena.size();
        out.arena.append(data[idx].GetData(), data[idx].GetSize());
        out.values.emplace_back(out.arena.data() + at, data[idx].GetSize());
      } else {
        ++out.nulls;
        out.values.emplace_back();
      }
      out.valid.push_back(valid);
    }
  }
}

uint64_t ValidityCost(std::span<const uint8_t> valid, uint64_t nulls) {
  if (nulls == 0) {
    return 0;
  }
  uint64_t runs = 1;
  for (size_t i = 1; i < valid.size(); ++i) {
    runs += valid[i] != valid[i - 1];
  }
  const auto n = valid.size();
  const auto sparse = std::min<uint64_t>(nulls, n - nulls);
  const auto low = sparse == 0 ? 0 : std::bit_width(n / sparse);
  const auto elias_fano = 8 + (sparse * (2 + low) + 7) / 8;
  return std::min<uint64_t>({(n + 7) / 8, 4 + 3 * runs, elias_fano});
}

std::vector<uint32_t> PointRows(uint64_t rows) {
  std::mt19937_64 rng{42};
  absl::flat_hash_set<uint32_t> picked;
  const auto n = std::min<uint64_t>(rows, 4096);
  while (picked.size() < n) {
    picked.insert(static_cast<uint32_t>(rng() % rows));
  }
  std::vector<uint32_t> ids{picked.begin(), picked.end()};
  std::ranges::sort(ids);
  return ids;
}

template<typename Arm, typename X>
std::string RunX(const Arm& arm, const X& column, const Options& o) {
  using Value = std::remove_cvref_t<decltype(column.values[0])>;
  constexpr bool kText = std::is_same_v<Value, std::string_view>;
  constexpr bool kInt = std::is_same_v<Value, int64_t>;
  const auto same = [](const Value& a, const Value& b) {
    if constexpr (std::is_same_v<Value, double>) {
      return std::bit_cast<uint64_t>(a) == std::bit_cast<uint64_t>(b);
    } else {
      return a == b;
    }
  };
  const auto rows = column.values.size();
  codec_x::Encoded e;
  double encode_ns = 0;
  Timed t;
  uint64_t kept = 0;
  std::string error;
  try {
    const auto start = Clock::now();
    e = arm.Encode(column, o.row_group);
    encode_ns = static_cast<double>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start)
        .count());
    e.rows = rows;
    e.block_rows = o.row_group;
    const auto blocks = e.blocks.size();
    std::vector<Value> out(o.row_group);
    std::string arena;
    const auto decode = [&](codec_x::State& state, size_t b) {
      const auto n = e.RowsIn(b);
      if constexpr (kText) {
        arena.clear();
        arm.Decode(state, e, b, std::span{out}.first(n), arena);
      } else {
        arm.Decode(state, e, b, std::span{out}.first(n));
      }
      return n;
    };
    {
      auto state = arm.Open(e);
      for (size_t b = 0; b < blocks; ++b) {
        const auto n = decode(*state, b);
        const auto base = static_cast<uint64_t>(b) * o.row_group;
        for (uint32_t i = 0; i < n; ++i) {
          if (column.valid[base + i] &&
              !same(out[i], column.values[base + i])) {
            throw std::runtime_error{"mismatch at row " +
                                     std::to_string(base + i)};
          }
        }
      }
    }
    unsigned narrow = 0;
    std::vector<uint32_t> out32;
    std::vector<uint16_t> out16;
    const auto decode_narrow = [&](codec_x::State& state, size_t b) {
      if constexpr (kInt) {
        const auto n = e.RowsIn(b);
        if (narrow == 4) {
          arm.DecodeNarrow(state, e, b, std::span{out32}.first(n));
          benchmark::DoNotOptimize(out32.data());
        } else {
          arm.DecodeNarrow(state, e, b, std::span{out16}.first(n));
          benchmark::DoNotOptimize(out16.data());
        }
      }
    };
    if constexpr (kInt) {
      narrow = column.width >= 8 ? 0 : column.width > 2 ? 4 : 2;
      out32.resize(narrow == 4 ? o.row_group : 0);
      out16.resize(narrow == 2 ? o.row_group : 0);
      if (narrow != 0) {
        auto state = arm.Open(e);
        for (size_t b = 0; b < blocks; ++b) {
          decode_narrow(*state, b);
          const auto base = static_cast<uint64_t>(b) * o.row_group;
          for (uint32_t i = 0; i < e.RowsIn(b); ++i) {
            const auto want = static_cast<uint64_t>(column.values[base + i]);
            const auto got =
              narrow == 4 ? uint64_t{out32[i]} : uint64_t{out16[i]};
            if (column.valid[base + i] &&
                got != (narrow == 4 ? want & 0xFFFFFFFF : want & 0xFFFF)) {
              throw std::runtime_error{"narrow mismatch at row " +
                                       std::to_string(base + i)};
            }
          }
        }
      }
    }
    if (o.timed) {
      const char* only_env = std::getenv("CODEC_LAB_ONLY");
      const std::string_view only = only_env != nullptr ? only_env : "";
      const auto want = [&](std::string_view phase) {
        return only.empty() || only == phase;
      };
      if (want("encode")) {
        encode_ns = BestNs(o, [&] {
          benchmark::DoNotOptimize(arm.Encode(column, o.row_group));
        });
      }
      std::vector<uint32_t> codes(o.row_group);
      bool dictionary_form = false;
      if constexpr (kText) {
        auto state = arm.Open(e);
        dictionary_form =
          blocks != 0 &&
          arm.DecodeCodes(*state, e, 0, std::span{codes}.first(e.RowsIn(0)));
      }
      std::unique_ptr<codec_x::State> kept_state;
      const auto open = [&]() -> codec_x::State& {
        if (!o.warm || !kept_state) {
          kept_state = arm.Open(e);
        } else if constexpr (kText) {
          arm.Forget(*kept_state);
        }
        return *kept_state;
      };
      if (want("scan")) {
        t.scan =
          BestNs(o,
                 [&] {
                   auto& state = open();
                   for (size_t b = 0; b < blocks; ++b) {
                     if constexpr (kText) {
                       if (dictionary_form) {
                         arm.DecodeCodes(state, e, b,
                                         std::span{codes}.first(e.RowsIn(b)));
                         benchmark::DoNotOptimize(codes.data());
                         continue;
                       }
                     }
                     if (narrow != 0) {
                       decode_narrow(state, b);
                       continue;
                     }
                     decode(state, b);
                     benchmark::DoNotOptimize(out.data());
                   }
                 }) /
          static_cast<double>(rows);
      }
      const auto ids = PointRows(rows);
      if (want("point")) {
        t.point = BestNs(o,
                         [&] {
                           auto& state = open();
                           for (const auto id : ids) {
                             benchmark::DoNotOptimize(arm.Get(
                               state, e, id / o.row_group, id % o.row_group));
                           }
                         }) /
                  static_cast<double>(ids.size());
      }
      auto target = rows / 3;
      while (target < rows && !column.valid[target]) {
        ++target;
      }
      const Value probe = target < rows ? column.values[target] : Value{};
      if (want("filter")) {
        t.filter_eq = BestNs(o,
                             [&] {
                               auto& state = open();
                               uint64_t n = 0;
                               for (size_t b = 0; b < blocks; ++b) {
                                 n += arm.CountEq(state, e, b, probe);
                               }
                               kept = n;
                             }) /
                      static_cast<double>(rows);
      }
      std::vector<Value> got(o.row_group);
      constexpr std::array<std::string_view, kGatherDensities.size()> kNames{
        "gather_50", "gather_10", "gather_1", "gather_01", "gather_001"};
      for (size_t g = 0; g < kGatherDensities.size(); ++g) {
        if (!want(kNames[g])) {
          continue;
        }
        const auto gids = GatherIds(rows, kGatherDensities[g]);
        std::vector<std::pair<size_t, std::vector<uint32_t>>> groups;
        for (size_t i = 0; i < gids.size();) {
          const auto block = static_cast<size_t>(gids[i] / o.row_group);
          const auto base = static_cast<uint64_t>(block) * o.row_group;
          auto& rows_of = groups.emplace_back(block, std::vector<uint32_t>{});
          for (; i < gids.size() && gids[i] < base + o.row_group; ++i) {
            rows_of.second.push_back(static_cast<uint32_t>(gids[i] - base));
          }
        }
        const auto run = [&](bool verify) {
          auto& state = open();
          for (const auto& [block, local_rows] : groups) {
            const auto picked = std::span{got}.first(local_rows.size());
            arm.Gather(state, e, block, local_rows, picked);
            benchmark::DoNotOptimize(got.data());
            if (verify) {
              const auto base = static_cast<uint64_t>(block) * o.row_group;
              for (size_t j = 0; j < local_rows.size(); ++j) {
                const auto row = base + local_rows[j];
                if (column.valid[row] && !same(picked[j], column.values[row])) {
                  throw std::runtime_error{"gather mismatch at row " +
                                           std::to_string(row)};
                }
              }
            }
          }
        };
        run(true);
        t.gathers[g] =
          BestNs(o, [&] { run(false); }) / static_cast<double>(gids.size());
      }
    }
  } catch (const std::exception& ex) {
    error = ex.what();
  }
  std::string chosen;
  for (const auto& [name, n] : e.chosen) {
    chosen += (chosen.empty() ? "" : ";") + name + ":" + std::to_string(n);
  }
  const auto per_row = static_cast<double>(std::max<uint64_t>(rows, 1));
  return Csv(arm.Name()) + "," + std::to_string(e.Bytes()) + "," +
         std::to_string(ValidityCost(column.valid, column.nulls)) + "," +
         std::to_string(e.blocks.size()) + "," + Csv(chosen) + "," +
         Fixed(encode_ns / per_row) + "," + Fixed(t.scan) + "," +
         Fixed(t.scan) + ",0," + Fixed(t.point) + "," + Fixed(t.filter_eq) +
         ",0," + std::to_string(kept) + "," + Csv(error) + GatherFields(t);
}

void RunXArms(const Column& column, const Options& o, const std::string& prefix,
              Output& out) {
  if (o.xarms.empty()) {
    return;
  }
  if (column.type.InternalType() == duckdb::PhysicalType::VARCHAR) {
    codec_x::TextColumn text;
    ToText(column, text);
    for (const auto& arm : codec_x::TextArms()) {
      if (Selected(o.xarms, arm->Name())) {
        out.Line(prefix + RunX(*arm, text, o));
      }
    }
    return;
  }
  if (codec_x::FloatColumn floats; ToFloats(column, floats)) {
    for (const auto& arm : codec_x::FloatArms()) {
      if (Selected(o.xarms, arm->Name())) {
        out.Line(prefix + RunX(*arm, floats, o));
      }
    }
    return;
  }
  codec_x::IntColumn ints;
  if (!ToInts(column, ints)) {
    return;
  }
  for (const auto& arm : codec_x::IntArms()) {
    if (Selected(o.xarms, arm->Name())) {
      out.Line(prefix + RunX(*arm, ints, o));
    }
  }
}

void RunJob(const Job& job, const Options& o, Output& out) {
  Column column;
  try {
    column = Load(job);
  } catch (const std::exception& e) {
    out.Line(Csv(job.dataset) + "," + Csv(job.table) + "," + Csv(job.column) +
             ",,,,,,,,,,,,,,,,,,,,,," + Csv(std::string{"load: "} + e.what()));
    return;
  }
  const auto p = ProfileOf(column);
  const auto prefix =
    Csv(job.dataset) + "," + Csv(job.table) + "," + Csv(job.column) + "," +
    Csv(column.type.ToString()) + "," + std::to_string(column.rows) + "," +
    std::to_string(p.nulls) + "," + std::to_string(p.distinct) + "," +
    std::to_string(p.runs) + "," +
    Fixed(p.pairs == 0 ? 1.0
                       : static_cast<double>(p.sorted_pairs) /
                           static_cast<double>(p.pairs)) +
    "," + std::to_string(p.raw_bytes) + "," + std::to_string(p.max_len) + ",";
  const auto physical = column.type.InternalType();
  for (const auto& arm : o.arms) {
    if (arm.codec != CodecType::COMPRESSION_AUTO &&
        !irs::codecs::Writes(arm.codec, physical)) {
      continue;
    }
    Built built;
    Timed timed;
    std::string error;
    try {
      duckdb::MemoryFileSystem fs;
      const auto start = Clock::now();
      const auto reader = Write(fs, column, arm, o);
      built.encode_ns = static_cast<double>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() -
                                                             start)
          .count());
      Measure(*reader, built);
      if (o.timed) {
        built.encode_ns = BestNs(o, [&] {
          duckdb::MemoryFileSystem scratch;
          Write(scratch, column, arm, o);
        });
        timed = Time(*reader, column, o);
      }
    } catch (const std::exception& e) {
      error = e.what();
    }
    std::string chosen;
    for (const auto& [name, rows] : built.chosen) {
      chosen += (chosen.empty() ? "" : ";") + name + ":" + std::to_string(rows);
    }
    const auto rows = static_cast<double>(std::max<uint64_t>(column.rows, 1));
    out.Line(
      prefix + Csv(arm.name) + "," + std::to_string(built.bytes) + "," +
      std::to_string(built.validity_bytes) + "," +
      std::to_string(built.blocks) + "," + Csv(chosen) + "," +
      Fixed(built.encode_ns / rows) + "," + Fixed(timed.scan) + "," +
      Fixed(timed.flat) + "," + Fixed(timed.gather) + "," + Fixed(timed.point) +
      "," + Fixed(timed.filter_eq) + "," + Fixed(timed.filter_contains) + "," +
      std::to_string(timed.kept_eq) + "," + Csv(error) + GatherFields(timed));
  }
  RunXArms(column, o, prefix, out);
}

std::vector<Job> ListJobs(const Options& o) {
  std::vector<Job> jobs;
  std::vector<std::filesystem::path> files;
  for (const auto& entry :
       std::filesystem::recursive_directory_iterator(o.corpus)) {
    if (entry.is_regular_file() && entry.path().extension() == ".parquet") {
      files.push_back(entry.path());
    }
  }
  std::ranges::sort(files);
  duckdb::Connection con{Db()};
  for (const auto& file : files) {
    const auto dataset = file.parent_path().filename().string();
    const auto table = file.stem().string();
    const auto qualified = dataset + "/" + table;
    bool wanted = false;
    for (const auto glob : absl::StrSplit(o.tables, ',', absl::SkipEmpty())) {
      wanted |= fnmatch(std::string{glob}.c_str(), qualified.c_str(), 0) == 0;
    }
    if (!wanted) {
      continue;
    }
    auto result =
      con.Query("SELECT * FROM read_parquet('" + file.string() + "') LIMIT 0");
    if (result->HasError()) {
      std::fprintf(stderr, "codec_lab: %s: %s\n", file.c_str(),
                   result->GetError().c_str());
      continue;
    }
    const auto names = duckdb::IdentifiersToStrings(result->GetNames());
    for (size_t i = 0; i < names.size(); ++i) {
      if (result->GetTypes()[i].IsNested() || !Selected(o.columns, names[i])) {
        continue;
      }
      jobs.push_back({dataset, table, file.string(), names[i]});
    }
  }
  return jobs;
}

void Pin(int cpu) {
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
}

Options Parse(int argc, char** argv) {
  Options o;
  std::string arms{kDefaultArms};
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg{argv[i]};
    const auto value = [&]() -> std::string {
      if (i + 1 >= argc) {
        std::fprintf(stderr, "codec_lab: %s needs a value\n", argv[i]);
        std::exit(2);
      }
      return argv[++i];
    };
    if (arg == "--corpus") {
      o.corpus = value();
    } else if (arg == "--out") {
      o.out = value();
    } else if (arg == "--tables") {
      o.tables = value();
    } else if (arg == "--columns") {
      o.columns = value();
    } else if (arg == "--arms") {
      arms = value();
    } else if (arg == "--timed") {
      o.timed = true;
    } else if (arg == "--jobs") {
      o.jobs = std::atoi(value().c_str());
    } else if (arg == "--cpus") {
      for (const auto cpu : absl::StrSplit(value(), ',', absl::SkipEmpty())) {
        o.cpus.push_back(std::atoi(std::string{cpu}.c_str()));
      }
    } else if (arg == "--row-group") {
      o.row_group = static_cast<uint32_t>(std::atol(value().c_str()));
    } else if (arg == "--segment-target") {
      o.segment_target = static_cast<uint32_t>(std::atol(value().c_str()));
    } else if (arg == "--flush") {
      o.tier = irs::WriteTier::Flush;
    } else if (arg == "--min-ms") {
      o.min_ms = std::atof(value().c_str());
    } else if (arg == "--object-cache") {
      o.object_cache = true;
    } else if (arg == "--warm") {
      o.warm = true;
    } else if (arg == "--xarms") {
      o.xarms = value();
    } else {
      std::fprintf(stderr,
                   "usage: codec_lab --corpus DIR [--out FILE] [--tables GLOB "
                   "(dataset/table)] [--columns GLOB] [--arms a,b:level,...] "
                   "[--timed] [--jobs N] [--cpus 0,8,...] [--row-group N] "
                   "[--segment-target N] [--flush] [--min-ms MS] "
                   "[--object-cache] [--xarms GLOB,...] [--warm]\n");
      std::exit(2);
    }
  }
  if (o.corpus.empty()) {
    std::fprintf(stderr, "codec_lab: --corpus is required\n");
    std::exit(2);
  }
  if (arms != "none") {
    o.arms = ParseArms(arms);
  }
  if (o.jobs <= 0) {
    o.jobs = o.cpus.empty()
               ? static_cast<int>(std::thread::hardware_concurrency())
               : static_cast<int>(o.cpus.size());
  }
  return o;
}

}  // namespace

static int Main(int argc, char** argv) {
  const auto o = Parse(argc, argv);
  sdb::bench::InitEngine();
  if (!o.object_cache) {
    Db().GetObjectCache().SetMaxMemory(0);
  }
  const auto jobs = ListJobs(o);
  std::fprintf(stderr, "codec_lab: %zu columns, %zu arms, %d workers%s\n",
               jobs.size(), o.arms.size(), o.jobs, o.timed ? ", timed" : "");
  Output out{o.out};
  std::atomic_size_t next{0};
  std::atomic_size_t done{0};
  std::vector<std::thread> workers;
  for (int w = 0; w < o.jobs; ++w) {
    workers.emplace_back([&, w] {
      if (!o.cpus.empty()) {
        Pin(o.cpus[static_cast<size_t>(w) % o.cpus.size()]);
      }
      for (auto i = next.fetch_add(1); i < jobs.size(); i = next.fetch_add(1)) {
        RunJob(jobs[i], o, out);
        const auto n = done.fetch_add(1) + 1;
        if (n % 50 == 0 || n == jobs.size()) {
          std::fprintf(stderr, "codec_lab: %zu/%zu columns\n", n, jobs.size());
        }
      }
    });
  }
  for (auto& worker : workers) {
    worker.join();
  }
  sdb::bench::StopEngine();
  return 0;
}

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
