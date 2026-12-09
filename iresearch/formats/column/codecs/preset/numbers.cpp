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

#include <algorithm>
#include <duckdb/common/types/vector.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/unified_vector_format.hpp>
#include <duckdb/planner/filter/zonemap_checker.hpp>
#include <duckdb/planner/table_filter_state.hpp>
#include <duckdb/storage/statistics/numeric_stats.hpp>
#include <duckdb/storage/table/column_segment.hpp>
#include <limits>
#include <memory>
#include <type_traits>
#include <vector>

#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/preset/preset.hpp"
#include "iresearch/formats/column/codecs/preset/scratch.hpp"

namespace irs::codecs {
namespace {

using duckdb::idx_t;

constexpr idx_t kWalkedRunRows = 4;
constexpr idx_t kRunBurst = 32;

const preset::AutoParams& ParamsOf(duckdb::CompressionType type,
                                   const duckdb::LogicalType& logical) {
  static const preset::AutoParams kSpeed{1.0,   10.0, {256, 1024, 4096},
                                         false, true, 0.0005};
  static const preset::AutoParams kSize{0.0, 1.0, {256, 1024, 4096}};
  static const preset::AutoParams kSpeedTime{
    1.0, 10.0, {256, 1024, 4096}, false, true, 0.0005, true};
  static const preset::AutoParams kSizeTime{
    0.0, 1.0, {256, 1024, 4096}, false, false, 0, true};
  using enum duckdb::LogicalTypeId;
  const auto id = logical.id();
  const bool time = id == TIMESTAMP || id == TIMESTAMP_TZ ||
                    id == TIMESTAMP_MS || id == TIMESTAMP_SEC ||
                    id == TIMESTAMP_NS;
  if (type == duckdb::CompressionType::COMPRESSION_BEST_SIZE) {
    return time ? kSizeTime : kSize;
  }
  return time ? kSpeedTime : kSpeed;
}

template<typename T, typename V>
void GatherValues(const WriteRows& rows, std::vector<V>& values,
                  duckdb::BaseStatistics& stats) {
  size_t total = 0;
  for (const auto& chunk : rows.chunks) {
    total += chunk.count;
  }
  values.resize(total);
  auto* out = values.data();
  size_t at = 0;
  V last = 0;
  for (const auto& chunk : rows.chunks) {
    duckdb::UnifiedVectorFormat format;
    chunk.data.ToUnifiedFormat(format);
    const auto* source = duckdb::UnifiedVectorFormat::GetData<T>(format);
    const auto count = chunk.count;
    if (count != 0 && !format.sel->IsSet() && format.validity.AllValid()) {
      auto lo = source[0];
      auto hi = source[0];
      bool nan = false;
      for (idx_t i = 0; i < count; ++i) {
        const auto value = source[i];
        out[at + i] = static_cast<V>(value);
        if constexpr (std::is_floating_point_v<T>) {
          nan |= value != value;
        }
        lo = value < lo ? value : lo;
        hi = value > hi ? value : hi;
      }
      stats.SetHasNoNullFast();
      if (nan) {
        for (idx_t i = 0; i < count; ++i) {
          stats.UpdateNumericStats<T>(source[i]);
        }
      } else {
        stats.UpdateNumericStats<T>(lo);
        stats.UpdateNumericStats<T>(hi);
      }
      last = out[at + count - 1];
      at += count;
      continue;
    }
    for (idx_t i = 0; i < count; ++i) {
      const auto idx = format.sel->get_index(i);
      if (!format.validity.RowIsValid(idx)) {
        stats.SetHasNullFast();
        out[at++] = last;
        continue;
      }
      const auto value = source[idx];
      stats.SetHasNoNullFast();
      stats.UpdateNumericStats<T>(value);
      last = static_cast<V>(value);
      out[at++] = last;
    }
  }
}

template<typename T>
bool CompressPreset(const Codec& codec, ColumnDataCheckpointData& data) {
  std::shared_ptr<State> local;
  auto& scratch = preset::ScratchOf(data, local);
  auto& values = scratch.numbers;
  auto stats = duckdb::BaseStatistics::CreateEmpty(data.type);
  GatherValues<T>(data.rows, values, stats);
  auto& bytes = scratch.encoded;
  bytes.clear();
  scratch.ints.plans.clear();
  preset::EncodeIntsAuto(values, ParamsOf(codec.type, data.type), scratch.ints,
                         bytes);
  data.flush(codec, std::move(stats), values.size(), bytes, {});
  return true;
}

template<typename T>
constexpr CompressionFunction kCompress{
  .compress = CompressPreset<T>,
};

bool CompressDouble(const Codec& codec, ColumnDataCheckpointData& data) {
  std::shared_ptr<State> local;
  auto& scratch = preset::ScratchOf(data, local);
  auto& values = scratch.doubles;
  auto stats = duckdb::BaseStatistics::CreateEmpty(data.type);
  GatherValues<double>(data.rows, values, stats);
  auto& bytes = scratch.encoded;
  bytes.clear();
  scratch.ints.plans.clear();
  preset::EncodeFloatsAuto(values, ParamsOf(codec.type, data.type),
                           scratch.ints, bytes);
  data.flush(codec, std::move(stats), values.size(), bytes, {});
  return true;
}

constexpr CompressionFunction kCompressDouble{
  .compress = CompressDouble,
};

struct DoubleScan final : SegmentScanState {
  explicit DoubleScan(duckdb::BufferHandle handle_p, uint64_t rows)
    : handle{std::move(handle_p)} {
    reader.Open(handle.Ptr(), rows);
  }

  duckdb::BufferHandle handle;
  preset::FloatReader reader;
  std::vector<double> wide;
};

std::unique_ptr<SegmentScanState> InitDoubleScan(const ColumnSegment& segment) {
  return std::make_unique<DoubleScan>(segment.Pin(), segment.count);
}

void ScanDouble(const ColumnSegment&, ColumnScanState& state, idx_t scan_count,
                duckdb::Vector& result, idx_t result_offset,
                duckdb::ScanVectorType) {
  state.scan_state->Cast<DoubleScan>().reader.Read(
    state.GetPositionInSegment(),
    {duckdb::FlatVector::GetDataMutable<double>(result) + result_offset,
     scan_count});
}

void SelectDouble(const ColumnSegment&, ColumnScanState& state,
                  idx_t vector_count, duckdb::Vector& result,
                  idx_t result_offset, const duckdb::SelectionVector& sel,
                  idx_t sel_count, duckdb::ScanVectorType) {
  auto& scan = state.scan_state->Cast<DoubleScan>();
  const auto start = state.GetPositionInSegment();
  auto* out =
    duckdb::FlatVector::GetDataMutable<double>(result) + result_offset;
  if (sel_count * 16 < vector_count) {
    for (idx_t i = 0; i < sel_count; ++i) {
      out[i] = scan.reader.Get(start + sel.get_index(i));
    }
    return;
  }
  scan.wide.resize(vector_count);
  scan.reader.Read(start, scan.wide);
  for (idx_t i = 0; i < sel_count; ++i) {
    out[i] = scan.wide[sel.get_index(i)];
  }
}

void FilterDouble(const ColumnSegment& segment, ColumnScanState& state,
                  idx_t vector_count, duckdb::Vector& result,
                  duckdb::SelectionVector& sel, idx_t& sel_count,
                  const duckdb::TableFilter&,
                  duckdb::TableFilterState& filter_state) {
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  ScanDouble(segment, state, vector_count, result, 0,
             duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
  FilterRows(sel, result, filter_state, vector_count, sel_count);
}

struct DoubleFetch final : SegmentScanState {
  DoubleFetch(const duckdb::BufferHandle& handle, uint64_t rows) {
    reader.Open(handle.Ptr(), rows);
  }

  preset::FloatReader reader;
  std::vector<uint32_t> sorted;
  std::vector<double> values;
};

void FetchDoubles(const ColumnSegment& segment, ColumnFetchState& state,
                  const idx_t* rows, idx_t count, duckdb::Vector& result,
                  const duckdb::SelectionVector& result_sel,
                  idx_t result_offset) {
  auto& fetch = state.GetOrCreateSegmentState<DoubleFetch>([&] {
    return std::make_unique<DoubleFetch>(state.GetOrInsertHandle(segment),
                                         segment.count);
  });
  auto* data = duckdb::FlatVector::GetDataMutable<double>(result);
  if (count == 1 || !std::is_sorted(rows, rows + count)) {
    for (idx_t i = 0; i < count; ++i) {
      data[result_offset + result_sel.get_index(i)] = fetch.reader.Get(rows[i]);
    }
    return;
  }
  fetch.sorted.resize(count);
  fetch.values.resize(count);
  for (idx_t i = 0; i < count; ++i) {
    fetch.sorted[i] = static_cast<uint32_t>(rows[i]);
  }
  fetch.reader.Gather(fetch.sorted, fetch.values);
  for (idx_t i = 0; i < count; ++i) {
    data[result_offset + result_sel.get_index(i)] = fetch.values[i];
  }
}

duckdb::InsertionOrderPreservingMap<std::string> DoubleInfo(
  const ColumnSegment& segment) {
  auto handle = segment.Pin();
  duckdb::InsertionOrderPreservingMap<std::string> info;
  info["encoding"] = preset::DescribeFloats(handle.Ptr());
  return info;
}

constexpr DecompressionFunction kDoubleDecompression{
  .init_scan = InitDoubleScan,
  .scan = ScanDouble,
  .select = SelectDouble,
  .filter = FilterDouble,
  .fetch_rows = FetchDoubles,
  .get_segment_info = DoubleInfo,
};

template<duckdb::CompressionType kType>
constexpr Codec kDoubles{
  .type = kType,
  .compression = {&kCompressDouble, 1},
  .decompression = kDoubleDecompression,
};

struct NumberScan final : SegmentScanState {
  explicit NumberScan(duckdb::BufferHandle handle_p, uint64_t rows)
    : handle{std::move(handle_p)} {
    reader.Open(handle.Ptr(), rows);
  }

  duckdb::Vector& Runs(const duckdb::LogicalType& type) {
    if (!runs) [[unlikely]] {
      run_values.resize(STANDARD_VECTOR_SIZE);
      run_ends.resize(STANDARD_VECTOR_SIZE);
      runs = duckdb::make_uniq<duckdb::Vector>(
        type, reinterpret_cast<duckdb::data_ptr_t>(run_values.data()),
        STANDARD_VECTOR_SIZE);
    }
    return *runs;
  }

  duckdb::BufferHandle handle;
  preset::IntReader reader;
  std::vector<int64_t> wide;
  duckdb::unique_ptr<duckdb::BaseStatistics> bounds;
  std::vector<uint64_t> run_values;
  std::vector<uint32_t> run_ends;
  duckdb::unique_ptr<duckdb::Vector> runs;
};

std::unique_ptr<SegmentScanState> InitScan(const ColumnSegment& segment) {
  return std::make_unique<NumberScan>(segment.Pin(), segment.count);
}

template<typename T>
void ReadRows(NumberScan& scan, uint64_t start, idx_t count, T* out) {
  scan.reader.ReadAs<T>(start, {out, count}, scan.wide);
}

template<typename T>
void Scan(const ColumnSegment&, ColumnScanState& state, idx_t scan_count,
          duckdb::Vector& result, idx_t result_offset, duckdb::ScanVectorType) {
  ReadRows(state.scan_state->Cast<NumberScan>(), state.GetPositionInSegment(),
           scan_count,
           duckdb::FlatVector::GetDataMutable<T>(result) + result_offset);
}

template<typename T>
void Select(const ColumnSegment&, ColumnScanState& state, idx_t vector_count,
            duckdb::Vector& result, idx_t result_offset,
            const duckdb::SelectionVector& sel, idx_t sel_count,
            duckdb::ScanVectorType) {
  auto& scan = state.scan_state->Cast<NumberScan>();
  const auto start = state.GetPositionInSegment();
  auto* out = duckdb::FlatVector::GetDataMutable<T>(result) + result_offset;
  if (sel_count * 16 < vector_count) {
    for (idx_t i = 0; i < sel_count; ++i) {
      out[i] = static_cast<T>(scan.reader.Get(start + sel.get_index(i)));
    }
    return;
  }
  scan.wide.resize(vector_count);
  scan.reader.Read(start, scan.wide);
  for (idx_t i = 0; i < sel_count; ++i) {
    out[i] = static_cast<T>(scan.wide[sel.get_index(i)]);
  }
}

template<typename T>
duckdb::FilterPropagateResult Verdict(const ColumnSegment& segment,
                                      NumberScan& scan, uint64_t start,
                                      idx_t count,
                                      duckdb::TableFilterState& filter_state) {
  using enum duckdb::FilterPropagateResult;
  if constexpr (std::is_same_v<T, uint64_t>) {
    return NO_PRUNING_POSSIBLE;
  } else {
    const auto& checker =
      *filter_state.Cast<duckdb::ExpressionFilterState>().zonemap_checker;
    int64_t lo = 0;
    int64_t hi = 0;
    if (!checker.IsFullyCompiled() ||
        !scan.reader.Bounds(start, count, lo, hi)) {
      return NO_PRUNING_POSSIBLE;
    }
    if (!scan.bounds) {
      scan.bounds =
        duckdb::NumericStats::CreateEmpty(segment.stats.GetType()).ToUnique();
      scan.bounds->SetHasNoNullFast();
    }
    constexpr auto kMin = static_cast<int64_t>(std::numeric_limits<T>::min());
    constexpr auto kMax = static_cast<int64_t>(std::numeric_limits<T>::max());
    duckdb::NumericStats::SetMin<T>(*scan.bounds,
                                    static_cast<T>(std::clamp(lo, kMin, kMax)));
    duckdb::NumericStats::SetMax<T>(*scan.bounds,
                                    static_cast<T>(std::clamp(hi, kMin, kMax)));
    return checker.Check(*scan.bounds, nullptr);
  }
}

template<typename T>
bool FilterRuns(NumberScan& scan, uint64_t start, idx_t count,
                duckdb::Vector& result, duckdb::SelectionVector& sel,
                idx_t& sel_count, duckdb::TableFilterState& filter_state) {
  auto& vector = scan.Runs(result.GetType());
  auto* values = reinterpret_cast<T*>(scan.run_values.data());
  auto* ends = scan.run_ends.data();
  const auto runs = scan.reader.RunsIn<T>(
    start, count, {values, count / kWalkedRunRows}, {ends, count});
  if (runs == 0) {
    return false;
  }
  duckdb::SelectionVector accepted;
  idx_t accepted_count = runs;
  duckdb::ColumnSegment::FilterSelection(accepted, vector, filter_state, runs,
                                         accepted_count);
  auto* out = duckdb::FlatVector::GetDataMutable<T>(result);
  auto* picked = sel.data();
  const bool every_row = sel_count == count;
  const idx_t burst_end = count >= kRunBurst ? count - kRunBurst + 1 : 0;
  idx_t kept = 0;
  idx_t next = 0;
  for (idx_t i = 0; i < accepted_count; ++i) {
    const auto run = accepted.get_index(i);
    const idx_t begin = run == 0 ? 0 : ends[run - 1];
    const idx_t end = ends[run];
    const auto value = values[run];
    idx_t filled = 0;
    if (begin < burst_end) {
      for (; filled < kRunBurst; ++filled) {
        out[begin + filled] = value;
      }
    }
    if (begin + filled < end) {
      std::fill(out + begin + filled, out + end, value);
    }
    if (every_row) {
      idx_t listed = 0;
      if (begin < burst_end) {
        for (; listed < kRunBurst; ++listed) {
          picked[kept + listed] = static_cast<duckdb::sel_t>(begin + listed);
        }
      }
      for (; begin + listed < end; ++listed) {
        picked[kept + listed] = static_cast<duckdb::sel_t>(begin + listed);
      }
      kept += end - begin;
      continue;
    }
    while (next < sel_count && sel.get_index(next) < begin) {
      ++next;
    }
    for (; next < sel_count && sel.get_index(next) < end; ++next) {
      sel.set_index(kept++, sel.get_index(next));
    }
  }
  sel_count = kept;
  return true;
}

template<typename T>
void Filter(const ColumnSegment& segment, ColumnScanState& state,
            idx_t vector_count, duckdb::Vector& result,
            duckdb::SelectionVector& sel, idx_t& sel_count,
            const duckdb::TableFilter&,
            duckdb::TableFilterState& filter_state) {
  using enum duckdb::FilterPropagateResult;
  auto& scan = state.scan_state->Cast<NumberScan>();
  const auto verdict = Verdict<T>(segment, scan, state.GetPositionInSegment(),
                                  vector_count, filter_state);
  if (verdict == FILTER_ALWAYS_FALSE || verdict == FILTER_FALSE_OR_NULL) {
    sel_count = 0;
    return;
  }
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  if (verdict != FILTER_ALWAYS_TRUE &&
      FilterRuns<T>(scan, state.GetPositionInSegment(), vector_count, result,
                    sel, sel_count, filter_state)) {
    return;
  }
  Scan<T>(segment, state, vector_count, result, 0,
          duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
  if (verdict == FILTER_ALWAYS_TRUE) {
    return;
  }
  FilterRows(sel, result, filter_state, vector_count, sel_count);
}

struct NumberFetch final : SegmentScanState {
  NumberFetch(const duckdb::BufferHandle& handle, uint64_t rows) {
    reader.Open(handle.Ptr(), rows);
  }

  preset::IntReader reader;
  std::vector<uint32_t> sorted;
  std::vector<int64_t> values;
};

template<typename T>
void FetchRows(const ColumnSegment& segment, ColumnFetchState& state,
               const idx_t* rows, idx_t count, duckdb::Vector& result,
               const duckdb::SelectionVector& result_sel, idx_t result_offset) {
  auto& fetch = state.GetOrCreateSegmentState<NumberFetch>([&] {
    return std::make_unique<NumberFetch>(state.GetOrInsertHandle(segment),
                                         segment.count);
  });
  auto* data = duckdb::FlatVector::GetDataMutable<T>(result);
  const bool sorted = std::is_sorted(rows, rows + count);
  if (count == 1 || !sorted) {
    for (idx_t i = 0; i < count; ++i) {
      data[result_offset + result_sel.get_index(i)] =
        static_cast<T>(fetch.reader.Get(rows[i]));
    }
    return;
  }
  fetch.sorted.resize(count);
  fetch.values.resize(count);
  for (idx_t i = 0; i < count; ++i) {
    fetch.sorted[i] = static_cast<uint32_t>(rows[i]);
  }
  fetch.reader.Gather(fetch.sorted, fetch.values);
  for (idx_t i = 0; i < count; ++i) {
    data[result_offset + result_sel.get_index(i)] =
      static_cast<T>(fetch.values[i]);
  }
}

duckdb::InsertionOrderPreservingMap<std::string> SegmentInfo(
  const ColumnSegment& segment) {
  auto handle = segment.Pin();
  duckdb::InsertionOrderPreservingMap<std::string> info;
  info["encoding"] = preset::DescribeInts(handle.Ptr());
  return info;
}

template<typename T>
constexpr DecompressionFunction kDecompression{
  .init_scan = InitScan,
  .scan = Scan<T>,
  .select = Select<T>,
  .filter = Filter<T>,
  .fetch_rows = FetchRows<T>,
  .get_segment_info = SegmentInfo,
};

template<typename T, duckdb::CompressionType kType>
constexpr Codec kNumbers{
  .type = kType,
  .compression = {&kCompress<T>, 1},
  .decompression = kDecompression<T>,
};

template<duckdb::CompressionType kType>
const Codec* NumbersOf(duckdb::PhysicalType physical) {
  using duckdb::PhysicalType;
  switch (physical) {
    case PhysicalType::INT8:
      return &kNumbers<int8_t, kType>;
    case PhysicalType::INT16:
      return &kNumbers<int16_t, kType>;
    case PhysicalType::INT32:
      return &kNumbers<int32_t, kType>;
    case PhysicalType::INT64:
      return &kNumbers<int64_t, kType>;
    case PhysicalType::UINT8:
      return &kNumbers<uint8_t, kType>;
    case PhysicalType::UINT16:
      return &kNumbers<uint16_t, kType>;
    case PhysicalType::UINT32:
      return &kNumbers<uint32_t, kType>;
    case PhysicalType::UINT64:
      return &kNumbers<uint64_t, kType>;
    case PhysicalType::DOUBLE:
      return &kDoubles<kType>;
    default:
      return nullptr;
  }
}

}  // namespace

const Codec* PresetCodec(duckdb::CompressionType type,
                         duckdb::PhysicalType physical) {
  if (physical == duckdb::PhysicalType::VARCHAR) {
    return PresetTextCodec(type);
  }
  return type == duckdb::CompressionType::COMPRESSION_BEST_SIZE
           ? NumbersOf<duckdb::CompressionType::COMPRESSION_BEST_SIZE>(physical)
           : NumbersOf<duckdb::CompressionType::COMPRESSION_BEST_SPEED>(
               physical);
}

}  // namespace irs::codecs
