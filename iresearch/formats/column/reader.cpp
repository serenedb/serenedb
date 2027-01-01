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

#include "iresearch/formats/column/reader.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <span>
#include <utility>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/codecs/row_masks.hpp"
#include "iresearch/formats/column/filter/state.hpp"
#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/patch.hpp"
#include "iresearch/formats/column/run_window.hpp"
#include "iresearch/formats/column/variant_reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/io/buffer/handle.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/files/page_residency.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/array.hpp"
#include "iresearch/types/statistics/list.hpp"
#include "iresearch/types/statistics/struct.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/bitset.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/lower_bound.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace irs {
namespace {

using codecs::Kind;

constexpr uint64_t kTrustedRunBytes = 256 * duckdb::PageResidency::kPageSize;
constexpr size_t kBlocksAhead = 32;
constexpr duckdb::idx_t kSlicedShare = 8;

bool BytesInMemory(const duckdb::InputFile& file, uint64_t offset,
                   uint64_t size) noexcept {
  return file.IsPaged()
           ? duckdb::PageResidency::IsResident(file.Data() + offset, size)
           : file.IsResident(offset, size);
}

bool IsWarm(const duckdb::InputFile& file,
            std::span<const duckdb::FileRange> ranges) noexcept {
  return absl::c_all_of(ranges, [&](const auto& range) {
    return range.size == 0 || file.Warm(range.offset, range.size) == range.size;
  });
}

duckdb::ValidityMask& ResetAllValid(duckdb::Vector& v, duckdb::idx_t count) {
  v.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto& mask = duckdb::FlatVector::ValidityMutable(v);
  if (mask.CanHaveNull()) {
    mask.SetAllValid(count);
  }
  return mask;
}

duckdb::idx_t RowsLeft(const ColumnReader::ScanState& s) noexcept {
  return (s.window.end - s.window.begin) - s.st.offset_in_column;
}

void Advance(ColumnReader::ScanState& s, duckdb::idx_t rows) noexcept {
  s.st.offset_in_column += rows;
}

bool Opened(const ColumnReader::ScanState& s) noexcept {
  return s.opened_block == s.window.block;
}

duckdb::Vector& Scratch(ColumnReader::ScanState& s,
                        const duckdb::LogicalType& type) {
  if (!s.scanned || s.scanned->vector.GetType() != type) {
    s.scanned = std::make_unique<ColumnReader::VectorScratch>(type);
  }
  return s.scanned->Reset();
}

}  // namespace

struct ListRun {
  uint64_t begin = 0;
  uint64_t end = 0;
};

struct ListDictionary {
  uint64_t begin = 0;
  uint64_t end = 0;
  uint64_t missed_block = 0;
  uint64_t oversized_block = 0;
  uint64_t ends_block = 0;
  uint64_t ends_base = 0;
  uint64_t ends_begin = 0;
  uint64_t ends_end = 0;
  std::shared_ptr<duckdb::DictionaryEntry> lists;
  bitset decoded;
  std::vector<uint32_t> ranks;
  std::vector<ListRun> runs;
  ScratchVector<uint64_t> ends;
};

struct ListScanState {
  uint64_t last_offset = 0;
  std::unique_ptr<ColumnReader::VectorScratch> codes;
  std::unique_ptr<ColumnReader::VectorScratch> ends;
  ListDictionary dictionary;
  std::vector<duckdb::sel_t> picked;
  duckdb::SelectionVector sel;
};

ColumnBlockMeta ColumnBlockMeta::Copy() const {
  return {
    .statistics = statistics.Copy(),
    .tuple_count = tuple_count,
    .file_offset = file_offset,
    .byte_size = byte_size,
    .front_size = front_size,
    .list = list,
    .codec = codec,
    .shared_offset = shared_offset,
    .shared_size = shared_size,
    .source_offset = source_offset,
    .source_size = source_size,
  };
}

ColumnReader::ScanState::ScanState() = default;
ColumnReader::ScanState::ScanState(ScanState&&) noexcept = default;
ColumnReader::ScanState& ColumnReader::ScanState::operator=(
  ScanState&& other) noexcept {
  // The segments hold block handles registered in ctx (a ReadContext is their
  // block manager), and a handle unregisters itself from it when destroyed.
  // Member-wise assignment would release ctx first, so the old state is
  // destroyed in destructor order (segments before ctx) before taking the new.
  if (this != &other) {
    std::destroy_at(this);
    std::construct_at(this, std::move(other));
  }
  return *this;
}
ColumnReader::ScanState::~ScanState() = default;

ColumnReader::ColumnReader(field_id id, duckdb::LogicalType type,
                           std::span<const ColumnBlockMeta> segments,
                           std::unique_ptr<ColumnReader> validity,
                           std::vector<std::unique_ptr<ColumnReader>> children)
  : _type{std::move(type)},
    _validity{std::move(validity)},
    _validity_view{_validity.get()},
    _children{std::move(children)},
    _array_size{_type.id() == duckdb::LogicalTypeId::ARRAY
                  ? duckdb::ArrayType::GetSize(_type)
                  : 0},
    _id{id},
    _segments{segments} {
  _touched = std::make_unique<std::atomic<bool>[]>(_segments.size());
  auto stats = duckdb::BaseStatistics::CreateEmpty(
    _segments.empty() ? _type : _segments.front().statistics.GetType());
  _offsets.reserve(_segments.size() + 1);
  _offsets.push_back(0);
  for (const auto& m : _segments) {
    _row_count += m.tuple_count;
    _offsets.push_back(_row_count);
    stats.Merge(m.statistics);
  }
  FinishStats(std::move(stats));
}

void ColumnReader::FinishStats(duckdb::BaseStatistics stats) {
  const bool blocks_count_rows = _children.empty() && !_segments.empty();
  if (!blocks_count_rows && _validity) {
    const auto& validity = _validity->MergedStatistics();
    stats.SetCounts(validity.NullCount(), validity.ValueCount());
  } else if (!blocks_count_rows) {
    stats.SetCounts(0, _row_count);
  }
  _stats = stats.ToUnique();
}

uint64_t ColumnReader::RowGroupEnd(uint64_t row) const noexcept {
  SDB_ASSERT(row < _row_count);
  return Locate(row).end;
}

BlockWindow ColumnReader::Locate(uint64_t row,
                                 BlockWindow hint) const noexcept {
  SDB_ASSERT(!_segments.empty(), "Locate on a column without own blocks");
  if (hint.end != 0) {
    if (row >= hint.begin && row < hint.end) {
      return hint;
    }
    const auto next = hint.block + 1;
    if (next < _segments.size() && row >= _offsets[next] &&
        row < _offsets[next + 1]) {
      return BlockWindow{next, _offsets[next], _offsets[next + 1]};
    }
  }
  SDB_ASSERT(row < _row_count);
  const auto it =
    BranchlessPartitionPoint(_offsets.data(), _offsets.size(),
                             [row](uint64_t offset) { return offset <= row; });
  const auto rg = static_cast<size_t>(it - _offsets.data()) - 1;
  return BlockWindow{rg, _offsets[rg], _offsets[rg + 1]};
}

uint64_t ColumnReader::CollectBlocks(
  uint64_t first, uint64_t last, const ScanColumn& column,
  std::vector<duckdb::FileRange>& out) const {
  auto end = std::numeric_limits<uint64_t>::max();
  if (!_segments.empty() && first < _row_count) {
    const auto from = Locate(first).block;
    const auto to = Locate(std::min(last, _row_count - 1)).block;
    auto shared = std::numeric_limits<uint64_t>::max();
    for (auto block = from; block <= to; ++block) {
      const auto& m = _segments[block];
      if (m.shared_size != 0 && m.shared_offset != shared &&
          !ReadsFront(block, column, nullptr)) {
        shared = m.shared_offset;
        out.push_back({.offset = shared, .size = m.shared_size});
      }
      absl::c_copy_if(RangesOf(block, column, nullptr, false),
                      std::back_inserter(out),
                      [](const auto& range) { return range.size != 0; });
    }
    end = _offsets[to + 1];
  }
  if (_validity) {
    end = std::min(end, _validity->CollectBlocks(first, last, {}, out));
  }
  return end;
}

bool ColumnReader::NextSegment(BlockWindow& w) const noexcept {
  const auto next = w.block + 1;
  if (next >= _segments.size()) {
    return false;
  }
  w.block = next;
  w.begin = _offsets[next];
  w.end = _offsets[next + 1];
  return true;
}

std::unique_ptr<codecs::ColumnSegment> ColumnReader::Open(
  size_t block, ReadContext& ctx, const ScanColumn& column, ScanState* s,
  bool lists) const {
  const auto& m = _segments[block];
  const auto& codec = *m.codec;
  const auto output = column.ForBlock(m.statistics);
  auto segment = std::make_unique<codecs::ColumnSegment>(codecs::ColumnSegment{
    .function = codec.Functions(output.Output()),
    .type = m.statistics.GetType(),
    .stats = m.statistics,
    .ctx = ctx,
    .column = output,
    .count = m.tuple_count,
    .size = m.byte_size,
    .kind = codec.kind,
    .list = m.list,
    .lists_source = m.ListsSource(),
    .shared_offset = m.shared_offset,
    .shared_size = m.shared_size,
    .source_size = m.source_size,
  });
  if (m.byte_size == 0) {
    if (codec.kind != Kind::Constant && codec.kind != Kind::Nulls)
      [[unlikely]] {
      codecs::ThrowCorrupted("column", "no bytes");
    }
    return segment;
  }
  Readahead(block, ctx, column, s, lists);
  if (s) {
    s->last_block = block;
  }
  auto& slot = segment->cache_slot;
  slot.cache_id = _cache_id;
  slot.file_offset = m.file_offset;
  slot.touched = &_touched[block];
  slot.paired_touches = ctx.PairedTouches(_id);
  slot.cache = ctx.Cache();
  if (segment->function.reads_front) {
    segment->size = m.front_size;
    segment->block =
      ctx.RegisterPart(PartUse::Front, m.file_offset, m.front_size);
  } else {
    segment->block =
      ctx.RegisterColBlock(m.file_offset, m.byte_size, SlackBehind(block));
  }
  if (m.source_size != 0) {
    segment->source =
      ctx.RegisterPart(PartUse::Source, m.source_offset, m.source_size);
  }
  return segment;
}

ColumnReader::PartRanges ColumnReader::RangesOf(size_t block,
                                                const ScanColumn& column,
                                                const ScanState* s,
                                                bool lists) const noexcept {
  const auto& m = _segments[block];
  if (m.byte_size == 0) {
    return {};
  }
  const auto slack = SlackBehind(block);
  if (lists && m.list.size != 0) {
    const auto part = m.ListsSource() ? m.source_offset : m.file_offset;
    return {{{part + m.list.begin, m.list.end - m.list.begin + slack}}};
  }
  const auto bytes =
    ReadsFront(block, column, s) ? m.front_size : m.byte_size;
  return {{{m.file_offset, bytes + slack}, {m.source_offset, m.source_size}}};
}

void ColumnReader::Readahead(size_t block, ReadContext& ctx,
                             const ScanColumn& column, ScanState* s,
                             bool lists) const noexcept {
  const auto* file = ctx.File();
  if (ctx.RandomAccess() || !file || (s && block < s->advised_end)) {
    return;
  }
  lists = lists && file->IsPaged();
  if (!s) {
    for (const auto& range : RangesOf(block, column, s, lists)) {
      file->Hint(range.offset, range.size);
    }
    if (const auto& m = _segments[block];
        m.shared_size != 0 && !ReadsFront(block, column, s)) {
      file->Hint(m.shared_offset, m.shared_size);
    }
    return;
  }
  const bool sequential = block != 0 && s->last_block + 1 == block;
  const auto last = sequential ? _segments.size() : block + 1;
  s->advised_end = InMemoryUntil(block, last, *file, *s, lists);
  if (s->advised_end == block) {
    AskAhead(last, *file, *s, lists);
  }
}

size_t ColumnReader::InMemoryUntil(size_t block, size_t last,
                                   const duckdb::InputFile& file,
                                   const ScanState& s,
                                   bool lists) const noexcept {
  const auto ranges_of = [&](size_t b) {
    return RangesOf(b, s.column, &s, lists);
  };
  const auto bytes_of = [](const PartRanges& ranges) {
    return ranges.front().size + ranges.back().size;
  };
  const auto first = ranges_of(block);
  const auto first_bytes = bytes_of(first);
  if (first_bytes <= kTrustedRunBytes && IsWarm(file, first)) {
    auto end = block + 1;
    auto tail = block;
    for (auto budget = kTrustedRunBytes - first_bytes; end != last; ++end) {
      const auto next = ranges_of(end);
      const auto bytes = bytes_of(next);
      if (bytes > budget || !IsWarm(file, next)) {
        break;
      }
      budget -= bytes;
      if (bytes != 0) {
        tail = end;
      }
    }
    const auto [offset, size] = ranges_of(tail).front();
    if (BytesInMemory(file, first.front().offset, 1) &&
        BytesInMemory(file, offset + size - SlackBehind(tail) - 1, 1)) {
      return end;
    }
    if (file.IsPaged()) {
      duckdb::PageResidency::Invalidate();
    }
  }
  if (absl::c_all_of(first, [&](const auto& range) {
        return range.size == 0 || BytesInMemory(file, range.offset, range.size);
      })) {
    for (const auto& range : first) {
      file.MarkWarm(range.offset, range.size);
    }
    return block + 1;
  }
  if (file.IsPaged() && IsWarm(file, first)) {
    duckdb::PageResidency::Invalidate();
  }
  return block;
}

void ColumnReader::AskAhead(size_t last, const duckdb::InputFile& file,
                            ScanState& s, bool lists) const noexcept {
  constexpr uint64_t kPage = duckdb::PageResidency::kPageSize;
  containers::SmallVector<duckdb::FileRange, kBlocksAhead> ahead;
  const auto read = [&](const duckdb::FileRange& range) {
    if (range.size == 0) {
      return;
    }
    if (file.IsMapped() && !ahead.empty()) {
      auto& before = ahead.back();
      const auto reached = before.offset + before.size;
      if (range.offset + kPage > reached && range.offset < reached + kPage) {
        before.size =
          std::max(reached, range.offset + range.size) - before.offset;
        return;
      }
    }
    ahead.push_back(range);
  };
  auto& b = s.advised_end;
  const bool one = b + 1 == last;
  auto shared = std::numeric_limits<uint64_t>::max();
  uint64_t bytes = 0;
  do {
    const auto& m = _segments[b];
    if (m.shared_size != 0 && m.shared_offset != shared &&
        !ReadsFront(b, s.column, &s)) {
      shared = m.shared_offset;
      read({.offset = shared, .size = m.shared_size});
    }
    uint64_t asked = 0;
    for (const auto& range : RangesOf(b, s.column, &s, lists)) {
      read(range);
      asked += range.size;
    }
    bytes += std::max(asked, kPage);
    ++b;
  } while (b != last && bytes < duckdb::InputFile::MAX_HINT);
  if (file.IsMapped()) {
    for (const auto& [offset, size] : ahead) {
      file.Prefetch(offset, size);
    }
  } else if (one) {
    file.Prefetch(ahead);
  } else {
    file.Hint(ahead);
  }
}

bool ColumnReader::ReadsFront(size_t block, const ScanColumn& column,
                              const ScanState* s) const noexcept {
  return Functions(block, column).reads_front &&
         (!s || !s->projected || Functions(block, *s->projected).reads_front);
}

uint64_t ColumnReader::SlackBehind(size_t block) const noexcept {
  const auto& m = _segments[block];
  const bool values_only =
    m.codec->kind == Kind::Plain &&
    m.byte_size == m.tuple_count * duckdb::GetTypeIdSize(_type.InternalType());
  return values_only ? 0 : encoding::kReadSlack;
}

ColumnReader::ScanState ColumnReader::InitScan(
  std::shared_ptr<ReadContext> ctx) const {
  ScanState s;
  s.ctx = std::move(ctx);
  if (!_segments.empty()) {
    s.window = BlockWindow{0, _offsets[0], _offsets[1]};
  }
  s.child_states.reserve(_children.size() + 1);
  s.child_states.push_back(_validity ? _validity->InitScan(s.ctx)
                                     : ScanState{});
  for (const auto& child : _children) {
    s.child_states.push_back(child->InitScan(s.ctx));
  }
  return s;
}

namespace {

void ShareState(ColumnReader::ScanState& s, codecs::ColumnSegment& segment) {
  if (segment.shared_size == 0) {
    return;
  }
  if (!s.shared_state) {
    s.shared_state = std::make_unique<codecs::SharedScanState>();
  }
  segment.shared_state = s.shared_state.get();
}

double BlockShare(const ColumnReader::ScanState& s) noexcept {
  return static_cast<double>(s.st.rows_read) /
         std::max<uint64_t>(1, s.segments.back()->count);
}

}  // namespace

double ReadShare(const ColumnReader::ScanState& s) noexcept {
  return s.segments.empty() ? s.read_share
                            : std::max(s.read_share, BlockShare(s));
}

void ColumnReader::OpenScanSegment(ScanState& s) const {
  const auto share = ReadShare(s);
  if (!s.segments.empty()) {
    s.read_share = BlockShare(s);
  }
  if (s.st.scan_state) {
    s.st.previous_states.emplace_back(std::move(s.st.scan_state));
  }
  auto& segment =
    *s.segments.emplace_back(Open(s.window.block, *s.ctx, s.column, &s));
  ShareState(s, segment);
  s.opened_block = s.window.block;
  s.st.scan_state = segment.function.init_scan(segment);
  s.st.rows_read = 0;
  s.st.rows_expected = static_cast<uint64_t>(share * segment.count);
}

void ColumnReader::BeginScanVector(ScanState& s) const {
  if (RowsLeft(s) == 0 && NextSegment(s.window)) {
    s.st.offset_in_column = 0;
  }
  if (!Opened(s)) {
    OpenScanSegment(s);
  }
}

namespace {

bool HasRetired(const ColumnReader::ScanState& s) noexcept {
  return !s.st.previous_states.empty() || !s.retired_states.empty() ||
         s.segments.size() > 1;
}

IRS_NO_INLINE void DropRetired(ColumnReader::ScanState& s) {
  s.st.previous_states.clear();
  s.retired_states.clear();
  if (s.segments.size() > 1) {
    s.segments.erase(s.segments.begin(), s.segments.end() - 1);
  }
}

}  // namespace

void ColumnReader::NewOutputVector(ScanState& s) const {
  if (HasRetired(s)) [[unlikely]] {
    DropRetired(s);
  }
  if (_validity) {
    _validity->ColumnReader::NewOutputVector(s.child_states[0]);
  }
  for (size_t i = 0; i < _children.size(); ++i) {
    _children[i]->NewOutputVector(s.child_states[i + 1]);
  }
}

duckdb::ScanVectorType ColumnReader::GetVectorScanType(
  ScanState& s, duckdb::idx_t count, duckdb::Vector& result) const {
  if (result.GetVectorType() != duckdb::VectorType::FLAT_VECTOR) {
    return duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR;
  }
  auto rows = RowsLeft(s);
  if (rows == 0 && s.window.block + 1 < _segments.size()) {
    rows = _segments[s.window.block + 1].tuple_count;
  }
  return rows < count ? duckdb::ScanVectorType::SCAN_FLAT_VECTOR
                      : duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR;
}

duckdb::idx_t ColumnReader::ScanVector(ScanState& s, duckdb::Vector& result,
                                       duckdb::idx_t remaining,
                                       duckdb::ScanVectorType scan_type,
                                       duckdb::idx_t base_result_offset) const {
  BeginScanVector(s);
  const auto initial = remaining;
  while (remaining > 0) {
    const auto scan_count = std::min<duckdb::idx_t>(remaining, RowsLeft(s));
    const auto result_offset = base_result_offset + (initial - remaining);
    if (scan_count > 0) {
      const auto& segment = *s.segments.back();
      SDB_ASSERT(scan_type == duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR
                   ? result_offset == 0
                   : result.GetVectorType() == duckdb::VectorType::FLAT_VECTOR);
      segment.function.scan(segment, s.st, scan_count, result, result_offset,
                            scan_type);
      s.st.offset_in_column += scan_count;
      s.st.rows_read += scan_count;
      remaining -= scan_count;
    }
    if (remaining > 0) {
      if (!NextSegment(s.window)) {
        break;
      }
      s.st.offset_in_column = 0;
      OpenScanSegment(s);
    }
  }
  return initial - remaining;
}

duckdb::idx_t ColumnReader::Scan(ScanState& s, duckdb::Vector& result,
                                 duckdb::idx_t count) const {
  NewOutputVector(s);
  return ScanVector(s, result, count, GetVectorScanType(s, count, result));
}

void ColumnReader::OpenAt(ScanState& s, uint64_t row) const {
  NewOutputVector(s);
  s.window = Locate(row, s.window);
  s.st.offset_in_column = row - s.window.begin;
  BeginScanVector(s);
}

std::optional<codecs::DistinctScan> ColumnReader::DistinctValues(
  ScanState& s, uint64_t row, uint64_t end, duckdb::idx_t most,
  duckdb::TableFilterState* filter_state, duckdb::Vector& result) const {
  const auto window = Locate(row, s.window);
  codecs::DistinctScan scanned;
  if (HoldsOneValue(window.block)) {
    OpenAt(s, row);
    const auto& segment = *s.segments.back();
    segment.function.scan(segment, s.st, 1, result, 0,
                          duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
    scanned = {.values = 1, .rows = end - row};
  } else {
    auto& listed = s.distinct->listed;
    if (!listed.values || listed.block != window.block) {
      if (row != window.begin || end != window.end) {
        return std::nullopt;
      }
      listed.values.reset();
      listed.segment = Open(window.block, *s.ctx, s.column, &s, true);
      ShareState(s, *listed.segment);
      listed.values = listed.segment->function.open_list(*listed.segment);
      listed.block = window.block;
    }
    scanned = listed.segment->function.list_values(
      *listed.segment, *listed.values, most, filter_state, result);
    if (scanned.rows != 0) {
      listed.values.reset();
    }
  }
  if (filter_state && !scanned.filtered) {
    duckdb::SelectionVector passed;
    auto kept = scanned.values;
    filter_state->executor->FilterSelection(passed, result, scanned.values,
                                            kept);
    if (kept != scanned.values) {
      duckdb::FlatVector::SetSize(result, scanned.values);
      result.Slice(passed, kept);
      scanned.values = kept;
    }
  }
  return scanned;
}

void ColumnReader::MarkChanges(ScanState& s, RunWindow& window) const {
  if (!s.distinct->changes) {
    s.distinct->changes = std::make_unique<ColumnChanges>();
  }
  auto& changes = *s.distinct->changes;
  OpenAt(s, window.Row());
  const auto& segment = *s.segments.back();
  const auto rows = window.Rows();
  const auto words = window.Words();
  const auto same_until = segment.function.mark_changes(segment, s.st, rows,
                                                        changes.values.data());
  window.StopAt(s.window.begin + same_until);
  window.AddChanges(changes.values.data());
  if (window.Row() == s.window.begin) {
    const auto runs = 1 + CountBits(changes.values.data(), words);
    _runs.Get([&] {
      return std::make_unique<std::atomic<uint32_t>[]>(_segments.size());
    })[s.window.block]
      .store(static_cast<uint32_t>(runs * segment.count / rows),
             std::memory_order_relaxed);
  }
  changes.has_nulls = segment.stats.CanHaveNull();
  if (changes.has_nulls) {
    auto& valid = changes.valid;
    std::fill_n(valid.data(), words + 1, ~uint64_t{0});
    duckdb::Vector unread{duckdb::LogicalType::BOOLEAN,
                          duckdb::data_ptr_cast(valid.data()), rows};
    duckdb::FlatVector::ValidityMutable(unread) =
      duckdb::ValidityMask{valid.data(), rows};
    segment.function.scan_nulls(segment, s.st, rows, unread);
    WindowBits nulls;
    for (size_t word = 0; word != words; ++word) {
      nulls[word] = valid[word] ^ (valid[word] >> 1 | valid[word + 1] << 63);
    }
    window.AddChanges(nulls.data());
    window.StopAt(window.End());
  }
}

uint64_t ColumnReader::RepeatRuns(ScanState& s, const RunWindow& window,
                                  duckdb::Vector& result,
                                  duckdb::idx_t result_offset) const {
  const auto& changes = *s.distinct->changes;
  const auto& segment = *s.segments.back();
  const auto count = window.Count();
  const auto run_end = segment.function.repeat_runs(
    segment, s.st, window.Pick(changes.values.data()).data(), count, result,
    result_offset);
  if (!changes.has_nulls) {
    return run_end == 0 ? 0 : s.window.begin + run_end;
  }
  auto valid = window.Pick(changes.valid.data());
  duckdb::FlatVector::ValidityMutable(result).SliceInPlace(
    duckdb::ValidityMask{valid.data(), count}, result_offset, 0, count);
  return 0;
}

uint64_t ColumnReader::DifferentRows(bool alone) const noexcept {
  if (_segments.empty() || InMemory()) {
    return _row_count;
  }
  if (Patched()) {
    const auto& patch = *utils::downCast<PatchedColumnReader>(*this).Patch();
    return std::min(_row_count, _patch_base->DifferentRows(false) +
                                  patch.Count() * STANDARD_VECTOR_SIZE);
  }
  const auto* const runs = _runs.TryGet();
  uint64_t rows = 0;
  for (size_t block = 0; block != _segments.size(); ++block) {
    const auto& m = _segments[block];
    const uint64_t different =
      HoldsOneValue(block) ? 1
      : alone              ? m.list.size
      : runs               ? runs[block].load(std::memory_order_relaxed)
                           : 0;
    rows += different != 0 ? different : m.tuple_count;
  }
  return rows;
}

duckdb::idx_t ColumnReader::ScanCount(ScanState& s, duckdb::Vector& result,
                                      duckdb::idx_t count,
                                      duckdb::idx_t result_offset) const {
  return ScanVector(s, result, count, duckdb::ScanVectorType::SCAN_FLAT_VECTOR,
                    result_offset);
}

void ColumnReader::Skip(ScanState& s, duckdb::idx_t count) const {
  SkipRows(s, count);
  if (_validity) {
    _validity->SkipRows(s.child_states[0], count);
  }
}

void ColumnReader::SkipTo(ScanState& s, uint64_t row) const {
  const uint64_t cur = ColumnReader::GatherCursor(s);
  SDB_ASSERT(row >= cur);
  if (row > cur) {
    ColumnReader::Skip(s, row - cur);
  }
}

bool ColumnReader::CountFilter(ScanState& s, uint64_t first, uint64_t count,
                               duckdb::TableFilterState& filter_state,
                               uint64_t& passing) const {
  SDB_ASSERT(OnlyStored());
  NewOutputVector(s);
  SkipTo(s, first);
  BeginScanVector(s);
  const auto& segment = *s.segments.back();
  if (!segment.function.count || RowsLeft(s) < count ||
      !segment.function.count(segment, s.st, count, filter_state, passing)) {
    return false;
  }
  Advance(s, count);
  return true;
}

uint64_t ColumnReader::NextLive(ScanState& s, uint64_t row,
                                duckdb::TableFilterState& filter_state) const {
  SDB_ASSERT(OnlyStored());
  NewOutputVector(s);
  SkipTo(s, row);
  BeginScanVector(s);
  const auto& segment = *s.segments.back();
  return segment.function.next_live
           ? s.window.begin +
               segment.function.next_live(segment, s.st, filter_state)
           : row;
}

void ColumnReader::GatherScatter(ScanState& s, uint64_t anchor,
                                 const duckdb::SelectionVector& sel,
                                 duckdb::idx_t hits, duckdb::Vector& out,
                                 duckdb::idx_t at) const {
  if (at == 0) {
    NewOutputVector(s);
  }
  for (duckdb::idx_t i = 0; i < hits;) {
    const auto first = sel.get_index(i);
    auto end = i + 1;
    while (end < hits && sel.get_index(end) - first < STANDARD_VECTOR_SIZE) {
      ++end;
    }
    const auto* window = &sel;
    if (first != 0) {
      auto& local = column_internal::Allocated(s.window_sel);
      for (auto k = i; k < end; ++k) {
        local.set_index(k - i, sel.get_index(k) - first);
      }
      window = &local;
    }
    SkipTo(s, anchor + first);
    SelectRows(s, *window, end - i, sel.get_index(end - 1) - first + 1, out,
               at + i, duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
    i = end;
  }
}

void ColumnReader::GatherDense(ScanState& s, uint64_t anchor,
                               const duckdb::SelectionVector& sel,
                               duckdb::idx_t hits, duckdb::idx_t span,
                               duckdb::Vector& out) const {
  SDB_ASSERT(hits > 0 && hits <= span && span <= STANDARD_VECTOR_SIZE);
  NewOutputVector(s);
  SkipTo(s, anchor);
  BeginScanVector(s);
  const auto kind = s.segments.back()->kind;
  if (hits != span && kind != Kind::Plain &&
      (kind != Kind::Numbers || hits * kSlicedShare <= span)) {
    SelectRows(s, sel, hits, span, out, 0,
               duckdb::ScanVectorType::SCAN_ENTIRE_VECTOR);
    return;
  }
  ScanVector(s, out, span, GetVectorScanType(s, span, out));
  if (hits != span) {
    if (out.GetVectorType() == duckdb::VectorType::FLAT_VECTOR) {
      duckdb::FlatVector::SetSize(out, span);
    }
    out.Slice(sel, hits);
  }
}

void ColumnReader::SelectRows(ScanState& s, const duckdb::SelectionVector& sel,
                              duckdb::idx_t hits, duckdb::idx_t span,
                              duckdb::Vector& out, duckdb::idx_t at,
                              duckdb::ScanVectorType scan_type) const {
  SDB_ASSERT(hits > 0 && hits <= span && span <= STANDARD_VECTOR_SIZE);
  BeginScanVector(s);
  if (RowsLeft(s) >= span) {
    const auto& segment = *s.segments.back();
    segment.function.select(segment, s.st, span, out, at, sel, hits, scan_type);
    s.st.rows_read += hits;
    Advance(s, span);
    return;
  }
  out.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto& piece = column_internal::Allocated(s.piece);
  duckdb::idx_t next = 0;
  for (duckdb::idx_t row = 0; row < span && next < hits;) {
    BeginScanVector(s);
    const auto rows = std::min<duckdb::idx_t>(span - row, RowsLeft(s));
    if (rows == 0 && s.window.end == _row_count) {
      break;
    }
    duckdb::idx_t taken = 0;
    for (; next < hits && sel.get_index(next) < row + rows; ++next) {
      piece.set_index(taken++, sel.get_index(next) - row);
    }
    if (taken != 0) {
      const auto& segment = *s.segments.back();
      segment.function.select(segment, s.st, rows, out, at, piece, taken,
                              duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
      s.st.rows_read += taken;
      at += taken;
    }
    Advance(s, rows);
    row += rows;
  }
}

duckdb::idx_t ColumnReader::GatherFilter(ScanState& s, uint64_t anchor,
                                         duckdb::idx_t span,
                                         duckdb::SelectionVector& sel,
                                         duckdb::idx_t sel_count,
                                         duckdb::TableFilterState& filter_state,
                                         NullCheckKind null_check,
                                         duckdb::Vector& result) const {
  NewOutputVector(s);
  SDB_ASSERT(span <= STANDARD_VECTOR_SIZE);
  SkipTo(s, anchor);
  BeginScanVector(s);
  const auto end = anchor + span;
  if (end > s.window.end && end <= _row_count) {
    return FilterBlocks(s, anchor, span, sel, sel_count, filter_state,
                        null_check, result);
  }
  return FilterBlock(s, span, sel, sel_count, filter_state, null_check, result);
}

IRS_NO_INLINE duckdb::idx_t ColumnReader::FilterBlocks(
  ScanState& s, uint64_t anchor, duckdb::idx_t span,
  duckdb::SelectionVector& sel, duckdb::idx_t sel_count,
  duckdb::TableFilterState& filter_state, NullCheckKind null_check,
  duckdb::Vector& result) const {
  auto& piece = column_internal::Allocated(s.piece);
  auto& rows = column_internal::Allocated(s.window_sel);
  const duckdb::SelectionVector every_row;
  const auto& listed = sel_count == span ? every_row : sel;
  ResetAllValid(result, span);
  const uint64_t end = anchor + span;
  duckdb::idx_t kept = 0;
  duckdb::idx_t next = 0;
  size_t block = s.window.block;
  for (uint64_t pos = anchor; pos < end; ++block) {
    const auto count =
      static_cast<duckdb::idx_t>(std::min(end, _offsets[block + 1]) - pos);
    const auto base = static_cast<duckdb::idx_t>(pos - anchor);
    pos += count;
    duckdb::idx_t offered = 0;
    for (; next < sel_count && listed.get_index(next) < base + count; ++next) {
      piece.set_index(offered++, listed.get_index(next) - base);
    }
    if (offered == 0) {
      ColumnReader::Skip(s, count);
      continue;
    }
    BeginScanVector(s);
    auto& part = Scratch(s, result.GetType());
    duckdb::SelectionVector part_rows{piece};
    const auto approved =
      FilterBlock(s, count, part_rows, offered, filter_state, null_check, part);
    for (duckdb::idx_t i = 0; i < approved;) {
      const auto first = part_rows.get_index(i);
      auto run = i + 1;
      while (run < approved && part_rows.get_index(run) == first + (run - i)) {
        ++run;
      }
      if (null_check == NullCheckKind::None && !s.st.filter_only) {
        duckdb::ImmutableStrings::Copy(part, result, first + (run - i), first,
                                       base + first);
      }
      for (; i < run; ++i) {
        rows.set_index(kept++, base + part_rows.get_index(i));
      }
    }
  }
  for (duckdb::idx_t i = 0; i < kept; ++i) {
    sel.set_index(i, rows.get_index(i));
  }
  return kept;
}

duckdb::idx_t ColumnReader::FilterBlock(ScanState& s, duckdb::idx_t span,
                                        duckdb::SelectionVector& sel,
                                        duckdb::idx_t sel_count,
                                        duckdb::TableFilterState& filter_state,
                                        NullCheckKind null_check,
                                        duckdb::Vector& result) const {
  const auto& segment = *s.segments.back();
  const auto& function = segment.function;
  ResetAllValid(result, span);
  if (RowsLeft(s) < span) {
    ScanVector(s, result, span, duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
    codecs::FilterRows(sel, result, filter_state, span, sel_count);
    return sel_count;
  }
  if (null_check != NullCheckKind::None) {
    function.scan_nulls(segment, s.st, span, result);
    Advance(s, span);
    const auto& validity = duckdb::FlatVector::Validity(result);
    const bool wanted = null_check == NullCheckKind::IsNotNull;
    if (validity.CannotHaveNull()) {
      return wanted ? sel_count : 0;
    }
    std::array<uint64_t, duckdb::MASK_WORDS> mask;
    const auto words = duckdb::ValidityMask::EntryCount(span);
    for (duckdb::idx_t word = 0; word != words; ++word) {
      const auto valid = validity.GetValidityEntry(word);
      mask[word] = wanted ? valid : ~valid;
    }
    codecs::RowKeeper keeper{span, sel, sel_count};
    keeper.Keep<duckdb::MASK_WORDS>({.rows = span}, mask.data());
    keeper.Finish();
    return sel_count;
  }
  const auto filter_codec = [&] {
    function.filter(segment, s.st, span, result, sel, sel_count, filter_state);
  };
  if (!function.filter ||
      (filter_state.can_throw && !function.filters_only_selected) ||
      !filter_state.Run(filter_codec)) {
    ResetAllValid(result, span);
    ScanVector(s, result, span, duckdb::ScanVectorType::SCAN_FLAT_VECTOR);
    codecs::FilterRows(sel, result, filter_state, span, sel_count);
    return sel_count;
  }
  s.st.rows_read += s.st.filter_only ? 0 : sel_count;
  Advance(s, span);
  return sel_count;
}

void ColumnReader::SkipRows(ScanState& s, duckdb::idx_t count) const {
  if (count < RowsLeft(s)) {
    s.st.offset_in_column += count;
    return;
  }
  if (count == 0 || _segments.empty()) {
    return;
  }
  const uint64_t end = _offsets.back();
  const uint64_t target =
    std::min<uint64_t>(s.window.begin + s.st.offset_in_column + count, end);
  const auto window =
    target < end
      ? Locate(target, s.window)
      : BlockWindow{_segments.size() - 1, _offsets[_segments.size() - 1], end};
  s.window = window;
  s.st.offset_in_column = target - s.window.begin;
}

void KeepReadahead(const ColumnReader::ScanState& from,
                   ColumnReader::ScanState& to) noexcept {
  SDB_ASSERT(from.child_states.size() == to.child_states.size());
  to.advised_end = from.advised_end;
  for (size_t i = 0; i != to.child_states.size(); ++i) {
    KeepReadahead(from.child_states[i], to.child_states[i]);
  }
}

class ListColumnReader final : public ColumnReader {
 public:
  ListColumnReader(field_id id, duckdb::LogicalType type,
                   std::span<const ColumnBlockMeta> segments,
                   std::unique_ptr<ColumnReader> validity,
                   std::vector<std::unique_ptr<ColumnReader>> children)
    : ColumnReader{id, std::move(type), segments, std::move(validity),
                   std::move(children)} {
    if (_children.size() != 2 || Ends().DataBlocks().size() != segments.size())
      [[unlikely]] {
      codecs::ThrowCorrupted("list", "expected elements and ends");
    }
    _groups.reserve(segments.size());
    uint64_t elem = 0;
    for (size_t block = 0; block != segments.size(); ++block) {
      _groups.push_back(
        {DataBlockFirstRow(block), Ends().DataBlockFirstRow(block), elem});
      elem += duckdb::NumericStats::GetMax<uint64_t>(
        Ends().DataBlocks()[block].statistics);
    }
    _element_strings = duckdb::TypeVisitor::Contains(
      _children.front()->Type(), [](const duckdb::LogicalType& type) {
        return type.InternalType() == duckdb::PhysicalType::VARCHAR;
      });
    auto stats = duckdb::ListStats::CreateEmpty(_type);
    duckdb::ListStats::SetChildStats(
      stats, _children.front()->MergedStatistics().ToUnique());
    if (_children.back()->RowCount() < _row_count) {
      stats.ResetAdditiveStatistics();
    }
    FinishStats(std::move(stats));
  }

  duckdb::idx_t Scan(ScanState& s, duckdb::Vector& result,
                     duckdb::idx_t count) const final {
    NewOutputVector(s);
    return ScanCodes<true>(s, result, count, 0);
  }

  duckdb::idx_t ScanCount(ScanState& s, duckdb::Vector& result,
                          duckdb::idx_t count,
                          duckdb::idx_t result_offset) const final {
    return ScanCodes<false>(s, result, count, result_offset);
  }

  void GatherScatter(ScanState& s, uint64_t anchor,
                     const duckdb::SelectionVector& sel, duckdb::idx_t hits,
                     duckdb::Vector& out, duckdb::idx_t at) const final {
    if (at == 0) {
      NewOutputVector(s);
    }
    auto& codes_vec =
      ResetScratch(List(s).codes, duckdb::LogicalType::UBIGINT, hits);
    uint64_t pos = GatherCursor(s);
    for (duckdb::idx_t i = 0; i < hits;) {
      const uint64_t target = anchor + sel.get_index(i);
      SDB_ASSERT(target >= pos);
      const auto run = column_internal::ConsecutiveRows(sel, i, hits);
      if (target > pos) {
        ColumnReader::Skip(s, static_cast<duckdb::idx_t>(target - pos));
      }
      ScanRowCodes(s, codes_vec, out, run, at + i, i);
      pos = target + run;
      i += run;
    }
    ResolveCodes<false>(
      s, out, {duckdb::FlatVector::GetData<uint64_t>(codes_vec), hits}, at);
  }

  IRS_COLUMN_READER_GATHER_DENSE

  const ColumnReader& Ends() const noexcept { return *_children[1]; }

  duckdb::idx_t ScanRowCodes(ScanState& s, duckdb::Vector& codes,
                             duckdb::Vector& result, duckdb::idx_t count,
                             duckdb::idx_t result_offset,
                             duckdb::idx_t code_offset = 0) const {
    const auto first = GatherCursor(s);
    const auto got = ScanVector(
      s, codes, count, duckdb::ScanVectorType::SCAN_FLAT_VECTOR, code_offset);
    AddBases(&RowGroup::row, &RowGroup::list, first,
             duckdb::FlatVector::GetDataMutable<uint64_t>(codes) + code_offset,
             got);
    if (_validity) {
      _validity->ColumnReader::ScanCount(s.child_states[0], result, got,
                                         result_offset);
    }
    return got;
  }

  duckdb::idx_t ScanEnds(ScanState& s, duckdb::Vector& ends,
                         duckdb::idx_t count) const {
    const auto first = Ends().GatherCursor(s);
    const auto got = Ends().ScanCount(s, ends, count, 0);
    AddBases(&RowGroup::list, &RowGroup::elem, first,
             duckdb::FlatVector::GetDataMutable<uint64_t>(ends), got);
    return got;
  }

 private:
  struct RowGroup {
    uint64_t row;
    uint64_t list;
    uint64_t elem;
  };

  static constexpr duckdb::idx_t kPointRows = 16;
  static constexpr uint64_t kReadAheadLists = 2048;
  static constexpr uint64_t kWholeBlockElems = 1 << 19;
  static constexpr uint64_t kWholeBlockLists = 8192;
  static constexpr uint64_t kRunGapLists = 16;
  static constexpr uint64_t kEndsPerSeek = 1024;
  static constexpr uint64_t kAnyElems = std::numeric_limits<uint64_t>::max();

  bool Reusable(const ScanState& s) const noexcept {
    return !_element_strings || s.ctx.use_count() != 0;
  }

  IRS_NO_INLINE static void NewListState(ScanState& s) {
    s.list = std::make_unique<ListScanState>();
  }

  static ListScanState& List(ScanState& s) {
    if (!s.list) [[unlikely]] {
      NewListState(s);
    }
    return *s.list;
  }

  void NewOutputVector(ScanState& s) const final {
    ColumnReader::NewOutputVector(s);
    if (s.list && !Reusable(s)) {
      s.list->dictionary.lists.reset();
    }
  }

  void AddBases(uint64_t RowGroup::* at, uint64_t RowGroup::* base,
                uint64_t first, uint64_t* values,
                uint64_t count) const noexcept {
    auto next = absl::c_upper_bound(
      _groups, first, [at](uint64_t value, const RowGroup& group) {
        return value < group.*at;
      });
    uint64_t add = next == _groups.begin() ? 0 : (*std::prev(next)).*base;
    const uint64_t end = first + count;
    for (uint64_t pos = first; pos < end;) {
      const uint64_t stop =
        next == _groups.end() ? end : std::min(end, (*next).*at);
      for (uint64_t k = pos; k < stop; ++k) {
        values[k - first] += add;
      }
      pos = stop;
      if (next != _groups.end()) {
        add = (*next).*base;
        ++next;
      }
    }
  }

  std::shared_ptr<duckdb::DictionaryEntry> NewLists(const ScanState& s,
                                                    uint64_t count) const {
    const auto n = static_cast<duckdb::idx_t>(count + 1);
    auto dictionary =
      s.ctx->MergeRead()
        ? duckdb::DictionaryVector::CreateReusableDictionary(_type, n)
        : std::make_shared<duckdb::DictionaryEntry>(duckdb::Vector{_type, n});
    duckdb::FlatVector::ValidityMutable(dictionary->data).SetInvalid(0);
    duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(
      dictionary->data)[0] = duckdb::list_entry_t{0, 0};
    return dictionary;
  }

  void SeekChild(ScanState& s, size_t child, uint64_t target) const {
    const auto& reader = *_children[child];
    auto& state = s.child_states[child + 1];
    uint64_t pos = reader.GatherCursor(state);
    if (target < pos) {
      auto fresh = reader.InitScan(s.ctx);
      KeepReadahead(state, fresh);
      s.retired_states.push_back(std::move(state));
      state = std::move(fresh);
      pos = 0;
    }
    if (target > pos) {
      reader.Skip(state, static_cast<duckdb::idx_t>(target - pos));
    }
  }

  struct ListEnds {
    uint64_t first_elem = 0;
    const uint64_t* ends = nullptr;
  };

  static uint64_t DecodedStart(const ListDictionary& d,
                               uint64_t list) noexcept {
    return list == 0 ? 0 : d.ends[list - 1 - d.ends_base];
  }

  static bool EndsDecoded(const ListDictionary& d, uint64_t begin,
                          uint64_t end) noexcept {
    return d.ends_block != 0 && begin >= d.ends_begin && end <= d.ends_end;
  }

  ListEnds ReadEnds(ScanState& s, uint64_t first, uint64_t count) const {
    auto& list = List(s);
    if (const auto& d = list.dictionary; EndsDecoded(d, first, first + count)) {
      return {DecodedStart(d, first), d.ends.data() + (first - d.ends_base)};
    }
    const bool chained =
      first == 0 || first == _children[1]->GatherCursor(s.child_states[2]);
    const uint64_t from = chained ? first : first - 1;
    SeekChild(s, 1, from);
    const uint64_t end_count = first + count - from;
    auto& ends_vec =
      ResetScratch(list.ends, duckdb::LogicalType::UBIGINT, end_count);
    ScanEnds(s.child_states[2], ends_vec, end_count);
    const auto* ends = duckdb::FlatVector::GetData<uint64_t>(ends_vec);
    const auto* list_ends = ends + (end_count - count);
    const uint64_t first_elem =
      first == 0 ? 0 : (chained ? List(s).last_offset : ends[0]);
    List(s).last_offset = list_ends[count - 1];
    return {first_elem, list_ends};
  }

  IRS_NO_INLINE void DecodeEnds(ScanState& s, ListDictionary& d, uint64_t lo,
                                uint64_t hi, uint64_t seeks) const {
    const auto w = _children[1]->Locate(lo);
    const uint64_t key = w.block + 1;
    if (hi >= w.end || d.ends_block == key ||
        seeks * kEndsPerSeek < w.end - w.begin) {
      return;
    }
    const uint64_t base = w.begin == 0 ? 0 : w.begin - 1;
    d.ends.resize(w.end - base);
    SeekChild(s, 1, base);
    auto& scratch = List(s).ends;
    for (uint64_t pos = 0; pos < d.ends.size();) {
      const auto take =
        std::min<uint64_t>(d.ends.size() - pos, STANDARD_VECTOR_SIZE);
      auto& chunk = ResetScratch(scratch, duckdb::LogicalType::UBIGINT);
      ScanEnds(s.child_states[2], chunk, take);
      std::copy_n(duckdb::FlatVector::GetData<uint64_t>(chunk), take,
                  d.ends.data() + pos);
      pos += take;
    }
    if (!absl::c_is_sorted(d.ends)) [[unlikely]] {
      codecs::ThrowCorrupted("list", "ends out of order");
    }
    if (d.ends.back() > _children[0]->RowCount()) [[unlikely]] {
      codecs::ThrowCorrupted("list", "end out of range");
    }
    List(s).last_offset = d.ends.back();
    d.ends_block = key;
    d.ends_base = base;
    d.ends_begin = w.begin;
    d.ends_end = w.end;
  }

  bool ReadLists(ScanState& s, uint64_t first, uint64_t count,
                 duckdb::Vector& out, duckdb::list_entry_t* entries,
                 uint64_t child_base, uint64_t max_elems) const {
    const auto lists = _children[1]->RowCount();
    if (first >= lists || count > lists - first) [[unlikely]] {
      codecs::ThrowCorrupted("list", "code out of range");
    }
    const auto [first_elem, list_ends] = ReadEnds(s, first, count);
    const uint64_t last_elem = list_ends[count - 1];
    if (first_elem > last_elem || last_elem > _children[0]->RowCount())
      [[unlikely]] {
      codecs::ThrowCorrupted("list", "end out of range");
    }
    const uint64_t elem_count = last_elem - first_elem;
    if (elem_count > max_elems) {
      return false;
    }
    uint64_t prev = first_elem;
    bool ordered = true;
    for (uint64_t k = 0; k < count; ++k) {
      ordered &= list_ends[k] >= prev;
      entries[k] = duckdb::list_entry_t{child_base + (prev - first_elem),
                                        list_ends[k] - prev};
      prev = list_ends[k];
    }
    if (!ordered) [[unlikely]] {
      codecs::ThrowCorrupted("list", "ends out of order");
    }
    duckdb::ListVector::Reserve(
      out, static_cast<duckdb::idx_t>(child_base + elem_count));
    if (elem_count > 0) {
      SeekChild(s, 0, first_elem);
      _children[0]->ScanCount(s.child_states[1],
                              duckdb::ListVector::GetChildMutable(out),
                              static_cast<duckdb::idx_t>(elem_count),
                              static_cast<duckdb::idx_t>(child_base));
    }
    duckdb::ListVector::SetListSize(
      out, static_cast<duckdb::idx_t>(child_base + elem_count));
    return true;
  }

  IRS_NO_INLINE bool DirectRun(const ScanState& s, uint64_t first,
                               duckdb::idx_t count) const noexcept {
    if (first < _children[1]->GatherCursor(s.child_states[2])) {
      return false;
    }
    SDB_ASSERT(s.list);
    const auto& d = s.list->dictionary;
    return !(d.lists && first >= d.begin && first + count - 1 < d.end);
  }

  IRS_NO_INLINE bool WidenToBlock(ListDictionary& d, uint64_t lo, uint64_t hi,
                                  uint64_t& first, uint64_t& last) const {
    const auto w = _children[1]->Locate(lo);
    const uint64_t key = w.block + 1;
    if (hi >= w.end || w.end - w.begin > kWholeBlockLists ||
        d.oversized_block == key) {
      return false;
    }
    if (d.missed_block != key) {
      d.missed_block = key;
      return false;
    }
    first = w.begin;
    last = w.end - 1;
    return true;
  }

  static bool Covers(const ListDictionary& d, std::span<const uint64_t> codes,
                     uint64_t lo, uint64_t hi) noexcept {
    if (!d.lists || lo < d.begin || hi >= d.end) {
      return false;
    }
    return d.decoded.size() == 0 || absl::c_all_of(codes, [&](uint64_t code) {
             return d.decoded.test(code - d.begin);
           });
  }

  static uint64_t NextBit(const bitset& bits, uint64_t pos, bool set) noexcept {
    const uint64_t limit = bits.words() * 64;
    if (pos >= limit) {
      return limit;
    }
    const uint64_t flip = set ? 0 : ~uint64_t{0};
    uint64_t w = pos / 64;
    uint64_t word = (bits[w] ^ flip) & (~uint64_t{0} << (pos % 64));
    while (word == 0) {
      if (++w == bits.words()) {
        return limit;
      }
      word = bits[w] ^ flip;
    }
    return w * 64 + static_cast<uint64_t>(std::countr_zero(word));
  }

  bool ReadRuns(ScanState& s, ListDictionary& d, uint64_t base, uint64_t total,
                uint64_t max_elems) const {
    auto dictionary = NewLists(s, total);
    auto& lists = dictionary->data;
    const uint64_t end = base + d.runs.back().end;
    if (EndsDecoded(d, base, end)) {
      uint64_t elems = 0;
      for (const auto& run : d.runs) {
        elems +=
          DecodedStart(d, base + run.end) - DecodedStart(d, base + run.begin);
      }
      if (elems > max_elems) {
        return false;
      }
      duckdb::ListVector::Reserve(lists, static_cast<duckdb::idx_t>(elems));
    }
    auto* entries =
      duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(lists) + 1;
    for (const auto& run : d.runs) {
      if (!ReadLists(s, base + run.begin, run.end - run.begin, lists, entries,
                     duckdb::ListVector::GetListSize(lists), max_elems)) {
        return false;
      }
      entries += run.end - run.begin;
    }
    d.lists = std::move(dictionary);
    d.begin = base;
    d.end = end;
    return true;
  }

  void ReferencedLists(ScanState& s, ListDictionary& d,
                       std::span<const uint64_t> codes, uint64_t lo,
                       uint64_t hi) const {
    auto& bits = d.decoded;
    bits.reset(hi - lo + 1);
    for (const auto code : codes) {
      bits.set(code - lo);
    }
    auto& runs = d.runs;
    runs.clear();
    const uint64_t limit = bits.words() * 64;
    for (uint64_t from = NextBit(bits, 0, true); from < limit;) {
      const uint64_t to = NextBit(bits, from, false);
      if (!runs.empty() && from - runs.back().end <= kRunGapLists) {
        for (auto gap = runs.back().end; gap < from; ++gap) {
          bits.set(gap);
        }
        runs.back().end = to;
      } else {
        runs.push_back({.begin = from, .end = to});
      }
      from = NextBit(bits, to, true);
    }
    DecodeEnds(s, d, lo, hi, runs.size() + 1);
    d.ranks.resize(bits.words());
    uint64_t total = 0;
    for (size_t w = 0; w != bits.words(); ++w) {
      d.ranks[w] = static_cast<uint32_t>(total);
      total += static_cast<uint64_t>(std::popcount(bits[w]));
    }
    ReadRuns(s, d, lo, total, kAnyElems);
  }

  void Lists(ScanState& s, ListDictionary& d, uint64_t lo, uint64_t hi,
             duckdb::idx_t rows) const {
    const uint64_t distinct = _children[1]->RowCount();
    SDB_ASSERT(hi < distinct);
    d.decoded.reset(0);
    const auto read = [&](uint64_t first, uint64_t last, uint64_t max_elems) {
      d.runs.assign(1, {.end = last - first + 1});
      return ReadRuns(s, d, first, last - first + 1, max_elems);
    };
    uint64_t first = lo;
    uint64_t last = hi;
    if (rows > kPointRows) {
      last = std::min(distinct - 1, std::max(hi, lo + kReadAheadLists - 1));
    } else if (WidenToBlock(d, lo, hi, first, last)) {
      if (read(first, last, kWholeBlockElems)) {
        return;
      }
      d.oversized_block = d.missed_block;
      d.missed_block = 0;
      first = lo;
      last = hi;
    }
    read(first, last, kAnyElems);
  }

  template<bool kDictionary>
  duckdb::idx_t ScanCodes(ScanState& s, duckdb::Vector& result,
                          duckdb::idx_t count,
                          duckdb::idx_t result_offset) const {
    if (count == 0) {
      return 0;
    }
    auto& codes_vec =
      ResetScratch(List(s).codes, duckdb::LogicalType::UBIGINT, count);
    const auto scan_count =
      ScanRowCodes(s, codes_vec, result, count, result_offset);
    SDB_ASSERT(scan_count > 0);
    ResolveCodes<kDictionary>(
      s, result, {duckdb::FlatVector::GetData<uint64_t>(codes_vec), scan_count},
      result_offset);
    return scan_count;
  }

  template<bool kDictionary>
  void ResolveCodes(ScanState& s, duckdb::Vector& result,
                    std::span<const uint64_t> codes,
                    duckdb::idx_t result_offset) const {
    const uint64_t child_base =
      result_offset != 0 ? duckdb::ListVector::GetListSize(result) : 0;
    if (ConsecutiveRunLength(codes, 0) == codes.size() &&
        DirectRun(s, codes[0], codes.size())) {
      ReadLists(
        s, codes[0], codes.size(), result,
        duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(result) +
          result_offset,
        child_base, kAnyElems);
      return;
    }
    FromDictionary<kDictionary>(s, result, codes, result_offset, child_base);
  }

  template<bool kDictionary>
  IRS_NO_INLINE void FromDictionary(ScanState& s, duckdb::Vector& result,
                                    std::span<const uint64_t> codes,
                                    duckdb::idx_t result_offset,
                                    uint64_t child_base) const {
    const duckdb::idx_t scan_count = codes.size();
    const auto [lo, hi] = std::ranges::minmax(codes);
    if (hi >= _children[1]->RowCount()) [[unlikely]] {
      codecs::ThrowCorrupted("list", "code out of range");
    }
    auto& state = List(s);
    auto& d = state.dictionary;
    if (!Covers(d, codes, lo, hi)) {
      if (Reusable(s) && s.ctx->ReadAhead() && hi - lo < 2 * kReadAheadLists) {
        Lists(s, d, lo, hi, scan_count);
      } else {
        ReferencedLists(s, d, codes, lo, hi);
      }
    }
    auto& sel = state.sel;
    if (sel.Capacity() < scan_count || sel.sel_data().use_count() != 1) {
      sel.Initialize(std::max<duckdb::idx_t>(scan_count, STANDARD_VECTOR_SIZE));
    }
    const auto& validity = duckdb::FlatVector::Validity(result);
    const duckdb::idx_t first = kDictionary ? 0 : result_offset;
    const auto pick = [&](auto index) {
      for (duckdb::idx_t i = 0; i < scan_count; ++i) {
        sel.set_index(i, validity.RowIsValid(first + i)
                           ? static_cast<duckdb::idx_t>(index(codes[i]))
                           : 0);
      }
    };
    if (d.decoded.size() == 0) {
      pick([begin = d.begin](uint64_t code) { return code - begin + 1; });
    } else {
      pick([begin = d.begin, words = d.decoded.data(),
            ranks = d.ranks.data()](uint64_t code) {
        const uint64_t off = code - begin;
        const auto below = words[off / 64] & ((uint64_t{1} << (off % 64)) - 1);
        return 1 + ranks[off / 64] +
               static_cast<uint64_t>(std::popcount(below));
      });
    }
    if constexpr (kDictionary) {
      result.Dictionary(d.lists, sel, scan_count);
    } else {
      CopyLists(state, result, scan_count, result_offset, child_base);
    }
  }

  static void CopyLists(ListScanState& state, duckdb::Vector& result,
                        duckdb::idx_t scan_count, duckdb::idx_t result_offset,
                        uint64_t child_base) {
    const auto& d = state.dictionary;
    const auto* picks = state.sel.data();
    const auto* lists =
      duckdb::FlatVector::GetData<duckdb::list_entry_t>(d.lists->data);
    auto* entries =
      duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(result) +
      result_offset;
    uint64_t total = 0;
    for (duckdb::idx_t i = 0; i < scan_count; ++i) {
      total += lists[picks[i]].length;
    }
    duckdb::ListVector::Reserve(result,
                                static_cast<duckdb::idx_t>(child_base + total));
    auto& picked = state.picked;
    if (picked.size() < total) {
      picked.resize(total);
    }
    uint64_t pos = 0;
    for (duckdb::idx_t i = 0; i < scan_count; ++i) {
      const auto& list = lists[picks[i]];
      entries[i] = duckdb::list_entry_t{child_base + pos, list.length};
      for (uint64_t k = 0; k < list.length; ++k) {
        picked[pos++] = static_cast<duckdb::sel_t>(list.offset + k);
      }
    }
    if (total != 0) {
      duckdb::ImmutableStrings::Copy(
        duckdb::ListVector::GetChild(d.lists->data),
        duckdb::ListVector::GetChildMutable(result),
        duckdb::SelectionVector{picked.data(),
                                static_cast<duckdb::idx_t>(total)},
        static_cast<duckdb::idx_t>(total), 0,
        static_cast<duckdb::idx_t>(child_base));
    }
    duckdb::ListVector::SetListSize(
      result, static_cast<duckdb::idx_t>(child_base + total));
  }
  bool _element_strings = false;
  std::vector<RowGroup> _groups;
};

class StructColumnReader final : public ColumnReader {
 public:
  StructColumnReader(field_id id, duckdb::LogicalType type,
                     std::unique_ptr<ColumnReader> validity,
                     std::vector<std::unique_ptr<ColumnReader>> children)
    : ColumnReader{
        id, std::move(type), {}, std::move(validity), std::move(children)} {
    _row_count = !_children.empty() ? _children.front()->RowCount()
                                    : (_validity ? _validity->RowCount() : 0);
    auto stats = duckdb::StructStats::CreateEmpty(_type);
    for (size_t fi = 0; fi < _children.size(); ++fi) {
      duckdb::StructStats::SetChildStats(
        stats, fi, _children[fi]->MergedStatistics().ToUnique());
    }
    FinishStats(std::move(stats));
  }

  uint64_t RowGroupEnd(uint64_t row) const noexcept final {
    return _children.empty() ? _validity->RowGroupEnd(row)
                             : _children.front()->RowGroupEnd(row);
  }

  uint64_t GatherCursor(const ScanState& s) const noexcept final {
    SDB_ASSERT(_validity || (!_children.empty() && s.child_states.size() > 1));
    const uint64_t row =
      _validity ? _validity->ColumnReader::GatherCursor(s.child_states[0])
                : _children.front()->GatherCursor(s.child_states[1]);
    SDB_ASSERT(InStep(s, row));
    return row;
  }

  uint64_t CollectBlocks(uint64_t first, uint64_t last,
                         const ScanColumn& column,
                         std::vector<duckdb::FileRange>& out) const final {
    auto end = ColumnReader::CollectBlocks(first, last, column, out);
    for (const auto& child : _children) {
      end = std::min(end, child->CollectBlocks(first, last, {}, out));
    }
    return end;
  }

  duckdb::idx_t Scan(ScanState& s, duckdb::Vector& result,
                     duckdb::idx_t count) const final {
    NewOutputVector(s);
    duckdb::idx_t scan_count = count;
    if (_validity) {
      SDB_ASSERT(!s.child_states.empty());
      scan_count =
        _validity->ColumnReader::Scan(s.child_states[0], result, count);
      if (result.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
        SDB_ASSERT(duckdb::ConstantVector::IsNull(result));
        for (size_t fi = 0; fi < _children.size(); ++fi) {
          _children[fi]->Skip(s.child_states[fi + 1], scan_count);
        }
        return scan_count;
      }
    }
    auto& entries = duckdb::StructVector::GetEntries(result);
    SDB_ASSERT(entries.size() == _children.size());
    SDB_ASSERT(s.child_states.size() == _children.size() + 1);
    for (size_t fi = 0; fi < _children.size(); ++fi) {
      _children[fi]->Scan(s.child_states[fi + 1], entries[fi], count);
    }
    duckdb::FlatVector::SetSize(result, scan_count);
    return scan_count;
  }

  duckdb::idx_t ScanCount(ScanState& s, duckdb::Vector& result,
                          duckdb::idx_t count,
                          duckdb::idx_t result_offset) const final {
    duckdb::idx_t scan_count = count;
    if (_validity) {
      scan_count = _validity->ColumnReader::ScanCount(s.child_states[0], result,
                                                      count, result_offset);
    }
    auto& entries = duckdb::StructVector::GetEntries(result);
    for (size_t fi = 0; fi < _children.size(); ++fi) {
      _children[fi]->ScanCount(s.child_states[fi + 1], entries[fi], count,
                               result_offset);
    }
    return scan_count;
  }

  void Skip(ScanState& s, duckdb::idx_t count) const final {
    if (_validity) {
      _validity->ColumnReader::Skip(s.child_states[0], count);
    }
    for (size_t fi = 0; fi < _children.size(); ++fi) {
      _children[fi]->Skip(s.child_states[fi + 1], count);
    }
  }

  void GatherScatter(ScanState& s, uint64_t anchor,
                     const duckdb::SelectionVector& sel, duckdb::idx_t hits,
                     duckdb::Vector& out, duckdb::idx_t at) const final {
    if (at == 0) {
      NewOutputVector(s);
    }
    if (_validity) {
      _validity->ColumnReader::GatherScatter(s.child_states[0], anchor, sel,
                                             hits, out, at);
    }
    auto& entries = duckdb::StructVector::GetEntries(out);
    for (size_t fi = 0; fi < _children.size(); ++fi) {
      _children[fi]->GatherScatter(s.child_states[fi + 1], anchor, sel, hits,
                                   entries[fi], at);
    }
  }

  void GatherDense(ScanState& s, uint64_t anchor,
                   const duckdb::SelectionVector& sel, duckdb::idx_t hits,
                   duckdb::idx_t span, duckdb::Vector& out) const final {
    SDB_ASSERT(hits > 0 && hits <= span && span <= STANDARD_VECTOR_SIZE);
    NewOutputVector(s);
    const uint64_t cur = GatherCursor(s);
    SDB_ASSERT(anchor >= cur, "GatherDense requires ascending rows");
    if (hits == span) {
      if (anchor > cur) {
        Skip(s, anchor - cur);
      }
      Scan(s, out, span);
      return;
    }
    if (_validity) {
      _validity->ColumnReader::GatherScatter(s.child_states[0], anchor, sel,
                                             hits, out, 0);
    }
    auto& entries = duckdb::StructVector::GetEntries(out);
    for (size_t fi = 0; fi < _children.size(); ++fi) {
      _children[fi]->GatherDense(s.child_states[fi + 1], anchor, sel, hits,
                                 span, entries[fi]);
    }
    SkipTo(s, anchor + span);
  }

 private:
  bool InStep(const ScanState& s, uint64_t row) const noexcept {
    for (size_t fi = 0; fi < _children.size(); ++fi) {
      if (_children[fi]->GatherCursor(s.child_states[fi + 1]) != row) {
        return false;
      }
    }
    return true;
  }

  void SkipTo(ScanState& s, uint64_t row) const {
    if (_validity) {
      auto& vs = s.child_states[0];
      if (const auto at = _validity->ColumnReader::GatherCursor(vs); at < row) {
        _validity->ColumnReader::Skip(vs, row - at);
      }
    }
    for (size_t fi = 0; fi < _children.size(); ++fi) {
      auto& fs = s.child_states[fi + 1];
      if (const auto at = _children[fi]->GatherCursor(fs); at < row) {
        _children[fi]->Skip(fs, row - at);
      }
    }
  }
};

class ArrayColumnReader final : public ColumnReader {
 public:
  ArrayColumnReader(field_id id, duckdb::LogicalType type,
                    std::unique_ptr<ColumnReader> validity,
                    std::vector<std::unique_ptr<ColumnReader>> children)
    : ColumnReader{
        id, std::move(type), {}, std::move(validity), std::move(children)} {
    SDB_ASSERT(_children.size() == 1 && _array_size != 0);
    const auto& child = *_children.front();
    _row_count = child.RowCount() / _array_size;
    auto stats = duckdb::ArrayStats::CreateEmpty(_type);
    duckdb::ArrayStats::SetChildStats(stats,
                                      child.MergedStatistics().ToUnique());
    FinishStats(std::move(stats));
  }

  uint64_t GatherCursor(const ScanState& s) const noexcept final {
    if (_validity) {
      return _validity->ColumnReader::GatherCursor(s.child_states[0]);
    }
    SDB_ASSERT(!_children.empty() && s.child_states.size() > 1);
    return _children.front()->GatherCursor(s.child_states[1]) / _array_size;
  }

  uint64_t RowGroupEnd(uint64_t row) const noexcept final {
    SDB_ASSERT(_array_size != 0 && !_children.empty());
    const auto end = _children.front()->RowGroupEnd(row * _array_size);
    return (end + _array_size - 1) / _array_size;
  }

  uint64_t CollectBlocks(uint64_t first, uint64_t last,
                         const ScanColumn& column,
                         std::vector<duckdb::FileRange>& out) const final {
    const auto end = ColumnReader::CollectBlocks(first, last, column, out);
    const auto child_end = _children.front()->CollectBlocks(
      first * _array_size, (last + 1) * _array_size - 1, {}, out);
    return std::min(end, child_end / _array_size);
  }

  duckdb::idx_t Scan(ScanState& s, duckdb::Vector& result,
                     duckdb::idx_t count) const final {
    NewOutputVector(s);
    return ScanCount(s, result, count, /*result_offset=*/0);
  }

  duckdb::idx_t ScanCount(ScanState& s, duckdb::Vector& result,
                          duckdb::idx_t count,
                          duckdb::idx_t result_offset) const final {
    duckdb::idx_t scan_count = count;
    if (_validity) {
      scan_count = _validity->ColumnReader::ScanCount(s.child_states[0], result,
                                                      count, result_offset);
    }
    auto& child = duckdb::ArrayVector::GetChildMutable(result);
    _children[0]->ScanCount(s.child_states[1], child, count * _array_size,
                            result_offset * _array_size);
    return scan_count;
  }

  void Skip(ScanState& s, duckdb::idx_t count) const final {
    if (_validity) {
      _validity->ColumnReader::Skip(s.child_states[0], count);
    }
    _children[0]->Skip(s.child_states[1], count * _array_size);
  }

  IRS_COLUMN_READER_GATHER_SCATTER
  IRS_COLUMN_READER_GATHER_DENSE
};

const ColumnReader& ListEndsColumn(const ColumnReader& list) {
  return utils::downCast<ListColumnReader>(list).Ends();
}

duckdb::idx_t ScanListEnds(const ColumnReader& list, ColumnReader::ScanState& s,
                           duckdb::Vector& ends, duckdb::idx_t count) {
  return utils::downCast<ListColumnReader>(list).ScanEnds(s, ends, count);
}

duckdb::idx_t ScanListCodes(const ColumnReader& list,
                            ColumnReader::ScanState& s, duckdb::Vector& codes,
                            duckdb::idx_t count) {
  return utils::downCast<ListColumnReader>(list).ScanRowCodes(s, codes, codes,
                                                              count, 0);
}

std::unique_ptr<ColumnReader> ColumnReader::Make(const ColumnMeta& meta,
                                                 uint64_t cache_id) {
  const auto id = meta.type.id();
  const bool fieldless =
    meta.children.empty() &&
    (id == duckdb::LogicalTypeId::STRUCT ||
     id == duckdb::LogicalTypeId::TUPLE || id == duckdb::LogicalTypeId::UNION);
  std::unique_ptr<ColumnReader> validity;
  if ((fieldless && !meta.validity.empty()) ||
      absl::c_any_of(meta.validity, [](const ColumnBlockMeta& m) {
        return m.statistics.CanHaveNull();
      })) {
    validity.reset(new ColumnReader{
      meta.id,
      duckdb::LogicalTypeId::VALIDITY,
      std::span<const ColumnBlockMeta>{meta.validity},
      nullptr,
      {},
    });
    validity->_cache_id = cache_id;
  }

  std::vector<std::unique_ptr<ColumnReader>> children;
  children.reserve(meta.children.size());
  for (const auto& c : meta.children) {
    children.push_back(Make(c, cache_id));
  }

  std::unique_ptr<ColumnReader> col;
  switch (meta.type.id()) {
    case duckdb::LogicalTypeId::VARIANT:
      SDB_ASSERT(children.empty());
      col = std::make_unique<VariantColumnReader>(
        meta.id, meta.type, std::move(validity), meta.variant_rgs, cache_id);
      break;
    case duckdb::LogicalTypeId::UNION:
    case duckdb::LogicalTypeId::STRUCT:
    case duckdb::LogicalTypeId::TUPLE:
      col = std::make_unique<StructColumnReader>(
        meta.id, meta.type, std::move(validity), std::move(children));
      break;
    case duckdb::LogicalTypeId::ARRAY:
      col = std::make_unique<ArrayColumnReader>(
        meta.id, meta.type, std::move(validity), std::move(children));
      break;
    case duckdb::LogicalTypeId::LIST:
    case duckdb::LogicalTypeId::MAP:
      col = std::make_unique<ListColumnReader>(meta.id, meta.type, meta.data,
                                               std::move(validity),
                                               std::move(children));
      break;
    default:
      col.reset(new ColumnReader{
        meta.id,
        meta.type,
        std::span<const ColumnBlockMeta>{meta.data},
        std::move(validity),
        std::move(children),
      });
      break;
  }
  col->_distinct = meta.distinct.get();
  col->_meta = &meta;
  col->_cache_id = cache_id;
  return col;
}

uint64_t BlockBytes(std::span<const ColumnBlockMeta> blocks) noexcept {
  uint64_t bytes = 0;
  for (const auto& block : blocks) {
    bytes += block.byte_size;
  }
  return bytes;
}

uint64_t StoredBytes(const ColumnReader& column) {
  uint64_t bytes = BlockBytes(column.DataBlocks());
  column.VisitSubColumns([&](const ColumnReader::SubColumn& sub) {
    bytes += StoredBytes(sub.column);
  });
  return bytes;
}

uint64_t LargestBlock(const ColumnReader& column) {
  uint64_t largest = 0;
  for (const auto& block : column.DataBlocks()) {
    largest = std::max(largest, block.byte_size);
  }
  column.VisitSubColumns([&](const ColumnReader::SubColumn& sub) {
    largest = std::max(largest, LargestBlock(sub.column));
  });
  return largest;
}

}  // namespace irs
