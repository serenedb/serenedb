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

#include "iresearch/index/merge/key_merge.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/merge/item.hpp"
#include "iresearch/index/merge/merged_postings.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/utils/sort/sorted_runs.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {
namespace {

uint64_t RunSortBytes(const KeyFootprint& keys, uint64_t rows) {
  return keys.ArrayBytes(rows) +
         keys.SortBytes(
           std::min<uint64_t>(rows, kMergeStepRows + STANDARD_VECTOR_SIZE));
}

class SegmentKeyReader final : public PresortedMergeReader {
 public:
  SegmentKeyReader(const SegmentView& reader, std::span<const KeyColumn> keys,
                   const duckdb::GlobalObjectCache::Scope* cache)
    : _cs{&reader.Base().Reader()}, _cache{cache} {
    for (const auto& key : keys) {
      _columns.emplace_back(
        std::make_unique<Column>(key.type, reader.Column(key.id)));
    }
  }

  void Read(duckdb::idx_t begin, duckdb::idx_t count,
            duckdb::DataChunk& keys) final {
    for (size_t c = 0; c != _columns.size(); ++c) {
      auto& column = *_columns[c];
      auto& out = keys.data[c];
      if (!column.reader || begin >= column.reader->RowCount()) {
        out.Reference(duckdb::Value{column.type}, duckdb::count_t{count});
        continue;
      }
      if (count == 1 && column.type.IsNested()) {
        ProbeRow(column, begin, out);
        continue;
      }
      if (count == 1) {
        if (!column.point) {
          column.point =
            std::make_unique<ColumnReader::PointReader>(*_cs, *column.reader);
          if (_cache) {
            column.point->SetCache(duckdb::GlobalObjectCache::Handle{*_cache});
          }
        }
        auto& value = column.value.Reset();
        column.point->FetchRow(begin, value, 0);
        duckdb::FlatVector::SetSize(value, 1);
        out.Reference(value);
        continue;
      }
      if (!column.state.ctx) {
        column.state = column.reader->InitScan(
          MergeReadContext(*_cs, _cache, StreamsFrames(column.type)));
        column.scratch.emplace(column.type);
      }
      SDB_ASSERT(begin >= column.position);
      if (begin > column.position) {
        column.reader->Skip(column.state, begin - column.position);
      }
      const auto stored =
        std::min<uint64_t>(count, column.reader->RowCount() - begin);
      auto& batch = column.scratch->Reset();
      column.reader->Scan(column.state, batch, stored);
      column.position = begin + stored;
      if (stored == count) {
        out.Reference(batch);
        continue;
      }
      duckdb::Vector padded{column.type, count};
      duckdb::VectorOperations::Copy(batch, padded, stored, 0, 0);
      duckdb::FlatVector::SetSize(padded, count);
      for (auto row = stored; row != count; ++row) {
        duckdb::FlatVector::SetNull(padded, row, true);
      }
      out.Reference(padded);
    }
    keys.SetCardinalityUnsafe(count);
  }

 private:
  struct Column {
    explicit Column(const duckdb::LogicalType& type, const ColumnReader* reader)
      : type{type}, reader{reader}, value{type, 1} {}

    duckdb::LogicalType type;
    const ColumnReader* reader;
    ColumnReader::ScanState state;
    std::optional<ColumnReader::VectorScratch> scratch;
    ColumnReader::ScanState probe;
    std::optional<ColumnReader::VectorScratch> probe_scratch;
    uint64_t probe_position = 0;
    std::unique_ptr<ColumnReader::PointReader> point;
    ColumnReader::VectorScratch value;
    uint64_t position = 0;
  };

  void ProbeRow(Column& column, uint64_t row, duckdb::Vector& out) {
    if (!column.probe.ctx) {
      auto ctx = std::make_shared<ReadContext>(*_cs);
      if (_cache) {
        ctx->SetCache(duckdb::GlobalObjectCache::Handle{*_cache});
      }
      column.probe = column.reader->InitScan(std::move(ctx));
      column.probe_scratch.emplace(column.type);
    } else if (row < column.probe_position) {
      column.probe = column.reader->InitScan(column.probe.ctx);
      column.probe_position = 0;
    }
    if (row > column.probe_position) {
      column.reader->Skip(column.probe, row - column.probe_position);
    }
    auto& value = column.probe_scratch->Reset();
    column.reader->Scan(column.probe, value, 1);
    column.probe_position = row + 1;
    out.Reference(value);
  }

  const SegmentReader* _cs;
  const duckdb::GlobalObjectCache::Scope* _cache;
  std::vector<std::unique_ptr<Column>> _columns;
};

class SegmentKeys final : public PresortedMergeInput {
 public:
  SegmentKeys(const SegmentView& reader, std::span<const KeyColumn> keys,
              const duckdb::GlobalObjectCache::Scope* cache)
    : _reader{reader}, _keys{keys}, _cache{cache} {}

  uint64_t Count() const final { return _reader.Docs(); }

  KeyRange Range(size_t column, const duckdb::LogicalType& type,
                 const duckdb::OrderModifiers& modifiers) const final {
    const auto& key = _keys[column];
    const auto* reader = _reader.Column(key.id);
    if (!reader) {
      return {.words = {}, .has_null = true};
    }
    const auto& statistics = reader->MergedStatistics();
    auto range = KeyRange::Of(type, modifiers, &statistics);
    range.has_null |= reader->RowCount() < _reader.Docs();
    return range;
  }

  std::unique_ptr<PresortedMergeReader> CreateReader() const final {
    return std::make_unique<SegmentKeyReader>(_reader, _keys, _cache);
  }

 private:
  const SegmentView& _reader;
  std::span<const KeyColumn> _keys;
  const duckdb::GlobalObjectCache::Scope* _cache;
};

class SortedRunsItem final : public MergeItem {
 public:
  SortedRunsItem(MergeDocMap& doc_map, const MergeKeys& keys, uint64_t rows,
                 const duckdb::GlobalObjectCache::Scope* cache,
                 MergeOrder& order)
    : _doc_map{doc_map},
      _keys{keys.columns},
      _cache{cache},
      _order{order},
      _rows{rows},
      _sort{std::in_place, keys.types, keys.modifiers, rows,
            KeyColumns::TextOwner::Columns},
      _runs{std::in_place, *_sort, rows},
      _live(STANDARD_VECTOR_SIZE + doc_limits::kDocsSlack) {
    _chunk.InitializeEmpty(keys.types);
  }

  bool Step() final {
    switch (_phase) {
      case Phase::Read:
        Read();
        return true;
      case Phase::Merge:
        Merge();
        return true;
      case Phase::Assign:
        return Assign();
    }
    SDB_UNREACHABLE();
  }

 private:
  enum class Phase : uint8_t {
    Read,
    Merge,
    Assign,
  };

  void Read() {
    if (_appended - _sorted >= kMergeStepRows) {
      SortRun();
      return;
    }
    while (!_reader && _input != _doc_map.size()) {
      const auto& reader = *_doc_map[_input].reader;
      if (reader.LiveDocs() != 0) {
        _reader.emplace(reader, _keys, _cache);
        _first = 0;
      } else {
        ++_input;
      }
    }
    if (!_reader) {
      if (_sorted != _appended) {
        SortRun();
        return;
      }
      SDB_ASSERT(_appended == _rows);
      _permutation.resize(_rows);
      _rank_rows.resize(_rows);
      _input = 0;
      _first = 0;
      _phase = Phase::Merge;
      return;
    }
    const auto& reader = *_doc_map[_input].reader;
    auto mask = MakeGenericDocsMask(reader);
    const auto count =
      std::min<uint32_t>(reader.Docs() - _first, STANDARD_VECTOR_SIZE);
    const auto alive = mask.FillLive(_first, count, _live.data());
    if (alive != 0) {
      _reader->Read(_first, count, _chunk);
      if (alive != count) {
        _chunk.Slice(duckdb::SelectionVector{_live.data(), alive}, alive);
      }
      _sort->Append(_chunk);
      _appended += alive;
    }
    _first += count;
    if (_first == reader.Docs()) {
      _reader.reset();
      ++_input;
    }
  }

  void SortRun() {
    _runs->SortRun();
    _sorted = _appended;
  }

  void Merge() {
    const auto count = std::min(_rows - _merged, kMergeStepRows);
    const auto written =
      _runs->Merge(std::span{_permutation}.subspan(_merged, count));
    SDB_ASSERT(written == count);
    for (auto row = _merged; row != _merged + written; ++row) {
      _rank_rows[_permutation[row]] = static_cast<uint32_t>(row);
    }
    _merged += written;
    if (_merged == _rows) {
      _runs.reset();
      _sort.reset();
      _phase = Phase::Assign;
    }
  }

  bool Assign() {
    const auto& reader = *_doc_map[_input].reader;
    auto* const id_map = _doc_map[_input].remap.id_map.data();
    auto mask = MakeGenericDocsMask(reader);
    const uint32_t end =
      std::min<uint64_t>(reader.Docs(), _first + kMergeStepRows);
    VisitLive(mask, _first, end,
              [&](uint32_t window, std::span<const uint32_t> live) {
                for (const auto doc : live) {
                  const auto row = _rank_rows[_rank++];
                  _order.Set(row, _input);
                  id_map[window + doc] = row;
                }
              });
    _first = end;
    if (_first != reader.Docs()) {
      return true;
    }
    _first = 0;
    if (++_input != _doc_map.size()) {
      return true;
    }
    SDB_ASSERT(_rank == _rows);
    _order.SetPermutation(std::move(_permutation));
    _rank_rows.clear();
    _rank_rows.shrink_to_fit();
    return false;
  }

  MergeDocMap& _doc_map;
  std::span<const KeyColumn> _keys;
  const duckdb::GlobalObjectCache::Scope* _cache;
  MergeOrder& _order;
  uint64_t _rows;
  std::optional<KeyColumns> _sort;
  std::optional<SortedRuns> _runs;
  duckdb::DataChunk _chunk;
  std::vector<duckdb::sel_t> _live;
  std::optional<SegmentKeyReader> _reader;
  std::vector<uint32_t> _permutation;
  std::vector<uint32_t> _rank_rows;
  Phase _phase = Phase::Read;
  uint32_t _first = 0;
  size_t _input = 0;
  uint64_t _appended = 0;
  uint64_t _sorted = 0;
  uint64_t _merged = 0;
  uint64_t _rank = 0;
};

class FinishOrderItem final : public MergeItem {
 public:
  explicit FinishOrderItem(MergeOrder& order) noexcept : _order{order} {}

  bool Step() final { return _order.FinishStep(); }

 private:
  MergeOrder& _order;
};

}  // namespace

class KeyOrder::ConcatItem final : public MergeItem {
 public:
  explicit ConcatItem(KeyOrder& order) noexcept : _order{order} {}

  bool Step() final {
    if (_input == _order._doc_map.size()) {
      return false;
    }
    const auto& reader = _order.Reader(_input);
    if (_first == 0) {
      _order._isolated[_input] = _next;
    }
    auto* const id_map = _order._doc_map[_input].remap.id_map.data();
    auto mask = MakeGenericDocsMask(reader);
    const uint32_t end =
      std::min<uint64_t>(reader.Docs(), _first + kMergeStepRows);
    VisitLive(mask, _first, end,
              [&](uint32_t window, std::span<const uint32_t> live) {
                for (const auto doc : live) {
                  _order._order->Set(_next, _input);
                  id_map[window + doc] = _next++;
                }
              });
    _first = end;
    if (_first != reader.Docs()) {
      return true;
    }
    _first = 0;
    return ++_input != _order._doc_map.size();
  }

 private:
  KeyOrder& _order;
  size_t _input = 0;
  uint32_t _first = 0;
  uint32_t _next = 0;
};

class KeyOrder::ExpandItem final : public MergeItem {
 public:
  ExpandItem(KeyOrder& order, const PresortedMerge& merge, size_t partition)
    : _order{order},
      _merge{merge},
      _partition{partition},
      _state(merge.BeginMerge(partition)) {}

  bool Step() final {
    if (_run == _runs.size()) {
      if (_state.Done()) {
        return false;
      }
      _runs.clear();
      _run = 0;
      _state.Merge(_runs, STANDARD_VECTOR_SIZE);
    }
    for (auto budget = kMergeStepRows; budget != 0 && _run != _runs.size();) {
      const auto& run = _runs[_run];
      SDB_ASSERT(run.input < _order._doc_map.size());
      SDB_ASSERT(_merge.PartitionBegin(_partition, run.input) <= run.begin);
      SDB_ASSERT(run.begin + run.count <=
                 _merge.PartitionBegin(_partition + 1, run.input));
      const auto count = std::min<uint64_t>(budget, run.count - _offset);
      _order.Place(_partition, static_cast<size_t>(run.input),
                   run.begin + _offset, count);
      budget -= count;
      _offset += count;
      if (_offset == run.count) {
        ++_run;
        _offset = 0;
      }
    }
    return _run != _runs.size() || !_state.Done();
  }

 private:
  KeyOrder& _order;
  const PresortedMerge& _merge;
  size_t _partition;
  PresortedMergeState _state;
  std::vector<PresortedRun> _runs;
  size_t _run = 0;
  uint64_t _offset = 0;
};

uint64_t KeyOrder::CursorBytes(uint64_t rows) const noexcept {
  constexpr uint64_t kReadsHeld = 2;
  return std::min(rows, kReadsHeld * PresortedMerge::kRowsPerRead) *
           _cursor_row_bytes +
         std::min(rows, PresortedMerge::kRowsPerRead) * _key_row_bytes;
}

void KeyOrder::PlanParts() {
  const auto& merge = *_merge;
  const auto count = static_cast<size_t>(merge.PartitionCount());
  std::vector<uint64_t> live_in(count);
  std::vector<uint64_t> memory(count, PartitionBytes());
  for (size_t i = 0; i != _doc_map.size(); ++i) {
    const auto mask = MakeGenericDocsMask(Reader(i));
    for (size_t p = 0; p != count; ++p) {
      const auto first = merge.PartitionBegin(p, i);
      const auto end = merge.PartitionBegin(p + 1, i);
      live_in[p] += end - first - mask.CountIn(first, end);
      memory[p] += CursorBytes(end - first);
    }
  }
  _parts.resize(count);
  for (size_t p = 0; p != count; ++p) {
    _parts[p].memory = memory[p];
  }
  uint64_t next = 0;
  for (size_t p = 0; p != count; ++p) {
    _parts[p].next = next;
    next += live_in[p];
    _parts[p].end = next;
    _parts[p].spans.resize(_doc_map.size());
  }
}

MergeKeys::MergeKeys(const MergeDocMap& doc_map,
                     std::span<const SortKey> spec) {
  for (const auto& key : spec) {
    for (const auto& input : doc_map) {
      const auto* column = input.reader->Column(key.column);
      if (!column) {
        continue;
      }
      columns.emplace_back(key.column, column->Type());
      types.emplace_back(column->Type());
      modifiers.emplace_back(key.order, key.null_order);
      break;
    }
  }
}

std::vector<size_t> OrderByFirstRow(const MergeDocMap& doc_map,
                                    std::span<const SortKey> spec) {
  std::vector<size_t> order(doc_map.size());
  absl::c_iota(order, size_t{0});
  const MergeKeys keys{doc_map, spec};
  SDB_ASSERT(!keys.columns.empty());
  duckdb::DataChunk row;
  row.Initialize(duckdb::Allocator::DefaultAllocator(), keys.types);
  std::vector<std::string> first;
  first.reserve(order.size());
  for (const auto& input : doc_map) {
    SegmentKeyReader reader{*input.reader, keys.columns, nullptr};
    row.Reset();
    reader.Read(0, 1, row);
    duckdb::Vector key{duckdb::LogicalType::BLOB, 1};
    duckdb::CreateSortKeyHelpers::CreateSortKey(row, keys.modifiers, key);
    first.emplace_back(
      duckdb::FlatVector::GetData<duckdb::string_t>(key)[0].AsView());
  }
  absl::c_stable_sort(
    order, [&](size_t lhs, size_t rhs) { return first[lhs] < first[rhs]; });
  return order;
}

void KeyOrder::Begin(size_t partitions) {
  _isolated.assign(_doc_map.size(), kNotIsolated);
  uint64_t docs = 0;
  for (const auto& input : _doc_map) {
    _rows += input.reader->LiveDocs();
    docs += input.reader->Docs();
  }
  uint64_t key_bytes = 0;
  for (const auto& key : _keys.columns) {
    uint64_t bytes = 0;
    for (const auto& input : _doc_map) {
      bytes += DecodedEstimate(*input.reader, key.id);
    }
    _footprint.AddColumn(key.type, bytes);
    key_bytes += bytes;
  }
  const auto per_doc = [docs](uint64_t bytes) {
    return docs == 0 ? 0 : math::DivCeil64(bytes, docs);
  };
  _key_row_bytes = per_doc(key_bytes);
  _cursor_row_bytes =
    sizeof(uint64_t) + _footprint.row_bytes + per_doc(_footprint.text_bytes);
  const auto inputs = static_cast<uint32_t>(_doc_map.size());
  const Phase init{
    .kind = PhaseKind::Init,
    .items = inputs + 1,
    .cost = _rows / (inputs + 1) + 1,
  };
  const Phase finish{
    .kind = PhaseKind::Finish,
    .items = 1,
    .cost = _rows + 1,
  };
  if (_keys.columns.empty() || _rows == 0) {
    _phases = {
      init,
      {.kind = PhaseKind::Concat, .items = 1, .cost = _rows + 1},
      finish,
    };
    return;
  }
  if (!_presorted) {
    _permuted = true;
    _phases = {
      init,
      {.kind = PhaseKind::SortRuns, .items = 1, .cost = 2 * _rows + 1},
      finish,
    };
    return;
  }
  std::vector<std::shared_ptr<PresortedMergeInput>> keys;
  for (const auto& input : _doc_map) {
    keys.emplace_back(
      std::make_shared<SegmentKeys>(*input.reader, _keys.columns, _cache));
  }
  _merge.emplace(_keys.types, _keys.modifiers, std::move(keys));
  _partition.emplace(_merge->BeginPartition(partitions));
  _expand_bytes = PartitionBytes();
  for (const auto& input : _doc_map) {
    _expand_bytes += CursorBytes(input.reader->Docs());
  }
  const auto parts = static_cast<uint32_t>(std::max<size_t>(partitions, 1));
  _phases = {
    init,
    {.kind = PhaseKind::Split, .items = 1, .cost = 1},
    {.kind = PhaseKind::Locate, .items = inputs, .cost = 1},
    {.kind = PhaseKind::PlanParts, .items = 1, .cost = inputs + 1},
    {.kind = PhaseKind::Expand, .items = parts, .cost = _rows / parts + 1},
    {.kind = PhaseKind::Isolate, .items = 1, .cost = inputs + 1},
    finish,
  };
}

std::unique_ptr<MergeItem> KeyOrder::StartItem(size_t phase, size_t index) {
  const auto call = [](auto&& work) {
    return MakeFunctionItem(
      [work = std::forward<decltype(work)>(work)]() mutable {
        work();
        return false;
      });
  };
  SDB_ASSERT(phase < _phases.size());
  switch (_phases[phase].kind) {
    case PhaseKind::Init:
      if (index == _doc_map.size()) {
        return call([this] { _order.emplace(_doc_map.size(), _rows); });
      }
      return call([this, index] {
        auto& input = _doc_map[index];
        input.remap.id_map.resize(input.reader->Docs(), doc_limits::kEOF);
        if (_merge) {
          _merge->Sample(*_partition, index);
        }
      });
    case PhaseKind::Concat:
      return std::make_unique<ConcatItem>(*this);
    case PhaseKind::SortRuns:
      return std::make_unique<SortedRunsItem>(_doc_map, _keys, _rows, _cache,
                                              *_order);
    case PhaseKind::Split:
      return call([this] { _merge->Split(*_partition); });
    case PhaseKind::Locate:
      return call([this, index] { _merge->Locate(*_partition, index); });
    case PhaseKind::PlanParts:
      return call([this] {
        _merge->EndPartition(*_partition);
        _partition.reset();
        PlanParts();
      });
    case PhaseKind::Expand:
      SDB_ASSERT(_parts.size() <= _phases[phase].items);
      if (index >= _parts.size()) {
        return nullptr;
      }
      return std::make_unique<ExpandItem>(*this, *_merge, index);
    case PhaseKind::Isolate:
      return call([this] { IsolateInputs(); });
    case PhaseKind::Finish:
      return std::make_unique<FinishOrderItem>(*_order);
  }
  SDB_UNREACHABLE();
}

KeyOrder::ItemMemory KeyOrder::Memory(size_t phase, size_t index) const {
  SDB_ASSERT(phase < _phases.size());
  const auto inputs = _doc_map.size();
  switch (_phases[phase].kind) {
    case PhaseKind::Init: {
      const auto bytes = index == inputs
                           ? _rows * MergeOrder::InputIdBytes(inputs)
                           : IdMapBytes(Reader(index));
      return {.open = bytes, .held = bytes};
    }
    case PhaseKind::SortRuns: {
      const auto permutation = _rows * sizeof(uint32_t);
      return {
        .open = RunSortBytes(_footprint, _rows) + 3 * permutation,
        .held = permutation,
      };
    }
    case PhaseKind::Expand:
      if (_parts.empty()) {
        return {.open = _expand_bytes};
      }
      return {.open = index < _parts.size() ? _parts[index].memory : 0};
    case PhaseKind::Concat:
    case PhaseKind::Split:
    case PhaseKind::Locate:
    case PhaseKind::PlanParts:
    case PhaseKind::Isolate:
    case PhaseKind::Finish:
      return {};
  }
  SDB_UNREACHABLE();
}

void KeyOrder::Place(size_t partition, size_t input, uint64_t begin,
                     uint64_t count) {
  SDB_ASSERT(partition < _parts.size());
  auto& part = _parts[partition];
  auto& remap = _doc_map[input].remap;
  auto& span = part.spans[input];
  const auto place = [&](uint64_t row) {
    auto& doc = remap.id_map[row];
    SDB_ASSERT(doc_limits::eof(doc));
    _order->Set(part.next, input);
    doc = part.next;
    span.first = std::min(span.first, part.next);
    span.last = part.next++;
  };
  const auto* deleted = Reader(input).Deleted();
  if (!deleted || deleted->Empty()) {
    for (auto row = begin; row != begin + count; ++row) {
      place(row);
    }
    return;
  }
  auto mask = MakeGenericDocsMask(deleted);
  VisitLive(mask, begin, begin + count,
            [&](uint32_t window, std::span<const uint32_t> live) {
              for (const auto offset : live) {
                place(uint64_t{window} + offset);
              }
            });
}

void KeyOrder::IsolateInputs() {
  SDB_IF_FAILURE("irs::KeyOrder::Finish") {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("the order of a sorted merge of ", _doc_map.size(),
              " segments does not hold every live document once"));
  }
  std::vector<Span> spans(_doc_map.size());
  for (const auto& part : _parts) {
    SDB_ASSERT(part.next == part.end);
    for (size_t i = 0; i != spans.size(); ++i) {
      spans[i].first = std::min(spans[i].first, part.spans[i].first);
      spans[i].last = std::max(spans[i].last, part.spans[i].last);
    }
  }
  for (size_t i = 0; i != spans.size(); ++i) {
    if (spans[i].first <= spans[i].last &&
        spans[i].last - spans[i].first + 1 == Reader(i).LiveDocs()) {
      _isolated[i] = spans[i].first;
    }
  }
  _parts = {};
}

SortFootprint InputSortFootprint(const SegmentView& input,
                                 std::span<const SortKey> spec) {
  SortFootprint footprint{.rows = input.Docs()};
  const auto& columns = input.Base().Reader();
  uint64_t null_row = 0;
  for (const auto* column : columns.Columns()) {
    footprint.widest_column =
      std::max(footprint.widest_column, columns.DecodedBytes(column->Id()));
    null_row = std::max(null_row, NullRowBytes(column->Type()));
  }
  footprint.widest_column =
    std::max(footprint.widest_column, footprint.rows * null_row);
  for (const auto& key : spec) {
    const auto* column = columns.Column(key.column);
    if (!column) {
      continue;
    }
    footprint.keys.AddColumn(column->Type(), columns.DecodedBytes(key.column));
  }
  footprint.widest_term = WidestTerm(input);
  return footprint;
}

void TermFootprint::Add(const TermFootprint& other) noexcept {
  docs += other.docs;
  entry_bytes += other.entry_bytes;
}

uint64_t TermFootprint::Bytes() const noexcept {
  return entry_bytes + ReorderedPostings::SpareBytes(docs);
}

TermFootprint WidestTerm(const SegmentView& input) {
  TermFootprint widest;
  for (const auto id : input.FieldIds()) {
    for (const auto* field : input.Fields(id)) {
      widest.docs = std::max<uint64_t>(widest.docs, field->docs_count());
      widest.entry_bytes = std::max(
        widest.entry_bytes, ReorderedPostings::EntryBytes(
                              field->docs_count(), field->total_term_freq(),
                              field->meta().index_features));
    }
  }
  return widest;
}

void AddSortFootprint(SortFootprint& total,
                      const SortFootprint& input) noexcept {
  total.rows += input.rows;
  total.widest_column += input.widest_column;
  total.widest_term.Add(input.widest_term);
  total.keys.AddRows(input.keys);
}

uint64_t PermutedMergeBytes(const SortFootprint& total) noexcept {
  constexpr uint64_t kOrderRowBytes =
    3 * sizeof(uint32_t) + sizeof(doc_id_t) + sizeof(uint16_t);
  constexpr uint64_t kKeptRowBytes =
    sizeof(uint32_t) + 2 * sizeof(doc_id_t) + sizeof(uint16_t);
  if (total.keys.row_bytes == 0) {
    return 0;
  }
  const auto order =
    RunSortBytes(total.keys, total.rows) + total.rows * kOrderRowBytes;
  const auto kept = total.rows * kKeptRowBytes +
                    std::max(total.widest_column, total.widest_term.Bytes());
  return std::max(order, kept);
}

}  // namespace irs
