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
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/sorting/row_sort.hpp>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/data_chunk.hpp>
#include <iresearch/common/types/row/tuple_data_layout.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <iresearch/function/create_sort_key.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/merge.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/merge/merge_item.hpp"
#include "iresearch/index/merge/merged_postings.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/math_utils.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {
namespace {

class SegmentKeyReader final : public duckdb::PresortedMergeReader {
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

class SegmentKeys final : public duckdb::PresortedMergeInput {
 public:
  SegmentKeys(const SegmentView& reader, std::span<const KeyColumn> keys,
              const duckdb::GlobalObjectCache::Scope* cache)
    : _reader{reader}, _keys{keys}, _cache{cache} {}

  duckdb::idx_t Count() const final { return _reader.Docs(); }

  std::unique_ptr<duckdb::PresortedMergeReader> CreateReader() const final {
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
      _sort{std::in_place, keys.types, keys.modifiers, rows},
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
    _sort->SortRun();
    _sorted = _appended;
  }

  void Merge() {
    const auto count = std::min(_rows - _merged, kMergeStepRows);
    const auto written =
      _sort->MergeRuns(std::span{_permutation}.subspan(_merged, count));
    SDB_ASSERT(written == count);
    for (auto row = _merged; row != _merged + written; ++row) {
      _rank_rows[_permutation[row]] = static_cast<uint32_t>(row);
    }
    _merged += written;
    if (_merged == _rows) {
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
  std::optional<duckdb::RowSort> _sort;
  duckdb::DataChunk _chunk;
  std::vector<duckdb::sel_t> _live;
  std::optional<SegmentKeyReader> _reader;
  std::vector<uint32_t> _permutation;
  std::vector<uint32_t> _rank_rows;
  Phase _phase = Phase::Read;
  size_t _input = 0;
  uint32_t _first = 0;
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
  ExpandItem(KeyOrder& order, const duckdb::PresortedMerge& merge,
             size_t partition)
    : _order{order},
      _merge{merge},
      _partition{partition},
      _state{merge.BeginMerge(partition)} {}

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
  const duckdb::PresortedMerge& _merge;
  size_t _partition;
  duckdb::PresortedMergeState _state;
  std::vector<duckdb::PresortedRun> _runs;
  size_t _run = 0;
  uint64_t _offset = 0;
};

uint64_t KeyOrder::CursorBytes(uint64_t rows) const noexcept {
  if (rows == 0) {
    return 0;
  }
  return std::min<uint64_t>(rows, STANDARD_VECTOR_SIZE) * _cursor_row_bytes +
         STANDARD_VECTOR_SIZE * _key_row_bytes;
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
  duckdb::PresortedKeyEncoder encoder{keys.types, keys.modifiers};
  std::vector<std::string> first;
  first.reserve(order.size());
  for (const auto& input : doc_map) {
    SegmentKeyReader reader{*input.reader, keys.columns, nullptr};
    first.emplace_back(encoder.Encode(reader, 0).AsView());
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
    for (const auto& key : _keys.columns) {
      _key_bytes += DecodedEstimate(*input.reader, key.id);
    }
  }
  for (const auto& key : _keys.columns) {
    const auto width = duckdb::TupleDataLayout::GetSortKeyWidth(key.type);
    _key_width = _key_width == duckdb::DConstants::INVALID_INDEX ||
                     width == duckdb::DConstants::INVALID_INDEX
                   ? duckdb::DConstants::INVALID_INDEX
                   : _key_width + width;
  }
  _key_row_bytes = docs == 0 ? 0 : math::DivCeil64(_key_bytes, docs);
  const auto out_of_line = [&] -> uint64_t {
    if (_key_width == duckdb::DConstants::INVALID_INDEX) {
      return _key_row_bytes;
    }
    return _key_width > duckdb::string_t::INLINE_LENGTH ? _key_width : 0;
  }();
  _cursor_row_bytes = sizeof(duckdb::string_t) + out_of_line;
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
  std::vector<std::shared_ptr<duckdb::PresortedMergeInput>> keys;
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
        .open = duckdb::RowSort::Bytes(_key_width, _rows, _key_bytes) +
                2 * permutation,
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
  auto mask = MakeGenericDocsMask(Reader(input));
  VisitLive(mask, begin, begin + count,
            [&](uint32_t window, std::span<const uint32_t> live) {
              for (const auto offset : live) {
                auto& doc = remap.id_map[window + offset];
                SDB_ASSERT(doc_limits::eof(doc));
                _order->Set(part.next, input);
                doc = part.next;
                span.first = std::min(span.first, part.next);
                span.last = part.next++;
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
  constexpr auto kVariable = duckdb::DConstants::INVALID_INDEX;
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
    const auto width = duckdb::TupleDataLayout::GetSortKeyWidth(column->Type());
    footprint.key_width = footprint.key_width == kVariable || width == kVariable
                            ? kVariable
                            : footprint.key_width + width;
    footprint.key_bytes += columns.DecodedBytes(key.column);
  }
  footprint.widest_term = InputTermBuffer(input);
  return footprint;
}

uint64_t InputTermBuffer(const SegmentView& input) {
  uint64_t widest = 0;
  for (const auto id : input.FieldIds()) {
    for (const auto* field : input.Fields(id)) {
      widest = std::max(widest, ReorderedPostings::BufferBytes(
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
  total.widest_term += input.widest_term;
  total.key_bytes += input.key_bytes;
  total.key_width = std::max(total.key_width, input.key_width);
}

uint64_t PermutedMergeBytes(const SortFootprint& total) noexcept {
  constexpr uint64_t kOrderRowBytes =
    2 * sizeof(uint32_t) + sizeof(doc_id_t) + sizeof(uint16_t);
  constexpr uint64_t kKeptRowBytes =
    sizeof(uint32_t) + 2 * sizeof(doc_id_t) + sizeof(uint16_t);
  if (total.key_width == 0) {
    return 0;
  }
  const auto order =
    duckdb::RowSort::Bytes(total.key_width, total.rows, total.key_bytes) +
    total.rows * kOrderRowBytes;
  const auto kept = total.rows * kKeptRowBytes +
                    std::max(total.widest_column, total.widest_term);
  return std::max(order, kept);
}

}  // namespace irs
