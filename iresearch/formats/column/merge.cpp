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

#include "iresearch/formats/column/merge.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <iresearch/common/type_visitor.hpp>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/array_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/immutable_strings.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/column_reader.hpp"
#include "iresearch/formats/column/column_writer.hpp"
#include "iresearch/formats/column/geometry_column_reader.hpp"
#include "iresearch/formats/column/hot_column_reader.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/docs_mask/docs_mask.hpp"
#include "iresearch/index/merge/merge_order.hpp"
#include "iresearch/index/segment_reader.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/math_utils.hpp"

namespace irs {
namespace {

std::vector<std::pair<field_id, const ColumnReader*>> OrderedColumns(
  std::span<const MergeSource> sources,
  const IndexFieldOptions* field_options) {
  std::vector<std::pair<field_id, const ColumnReader*>> ordered_cols;
  containers::FlatHashSet<field_id> seen_ids;
  for (const auto& s : sources) {
    if (!s.col_reader) {
      continue;
    }
    for (const auto& col : s.reader->Columns()) {
      if (field_options &&
          field_options->GetFieldKind(col->Id()) == FieldKind::None) {
        continue;
      }
      if (seen_ids.insert(col->Id()).second) {
        ordered_cols.emplace_back(col->Id(), col);
      }
    }
  }
  return ordered_cols;
}

const ColumnReader* ColumnOf(const MergeSource& source, field_id column) {
  return source.col_reader ? source.reader->Column(column) : nullptr;
}

bool IngestsLists(const duckdb::LogicalType& type) {
  if (type.InternalType() == duckdb::PhysicalType::LIST) {
    return true;
  }
  if (type.id() != duckdb::LogicalTypeId::STRUCT) {
    return false;
  }
  return absl::c_any_of(
    duckdb::StructType::GetChildTypes(type), [](const auto& field) {
      return field.second.InternalType() == duckdb::PhysicalType::LIST;
    });
}

constexpr uint64_t kOrderedRowsInFlight = uint64_t{1} << 19;
constexpr uint64_t kOrderedStepMin = 64;

uint32_t OrderedStep(size_t inputs) {
  const auto rows =
    std::clamp<uint64_t>(kOrderedRowsInFlight / std::max<size_t>(inputs, 1),
                         kOrderedStepMin, STANDARD_VECTOR_SIZE);
  return static_cast<uint32_t>(std::bit_floor(rows));
}

constexpr uint64_t kKeptWindowRows =
  STANDARD_VECTOR_SIZE + doc_limits::kDocsSlack;

uint32_t ValuedIn(std::span<const duckdb::sel_t> kept, uint64_t take) {
  return static_cast<uint32_t>(
    absl::c_lower_bound(kept, static_cast<duckdb::sel_t>(take)) - kept.begin());
}

bool FixedRows(const duckdb::LogicalType& type) {
  switch (type.InternalType()) {
    case duckdb::PhysicalType::STRUCT:
      return type.id() != duckdb::LogicalTypeId::VARIANT &&
             absl::c_all_of(
               duckdb::StructType::GetChildTypes(type),
               [](const auto& child) { return FixedRows(child.second); });
    case duckdb::PhysicalType::ARRAY:
      return FixedRows(duckdb::ArrayType::GetChildType(type));
    default:
      return duckdb::TypeIsConstantSize(type.InternalType());
  }
}

}  // namespace

uint64_t DecodedEstimate(const SegmentView& segment, field_id column) {
  const auto& columns = segment.Base().Reader();
  if (const auto recorded = columns.DecodedBytes(column); recorded != 0) {
    return recorded;
  }
  const auto* reader = columns.Column(column);
  if (!reader) {
    return 0;
  }
  const auto fixed = reader->RowCount() * NullRowBytes(reader->Type());
  return FixedRows(reader->Type()) ? fixed : fixed + StoredBytes(*reader);
}

std::vector<uint64_t> SourceRowGroupStarts(const MergeSource& source,
                                           uint64_t row_group_size) {
  if (const auto recorded = source.col_reader->RowGroupStarts();
      !recorded.empty()) {
    return {recorded.begin(), recorded.end()};
  }
  const uint64_t docs = source.reader->Docs();
  std::vector<uint64_t> starts;
  starts.reserve(docs == 0 ? 0 : (docs - 1) / row_group_size + 1);
  for (uint64_t start = 0; start < docs; start += row_group_size) {
    starts.push_back(start);
  }
  return starts;
}

std::vector<std::unique_ptr<ColumnReader>> ConcatInMemory(
  duckdb::DatabaseInstance& db, std::span<const MergeSource> sources,
  const IndexFieldOptions* field_options) {
  SDB_ASSERT(absl::c_none_of(
    sources, [](const MergeSource& s) { return s.reader->HasDeletes(); }));
  const auto ordered = OrderedColumns(sources, field_options);
  std::vector<std::unique_ptr<ColumnReader>> columns;
  columns.reserve(ordered.size());
  std::vector<HotColumnPart> parts(sources.size());
  for (const auto& [id, first_col] : ordered) {
    for (size_t i = 0; i < sources.size(); ++i) {
      const auto& s = sources[i];
      parts[i] = {.column = s.col_reader ? s.reader->Column(id) : nullptr,
                  .rows = s.alive_count};
    }
    const auto distinct = field_options
                            ? field_options->GetColumnOptions(id).distinct
                            : DistinctStats::None;
    columns.push_back(
      HotColumnReader::Concat(db, id, first_col->Type(), distinct, parts));
  }
  return columns;
}

uint64_t ColumnMerger::KeptRowsBytes(uint64_t docs, uint64_t live) noexcept {
  return (live + kKeptWindowRows) * sizeof(duckdb::sel_t) +
         (math::DivCeil64(docs, STANDARD_VECTOR_SIZE) + 1) * sizeof(uint32_t);
}

std::span<duckdb::sel_t> ColumnMerger::KeptFor(size_t si, uint64_t pos) {
  auto& kept = _kept_rows[si];
  kept.once.Call([&] {
    SDB_ASSERT(kept.rows.empty() && kept.starts.empty());
    const auto& source = _sources[si];
    auto mask = MakeGenericDocsMask(*source.reader);
    const uint64_t docs = source.reader->Docs();
    const auto windows = math::DivCeil64(docs, STANDARD_VECTOR_SIZE);
    kept.rows.reserve(source.alive_count + kKeptWindowRows);
    kept.starts.reserve(windows + 1);
    kept.starts.push_back(0);
    for (uint64_t w = 0; w != windows; ++w) {
      const auto at = kept.rows.size();
      kept.rows.resize(at + kKeptWindowRows);
      const auto begin = w * STANDARD_VECTOR_SIZE;
      const auto count = static_cast<uint32_t>(
        std::min<uint64_t>(docs - begin, STANDARD_VECTOR_SIZE));
      kept.rows.resize(at + mask.FillLive(begin, count, kept.rows.data() + at));
      kept.starts.push_back(static_cast<uint32_t>(kept.rows.size()));
    }
    SDB_ASSERT(kept.rows.size() == source.alive_count);
  });
  const size_t w = pos / STANDARD_VECTOR_SIZE;
  SDB_ASSERT(w + 1 < kept.starts.size());
  return std::span{kept.rows}.subspan(kept.starts[w],
                                      kept.starts[w + 1] - kept.starts[w]);
}

auto& ColumnMerger::Slot(this auto& self, field_id column) {
  const auto it = self._slots.find(column);
  SDB_ASSERT(it != self._slots.end());
  return it->second;
}

const ColumnReader& ColumnMerger::First(field_id column) const {
  return *Slot(column).first;
}

ColumnOptions ColumnMerger::Options(field_id column) const {
  return _field_options ? _field_options->GetColumnOptions(column)
                        : ColumnOptions{};
}

ColCodecParams ColumnMerger::CodecParams(const ColumnOptions& opts) const {
  return _field_options ? _field_options->CodecParams(opts) : ColCodecParams{};
}

ColumnWriterOptions ColumnMerger::WriterOptions(field_id column) const {
  const auto opts = Options(column);
  return {
    .skip_validity = opts.skip_validity,
    .row_group_size = _row_group_size,
    .compression = opts.compression,
    .codec_params = CodecParams(opts),
  };
}

ColumnWriter& ColumnMerger::OpenPart(field_id column, uint32_t part,
                                     uint64_t first_row,
                                     ColWriter& output) const {
  return output.OpenColumnPart(column, part, first_row, First(column).Type(),
                               WriterOptions(column));
}

struct ColumnMerger::Batch {
  uint64_t at = 0;
  const duckdb::Vector* values = nullptr;
  duckdb::idx_t count = 0;
  size_t source = 0;
  duckdb::GeometryShape shape;
};

class ColumnMerger::Cursor {
 public:
  virtual ~Cursor() = default;

  virtual bool Next(Batch& out) = 0;
};

class ColumnMerger::RowsCursor final : public Cursor {
 public:
  RowsCursor(ColumnMerger& merger, field_id column, uint64_t begin,
             uint64_t end, bool keep_numbers)
    : _merger{&merger},
      _column{column},
      _begin{begin},
      _end{end},
      _scratch{merger.First(column).Type()},
      _keep_numbers{keep_numbers} {}

  bool Next(Batch& out) final {
    while (_col || Open()) {
      if (_masked ? NextMasked(out) : NextPlain(out)) {
        return true;
      }
      _col = nullptr;
    }
    return false;
  }

 private:
  bool Open() {
    const auto sources = _merger->_sources;
    while (_next_source < sources.size() && _source_end < _end) {
      const auto si = _next_source++;
      const auto& s = sources[si];
      const uint64_t source_begin = _source_end;
      _source_end += s.alive_count;
      const uint64_t lo = std::max(_begin, source_begin);
      const uint64_t hi = std::min(_end, _source_end);
      const auto* col = ColumnOf(s, _column);
      if (lo >= hi || !col) {
        continue;
      }
      SDB_ASSERT(col->Type() == _scratch.vector.GetType());
      _col = col;
      _shapes = _keep_numbers ? col->ShreddedGeometry() : nullptr;
      _source = si;
      _source_begin = source_begin;
      _hi = hi;
      _total = col->RowCount();
      _state = col->InitScan(MergeReadContext(*s.col_reader, _merger->_cache,
                                              StreamsFrames(col->Type())));
      const uint64_t skip = lo - source_begin;
      _masked = s.reader->HasDeletes();
      if (_masked) {
        _pos = 0;
        _scanned = 0;
        _to_skip = skip;
        _need = hi - lo;
      } else {
        _stop = std::min(skip + (hi - lo), _total);
        _pos = std::min(skip, _stop);
        col->Skip(_state, _pos);
      }
      return true;
    }
    return false;
  }

  duckdb::Vector& Read(uint64_t row, duckdb::idx_t count,
                       duckdb::GeometryShape& shape) {
    const auto* numbers = _shapes ? _shapes->NumbersOf(row, count) : nullptr;
    if (!numbers) {
      auto& batch = _scratch.Reset();
      _col->Scan(_state, batch, count);
      return batch;
    }
    shape = numbers->shape;
    if (shape != _numbers_shape) {
      _numbers.emplace(numbers->shredded->type);
      _numbers_shape = shape;
    }
    auto& batch = _numbers->Reset();
    _shapes->ScanNumbers(_state, batch, count);
    return batch;
  }

  bool NextPlain(Batch& out) {
    if (_pos >= _stop) {
      return false;
    }
    auto take = std::min<duckdb::idx_t>(_stop - _pos, STANDARD_VECTOR_SIZE);
    if (_shapes) {
      take = std::min(take, _shapes->RowGroupSpan(_pos).end - _pos);
    }
    out = {.at = _source_begin + _pos, .count = take, .source = _source};
    out.values = &Read(_pos, take, out.shape);
    _pos += take;
    return true;
  }

  bool NextMasked(Batch& out) {
    for (; _pos < _total && _need != 0; _pos += STANDARD_VECTOR_SIZE) {
      const auto take =
        std::min<duckdb::idx_t>(_total - _pos, STANDARD_VECTOR_SIZE);
      const auto kept_idx = _merger->KeptFor(_source, _pos);
      const uint64_t kept_in_window = ValuedIn(kept_idx, take);
      if (_to_skip >= kept_in_window) {
        _to_skip -= kept_in_window;
        continue;
      }
      const auto kept = std::min(kept_in_window, _to_skip + _need) - _to_skip;
      const duckdb::SelectionVector sel{kept_idx.data() + _to_skip, kept};
      const uint64_t at = _hi - _need;
      _to_skip = 0;
      _need -= kept;
      _col->Skip(_state, _pos - _scanned);
      out = {.at = at, .count = kept, .source = _source};
      _selected.emplace(Read(_pos, take, out.shape), sel, kept);
      out.values = &*_selected;
      _scanned = _pos + take;
      _pos += STANDARD_VECTOR_SIZE;
      return true;
    }
    return false;
  }

  ColumnMerger* _merger;
  field_id _column;
  uint64_t _begin;
  uint64_t _end;
  ColumnReader::VectorScratch _scratch;
  std::optional<ColumnReader::VectorScratch> _numbers;
  std::optional<duckdb::Vector> _selected;
  const ColumnReader* _col = nullptr;
  const GeometryColumnReader* _shapes = nullptr;
  ColumnReader::ScanState _state;
  size_t _next_source = 0;
  size_t _source = 0;
  uint64_t _source_begin = 0;
  uint64_t _source_end = 0;
  uint64_t _hi = 0;
  uint64_t _total = 0;
  uint64_t _pos = 0;
  uint64_t _stop = 0;
  uint64_t _scanned = 0;
  uint64_t _to_skip = 0;
  uint64_t _need = 0;
  duckdb::GeometryShape _numbers_shape;
  bool _keep_numbers;
  bool _masked = false;
};

struct ColumnMerger::OrderedInput {
  OrderedInput(const duckdb::LogicalType& type, bool fresh, uint32_t step)
    : scratch{type, step}, fresh{fresh}, step{step}, pending_sel{step} {}

  duckdb::Vector& NextBatch() {
    if (fresh) {
      return owned.emplace(scratch.vector.GetType(), step);
    }
    return scratch.Reset();
  }

  const ColumnReader* col = nullptr;
  ColumnReader::ScanState state;
  ColumnReader::VectorScratch scratch;
  std::optional<duckdb::Vector> owned;
  bool fresh;
  uint32_t step;
  const duckdb::Vector* batch = nullptr;
  const duckdb::sel_t* rows = nullptr;
  std::vector<duckdb::sel_t> kept;
  duckdb::SelectionVector pending_sel;
  uint64_t valued = 0;
  uint64_t live = 0;
  uint64_t window = 0;
  uint64_t scanned = 0;
  uint64_t skip = 0;
  uint32_t at = 0;
  uint32_t size = 0;
  uint32_t pending = 0;
  uint32_t base = 0;
  bool masked = false;
};

void ColumnMerger::OpenOrdered(OrderedInput& in, size_t si, field_id column,
                               uint64_t live) {
  const auto& s = _sources[si];
  in.live = live;
  in.col = ColumnOf(s, column);
  if (!in.col) {
    return;
  }
  auto ctx =
    MergeReadContext(*s.col_reader, _cache, StreamsFrames(in.col->Type()));
  ctx->SetReadAhead(false);
  in.state = in.col->InitScan(std::move(ctx));
  const uint64_t total = in.col->RowCount();
  if (!s.reader->HasDeletes()) {
    in.valued = total;
    in.window = std::min(live, total);
    in.col->Skip(in.state, in.window);
    return;
  }
  in.masked = true;
  for (uint64_t pos = 0; pos < total; pos += STANDARD_VECTOR_SIZE) {
    const auto n = ValuedIn(
      KeptFor(si, pos), std::min<uint64_t>(total - pos, STANDARD_VECTOR_SIZE));
    if (in.valued <= live && live < in.valued + n) {
      in.window = pos;
      in.skip = live - in.valued;
    }
    in.valued += n;
  }
}

void ColumnMerger::LoadOrdered(OrderedInput& in, size_t si) {
  const uint64_t total = in.col->RowCount();
  auto& batch = in.NextBatch();
  in.batch = &batch;
  if (!in.masked) {
    const auto take = std::min<uint64_t>(total - in.window, in.step);
    in.col->Scan(in.state, batch, take);
    in.at = 0;
    in.size = static_cast<uint32_t>(take);
    in.window += take;
    return;
  }
  while (true) {
    const auto pos = in.window;
    const auto take = std::min<uint64_t>(total - pos, in.step);
    const auto kept = KeptFor(si, pos);
    const auto off = static_cast<duckdb::sel_t>(pos % STANDARD_VECTOR_SIZE);
    const auto first = absl::c_lower_bound(kept, off);
    const auto last = std::lower_bound(first, kept.end(),
                                       static_cast<duckdb::sel_t>(off + take));
    const auto n = static_cast<uint32_t>(last - first);
    in.window = pos + take;
    if (n <= in.skip) {
      in.skip -= n;
      continue;
    }
    in.col->Skip(in.state, pos - in.scanned);
    in.col->Scan(in.state, batch, take);
    in.scanned = pos + take;
    if (off == 0) {
      in.rows = kept.data();
    } else {
      in.kept.clear();
      for (auto it = first; it != last; ++it) {
        in.kept.emplace_back(*it - off);
      }
      in.rows = in.kept.data();
    }
    in.at = static_cast<uint32_t>(in.skip);
    in.size = n;
    in.skip = 0;
    return;
  }
}

class ColumnMerger::OrderedCursor final : public Cursor {
 public:
  OrderedCursor(ColumnMerger& merger, field_id column, uint64_t begin,
                uint64_t end)
    : _merger{&merger},
      _column{column},
      _type{merger.First(column).Type()},
      _inputs{merger._order->Inputs()},
      _live(merger._sources.size()),
      _last(merger._sources.size()),
      _cursors(merger._sources.size()),
      _fresh{IngestsLists(_type)},
      _step{OrderedStep(merger._sources.size())},
      _staging{_type},
      _null_row{duckdb::Value{_type}, duckdb::count_t{1}},
      _out_sel{STANDARD_VECTOR_SIZE},
      _row{begin},
      _run_end{begin},
      _end{end},
      _chunk_at{begin} {
    merger._order->LiveRowsBefore(begin, _live);
    merger._order->LiveRowsBefore(end, _last);
  }

  bool Next(Batch& out) final {
    Release();
    while (_row < _end) {
      if (_row == _run_end) {
        CloseRun();
        OpenRun();
      }
      auto& in = *_cursors[_input];
      if (in.live >= in.valued) {
        const auto take =
          _n == 0
            ? _run_end - _row
            : std::min<uint64_t>(_run_end - _row, STANDARD_VECTOR_SIZE - _n);
        if (_n != 0) {
          std::fill_n(_slot_input.begin() + _n, take, kNullSlot);
          _n += static_cast<uint32_t>(take);
          _nulls = true;
        }
        _row += take;
        in.live += take;
        if (_n == STANDARD_VECTOR_SIZE) {
          Flush(out);
          return true;
        }
        continue;
      }
      if (in.at == in.size) {
        if (in.pending != 0) {
          Flush(out);
          return true;
        }
        _merger->LoadOrdered(in, _input);
        continue;
      }
      const auto take = static_cast<uint32_t>(std::min<uint64_t>(
        {_run_end - _row, in.size - in.at, STANDARD_VECTOR_SIZE - _n}));
      if (_n == 0) {
        _chunk_at = _row;
      }
      if (in.pending == 0) {
        _active.push_back(_input);
      }
      for (uint32_t k = 0; k != take; ++k) {
        const auto at = in.at + k;
        in.pending_sel.set_index(in.pending + k, in.rows ? in.rows[at] : at);
        _slot_input[_n + k] = static_cast<uint16_t>(_input);
        _slot_index[_n + k] = static_cast<uint16_t>(in.pending + k);
      }
      in.pending += take;
      in.at += take;
      in.live += take;
      _n += take;
      _row += take;
      if (_n == STANDARD_VECTOR_SIZE) {
        Flush(out);
        return true;
      }
    }
    CloseRun();
    if (_n != 0) {
      Flush(out);
      return true;
    }
    return false;
  }

 private:
  static constexpr uint16_t kNullSlot = std::numeric_limits<uint16_t>::max();

  void OpenRun() {
    _input = _inputs[_row];
    _run_end = _row + 1;
    while (_run_end < _end && _inputs[_run_end] == _input) {
      ++_run_end;
    }
    auto& cursor = _cursors[_input];
    if (!cursor) {
      cursor = std::make_unique<OrderedInput>(_type, _fresh, _step);
      _merger->OpenOrdered(*cursor, _input, _column, _live[_input]);
    }
    _run_open = true;
  }

  void CloseRun() {
    if (!_run_open) {
      return;
    }
    _run_open = false;
    auto& cursor = _cursors[_input];
    if (cursor && cursor->live == _last[_input] && cursor->pending == 0) {
      cursor.reset();
    }
  }

  void Flush(Batch& out) {
    SDB_ASSERT(_n != 0);
    if (_active.size() == 1 && !_nulls) {
      auto& in = *_cursors[_active.front()];
      _result.emplace(*in.batch, in.pending_sel, _n);
    } else {
      auto& merged =
        _fresh ? _owned.emplace(_type, STANDARD_VECTOR_SIZE) : _staging.Reset();
      uint32_t off = 0;
      for (const auto a : _active) {
        auto& in = *_cursors[a];
        duckdb::ImmutableStrings::Copy(*in.batch, merged, in.pending_sel,
                                       in.pending, 0, off);
        in.base = off;
        off += in.pending;
      }
      if (_nulls) {
        duckdb::ImmutableStrings::Copy(_null_row, merged, 1, 0, off);
      }
      duckdb::FlatVector::SetSize(merged, off + (_nulls ? 1 : 0));
      for (uint32_t k = 0; k != _n; ++k) {
        _out_sel.set_index(k,
                           _slot_input[k] == kNullSlot
                             ? off
                             : _cursors[_slot_input[k]]->base + _slot_index[k]);
      }
      _result.emplace(merged, _out_sel, _n);
    }
    out = {.at = _chunk_at, .values = &*_result, .count = _n};
    _flushed = true;
  }

  void Release() {
    if (!_flushed) {
      return;
    }
    _flushed = false;
    for (const auto a : _active) {
      auto& cursor = _cursors[a];
      cursor->pending = 0;
      if (cursor->live == _last[a]) {
        cursor.reset();
      }
    }
    _active.clear();
    _n = 0;
    _nulls = false;
  }

  ColumnMerger* _merger;
  field_id _column;
  const duckdb::LogicalType& _type;
  MergeOrder::InputIds _inputs;
  std::vector<uint64_t> _live;
  std::vector<uint64_t> _last;
  std::vector<std::unique_ptr<OrderedInput>> _cursors;
  std::vector<uint32_t> _active;
  bool _fresh;
  uint32_t _step;
  ColumnReader::VectorScratch _staging;
  std::optional<duckdb::Vector> _owned;
  std::optional<duckdb::Vector> _result;
  const duckdb::Vector _null_row;
  duckdb::SelectionVector _out_sel;
  std::array<uint16_t, STANDARD_VECTOR_SIZE> _slot_input;
  std::array<uint16_t, STANDARD_VECTOR_SIZE> _slot_index;
  uint64_t _row;
  uint64_t _run_end;
  uint64_t _end;
  uint64_t _chunk_at;
  uint32_t _input = 0;
  uint32_t _n = 0;
  bool _nulls = false;
  bool _run_open = false;
  bool _flushed = false;
};

class ColumnMerger::PermutedCursor final : public Cursor {
 public:
  PermutedCursor(ColumnMerger& merger, field_id column)
    : _permutation{merger._order->Permutation()},
      _rows{static_cast<duckdb::idx_t>(_permutation.size())},
      _all{merger.First(column).Type(), _rows},
      _decode{merger, column, 0, _rows, false},
      _sel{STANDARD_VECTOR_SIZE} {}

  bool Next(Batch& out) final {
    if (!_decoded) {
      Batch in;
      if (_decode.Next(in)) {
        FillNulls(in.at);
        duckdb::ImmutableStrings::Copy(*in.values, _all, in.count, 0, in.at);
        _filled = in.at + in.count;
        out = {};
        return true;
      }
      FillNulls(_rows);
      duckdb::FlatVector::SetSize(_all, _rows);
      _decoded = true;
    }
    if (_first >= _rows) {
      return false;
    }
    const auto n =
      std::min<duckdb::idx_t>(_rows - _first, STANDARD_VECTOR_SIZE);
    for (duckdb::idx_t i = 0; i != n; ++i) {
      _sel.set_index(i, _permutation[_first + i]);
    }
    _result.emplace(_all, _sel, n);
    out = {.at = _first, .values = &*_result, .count = n};
    _first += n;
    return true;
  }

 private:
  void FillNulls(uint64_t end) {
    for (; _filled < end; ++_filled) {
      duckdb::FlatVector::SetNull(_all, _filled, true);
    }
  }

  std::span<const uint32_t> _permutation;
  duckdb::idx_t _rows;
  duckdb::Vector _all;
  RowsCursor _decode;
  duckdb::SelectionVector _sel;
  std::optional<duckdb::Vector> _result;
  uint64_t _filled = 0;
  duckdb::idx_t _first = 0;
  bool _decoded = false;
};

class ColumnMerger::DistinctMerger {
 public:
  DistinctMerger(const ColumnMerger& merger, field_id column)
    : _mode{merger.Options(column).distinct} {
    if (_mode == DistinctStats::None) {
      return;
    }
    _distinct = std::make_shared<duckdb::DistinctStatistics>();
    _reused.resize(merger._sources.size());
    for (size_t input = 0; input != _reused.size(); ++input) {
      if (merger.ReusesDistinct(column, input)) {
        _distinct->Merge(*ColumnOf(merger._sources[input], column)->Distinct());
        _reused[input] = true;
      }
    }
  }

  void Count(const Batch& batch) {
    if (_distinct && !_reused[batch.source]) {
      UpdateDistinct(*_distinct, _mode, *batch.values, batch.count, _hashes);
    }
  }

  void Finish(ColumnWriter& cw) {
    if (_distinct) {
      cw.SetDistinct(std::move(_distinct));
    }
  }

 private:
  DistinctStats _mode;
  std::shared_ptr<duckdb::DistinctStatistics> _distinct;
  std::vector<bool> _reused;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH, nullptr};
};

class ColumnMerger::Filler {
 public:
  Filler(std::unique_ptr<Cursor> cursor, ColumnWriter& cw, uint64_t end,
         DistinctMerger& distinct)
    : _cursor{std::move(cursor)}, _cw{&cw}, _end{end}, _distinct{&distinct} {}

  bool Step() {
    if (!_pending.values && _cursor) {
      if (!_cursor->Next(_pending)) {
        _cursor.reset();
      } else if (_pending.count == 0) {
        _pending = {};
        return true;
      }
    }
    const auto target = _pending.values ? _pending.at : _end;
    if (const auto next = _cw->NextRow(); next < target) {
      _cw->PadNullsTo(std::min(target, next + kPadRowsPerStep));
      return true;
    }
    if (_pending.values) {
      SDB_ASSERT(_cw->NextRow() == _pending.at);
      _cw->Append(*_pending.values, _pending.count, _pending.shape);
      _distinct->Count(_pending);
      _pending = {};
      return true;
    }
    return false;
  }

 private:
  std::unique_ptr<Cursor> _cursor;
  ColumnWriter* _cw;
  uint64_t _end;
  DistinctMerger* _distinct;
  Batch _pending;
};

class ColumnMerger::Copier {
 public:
  Copier(ColumnMerger& merger, field_id column, const ColumnRange& range,
         ColumnWriter& cw)
    : _first{range.first},
      _begin{range.begin},
      _end{range.end},
      _cw{&cw},
      _ctx{*merger._sources[range.input].col_reader},
      _from{*ColumnOf(merger._sources[range.input], column), _ctx},
      _starts{SourceRowGroupStarts(merger._sources[range.input],
                                   merger._row_group_size)},
      _at{range.first} {
    _next = static_cast<size_t>(absl::c_upper_bound(_starts, _first) -
                                _starts.begin());
  }

  bool Step() {
    const auto rows =
      std::min(_first + (_end - _begin), _from.Column().RowCount());
    if (_at < rows) {
      const auto stop =
        _next != _starts.size() ? std::min(_starts[_next++], rows) : rows;
      [[maybe_unused]] const bool done = _cw->CopyRows(
        _begin + (_at - _first), _from, _at, stop - _at, [] { return true; });
      SDB_ASSERT(done);
      _at = stop;
      if (_at < rows) {
        return true;
      }
    }
    _cw->PadNullsTo(_end);
    return false;
  }

 private:
  uint64_t _first;
  uint64_t _begin;
  uint64_t _end;
  ColumnWriter* _cw;
  ReadContext _ctx;
  ColumnSource _from;
  std::vector<uint64_t> _starts;
  uint64_t _at;
  size_t _next = 0;
};

class ColumnMerger::ColumnItem final : public MergeItem {
 public:
  ColumnItem(const ColumnMerger& merger, field_id column, ColWriter& output,
             ColumnWriter& cw, std::unique_ptr<Cursor> cursor, uint64_t rows)
    : _column{column},
      _output{&output},
      _cw{&cw},
      _distinct{merger, column},
      _fill{std::move(cursor), cw, rows, _distinct} {}

  bool Step() final {
    if (_fill.Step()) {
      return true;
    }
    _distinct.Finish(*_cw);
    _output->CloseColumn(_column);
    return false;
  }

 private:
  field_id _column;
  ColWriter* _output;
  ColumnWriter* _cw;
  DistinctMerger _distinct;
  Filler _fill;
};

class ColumnMerger::PartItem final : public MergeItem {
 public:
  PartItem(ColumnMerger& merger, field_id column, uint32_t part,
           std::span<const ColumnRange> ranges, ColWriter& output,
           const StagingBudget& budget)
    : _merger{&merger},
      _column{column},
      _part{part},
      _ranges{ranges},
      _output{&output},
      _cw{&merger.OpenPart(column, part, ranges.front().begin, output)},
      _distinct{merger, column} {
    _cw->SetBudget(budget);
  }

  bool Step() final {
    if (std::holds_alternative<std::monostate>(_run)) {
      if (_next == _ranges.size()) {
        _distinct.Finish(*_cw);
        _output->CloseColumnPart(_column, _part);
        return false;
      }
      const auto& range = _ranges[_next++];
      if (range.input == ColumnRange::kEncode) {
        _run.emplace<Filler>(
          _merger->RangeCursor(_column, range.begin, range.end), *_cw,
          range.end, _distinct);
      } else {
        _run.emplace<Copier>(*_merger, _column, range, *_cw);
      }
    }
    auto* fill = std::get_if<Filler>(&_run);
    if (!(fill ? fill->Step() : std::get<Copier>(_run).Step())) {
      _run.emplace<std::monostate>();
    }
    return true;
  }

 private:
  ColumnMerger* _merger;
  field_id _column;
  uint32_t _part;
  std::span<const ColumnRange> _ranges;
  ColWriter* _output;
  ColumnWriter* _cw;
  DistinctMerger _distinct;
  std::variant<std::monostate, Filler, Copier> _run;
  size_t _next = 0;
};

ColumnMerger::ColumnMerger(std::span<const MergeSource> sources,
                           const IndexFieldOptions* field_options,
                           const MergeOrder* order,
                           const duckdb::GlobalObjectCache::Scope& cache)
  : _sources{sources},
    _field_options{field_options},
    _order{order},
    _cache{&cache},
    _row_group_size{field_options ? field_options->row_group_size
                                  : uint32_t{DEFAULT_ROW_GROUP_SIZE}} {
  for (const auto& s : sources) {
    if (!s.col_reader) {
      continue;
    }
    _db = &s.col_reader->Database();
    for (const auto& col : s.reader->Columns()) {
      if (field_options &&
          field_options->GetFieldKind(col->Id()) == FieldKind::None) {
        continue;
      }
      if (_slots.try_emplace(col->Id(), ColumnSlot{.first = col}).second) {
        _ids.emplace_back(col->Id());
      }
    }
  }
  if (_ids.empty()) {
    return;
  }
  _kept_rows = std::make_unique<KeptRows[]>(sources.size());
}

uint64_t ColumnMerger::StoredBytes(field_id column) const {
  uint64_t bytes = 0;
  for (size_t input = 0; input != _sources.size(); ++input) {
    bytes += StoredBytes(column, input);
  }
  return bytes;
}

uint64_t ColumnMerger::StoredBytes(field_id column, size_t input) const {
  const auto* col = ColumnOf(_sources[input], column);
  return col ? irs::StoredBytes(*col) : 0;
}

uint64_t ColumnMerger::RowBytes(field_id column) const {
  uint64_t bytes = 0;
  uint64_t rows = 0;
  for (const auto& source : _sources) {
    if (const auto* col = ColumnOf(source, column)) {
      bytes += DecodedEstimate(*source.reader, column);
      rows += col->RowCount();
    }
  }
  const auto null_row = NullRowBytes(First(column).Type());
  return rows == 0 ? null_row
                   : std::max(math::DivCeil64(bytes, rows), null_row);
}

uint64_t ColumnMerger::ReadRows(field_id column) const {
  if (!_order) {
    return STANDARD_VECTOR_SIZE;
  }
  if (_order->Permuted()) {
    return _order->Rows();
  }
  const auto inputs = absl::c_count_if(_sources, [&](const MergeSource& s) {
    return ColumnOf(s, column) != nullptr;
  });
  return static_cast<uint64_t>(inputs) * OrderedStep(_sources.size());
}

uint64_t ColumnMerger::LargestBlock(field_id column, size_t input) const {
  const auto* col = ColumnOf(_sources[input], column);
  return col ? irs::LargestBlock(*col) : 0;
}

bool ColumnMerger::Splittable(field_id column) const {
  const auto opts = Options(column);
  return opts.distinct == DistinctStats::None &&
         !duckdb::TypeVisitor::Contains(First(column).Type(),
                                        duckdb::LogicalTypeId::VARIANT);
}

bool ColumnMerger::ReusesDistinct(field_id column, size_t input) const {
  const auto& source = _sources[input];
  const auto* col = ColumnOf(source, column);
  return !_order && col && !source.reader->HasDeletes() && !col->Patched() &&
         col->Distinct();
}

bool ColumnMerger::Copyable(field_id column, size_t input) const {
  const auto* col = ColumnOf(_sources[input], column);
  const auto& type = First(column).Type();
  return _field_options && col &&
         (Options(column).distinct == DistinctStats::None ||
          ReusesDistinct(column, input)) &&
         ColumnWriter::CopiesBlocks(*col, type, WriterOptions(column),
                                    ColumnWriter::MinShredSize(*_db, type));
}

std::unique_ptr<ColumnMerger::Cursor> ColumnMerger::RangeCursor(field_id column,
                                                                uint64_t begin,
                                                                uint64_t end) {
  SDB_ASSERT(begin < end);
  SDB_ASSERT(!_order || !_order->Permuted());
  if (_order) {
    return std::make_unique<OrderedCursor>(*this, column, begin, end);
  }
  return std::make_unique<RowsCursor>(
    *this, column, begin, end, Options(column).distinct == DistinctStats::None);
}

std::unique_ptr<MergeItem> ColumnMerger::MergePart(
  field_id column, uint32_t part, std::span<const ColumnRange> ranges,
  ColWriter& output, const StagingBudget& budget) {
  SDB_ASSERT(!ranges.empty());
  return std::make_unique<PartItem>(*this, column, part, ranges, output,
                                    budget);
}

void ColumnMerger::Open(field_id column, ColWriter& output) const {
  output.OpenColumn(column, First(column).Type(), WriterOptions(column));
}

std::unique_ptr<MergeItem> ColumnMerger::MergeColumn(
  field_id column, ColWriter& output, const StagingBudget& budget) {
  auto& cw = output.OpenedColumn(column);
  cw.SetBudget(budget);
  uint64_t rows = 0;
  std::unique_ptr<Cursor> cursor;
  if (_order) {
    rows = _order->Rows();
    if (_order->Permuted()) {
      cursor = std::make_unique<PermutedCursor>(*this, column);
    } else {
      cursor = std::make_unique<OrderedCursor>(*this, column, 0, rows);
    }
  } else {
    for (const auto& source : _sources) {
      rows += source.alive_count;
    }
    cursor = std::make_unique<RowsCursor>(
      *this, column, 0, rows, Options(column).distinct == DistinctStats::None);
  }
  return std::make_unique<ColumnItem>(*this, column, output, cw,
                                      std::move(cursor), rows);
}

}  // namespace irs
