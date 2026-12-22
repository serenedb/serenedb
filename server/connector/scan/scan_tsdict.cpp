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

#include <absl/algorithm/container.h>

#include <array>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/common/types/string_heap.hpp>
#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/formats/column/column_reader.hpp>
#include <iresearch/index/hit_batcher.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/planner/expression/bound_columnref_expression.hpp>
#include <iresearch/planner/expression_iterator.hpp>
#include <iresearch/search/count/make.hpp>
#include <iresearch/search/count/term_counts.hpp>
#include <iresearch/search/detail/lazy_bitset.hpp>
#include <iresearch/search/detail/resolve.hpp>
#include <iresearch/search/detail/term_predicate.hpp>
#include <iresearch/search/docs/family.hpp>
#include <iresearch/search/docs/make.hpp>
#include <iresearch/search/fill/make.hpp>
#include <iresearch/search/filters/resolve_field.hpp>
#include <iresearch/search/queries/term_state.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/index_expression.hpp"
#include "connector/scan/scan_plan.h"
#include "connector/scan/scan_state.h"
#include "connector/term_dict.h"

namespace sdb::connector {
namespace {

constexpr uint64_t kRowBytes = 16;
constexpr uint64_t kCountBytes = 20;
constexpr uint64_t kEmitBytes = 24;
constexpr uint64_t kRowsPerCheckedValue = 256;

uint64_t RowBytes(const ScanGlobalState::TsDictRows& rows,
                  const irs::SegmentView& segment) {
  uint64_t bytes = 0;
  for (size_t i = 0; i != rows.columns.size(); ++i) {
    uint64_t stored = 0;
    if (const auto* column = segment.Column(rows.columns[i])) {
      stored = irs::StoredBytes(*column) / segment.Docs();
    }
    bytes += rows.uses[i] * (kRowBytes + stored);
  }
  return bytes;
}

struct TsDictRowReader {
  explicit TsDictRowReader(const ScanGlobalState& g)
    : batcher{g.ts_dict_rows.projections, irs::field_limits::invalid(), false,
              g.remote},
      executor{*g.client_context} {
    const auto& rows = g.ts_dict_rows;
    const auto& bind = g.Bind();
    columns.Initialize(*g.client_context, rows.types);
    values.reserve(bind.ts_dict.requests.size());
    accepts.reserve(bind.ts_dict.requests.size());
    for (const auto& request : bind.ts_dict.requests) {
      values.push_back(ResolveOverChunk(*request.value, columns,
                                        bind.RelationId(), rows.columns));
      executor.AddExpression(*values.back());
      accepts.push_back(request.having_filter
                          ? request.having_filter->CompileTermPredicate()
                          : nullptr);
    }
    executor.SetChunk(columns);
  }

  duckdb::idx_t Evaluate(size_t field, duckdb::Vector& value);

  irs::HitBatcher batcher;
  irs::doc_id_t stop_row = 0;
  duckdb::DataChunk columns;
  std::vector<std::unique_ptr<duckdb::Expression>> values;
  std::vector<irs::TermPredicate::ptr> accepts;
  duckdb::ExpressionExecutor executor;
};

duckdb::idx_t TsDictRowReader::Evaluate(size_t field, duckdb::Vector& value) {
  const auto rows = columns.size();
  executor.ExecuteExpression(field, value);
  const auto* predicate = accepts[field].get();
  if (!predicate) {
    return rows;
  }
  duckdb::UnifiedVectorFormat format;
  value.ToUnifiedFormat(format);
  const auto* texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
  duckdb::SelectionVector accepted{rows};
  duckdb::idx_t n = 0;
  for (duckdb::idx_t row = 0; row != rows; ++row) {
    const auto at = format.sel->get_index(row);
    if (format.validity.RowIsValid(at) &&
        predicate->Accepts(irs::ViewCast<irs::byte_type>(
          std::string_view{texts[at].GetData(), texts[at].GetSize()}))) {
      accepted.set_index(n++, row);
    }
  }
  if (n != rows) {
    value.Slice(accepted, n);
  }
  return n;
}

}  // namespace

struct TsDictLocalState final : public ScanLocalState {
  enum class CountMode {
    Meta,
    Masked,
    Where,
  };

  explicit TsDictLocalState(std::span<const TsDictField> fields) noexcept
    : fields{fields} {}

  std::span<const TsDictField> fields;
  CountMode count_mode = CountMode::Meta;
  const irs::QueryBuilder* where_query = nullptr;

  void StartSegment(const irs::SegmentView& seg, uint32_t seg_idx,
                    ScanGlobalState& g);
  duckdb::idx_t EmitChunk(duckdb::DataChunk& output,
                          duckdb::idx_t output_start);
  duckdb::idx_t EmitRows(duckdb::DataChunk& output);
  uint32_t LiveDocs(const irs::PostingMeta& term, bool count_all,
                    uint32_t ordinal = irs::count::TermCounts::kNoOrdinal);
  bool Accepts(irs::bytes_view term) const {
    return !_accepts || _accepts->Accepts(term);
  }

  void ReleasePlans() final {
    _live.reset();
    _term_counts = nullptr;
    _term_counts_cache.clear();
  }

 private:
  bool NextField();
  irs::TermIterator::ptr MakeDictSource(const TsDictField& field,
                                        const irs::TermReader& reader);
  irs::TermIterator::ptr MakeTermSource(const TsDictField& field,
                                        const irs::TermReader& reader);
  duckdb::idx_t EmitField(duckdb::DataChunk& output, duckdb::idx_t output_start,
                          duckdb::idx_t capacity);
  duckdb::idx_t AppendGroup(duckdb::DataChunk& output, duckdb::idx_t row);
  irs::detail::LazyBitset& Live();
  uint32_t WalkLive(irs::docs::Root& root, bool count_all);
  uint32_t GroupDocs(const irs::Filter& rows, bool count_all);
  void BindTermCounts(const irs::TermReader& reader);
  const irs::TermReader* Terms(const TsDictField& field) const;
  bool CountsEveryTerm(const TsDictField& field,
                       const irs::TermReader& reader) const;

  const irs::SegmentView* _seg = nullptr;
  const irs::TermReader* _reader = nullptr;
  ColFilterVerify _col_verify;
  std::unique_ptr<irs::detail::LazyBitset> _live;
  irs::count::TermCounts* _term_counts = nullptr;
  std::vector<irs::count::TermCounts::ptr> _term_counts_cache;
  irs::QueryBuilder::ptr _all_query;
  irs::doc_id_t _reach = 0;
  std::span<const TsDictGroup> _groups;
  const TsDictField* _field = nullptr;
  const TsDictField* _next_field = nullptr;
  CountMode _cursor_mode = CountMode::Meta;
  irs::TermIterator::ptr _cursor;
  irs::TermPredicate::ptr _accepts;

 public:
  void StartUnit(ScanGlobalState& g);
  void CountUnit(ScanGlobalState& g);
  void BeginEmit();
  uint32_t TermCount(irs::TermIterator& it, bool count_all);

  bool counting = false;
  bool emitting = false;
  bool reads_rows = false;

 private:
  uint32_t FieldIndex() const noexcept {
    return static_cast<uint32_t>(_field - fields.data());
  }
  ScanGlobalState::TsDictCounts& Counts() const noexcept {
    return _g->ts_dict_segments[_seg_idx].counts[FieldIndex()];
  }
  bool PrefersRows();
  void StartRows();
  bool NextRows();

  irs::DocRange _range;
  ScanGlobalState* _g = nullptr;
  const ScanGlobalState::TsDictCounts* _counts = nullptr;
  const TsDictField* _emit_fields = nullptr;
  uint32_t _seg_idx = 0;
  uint32_t _bound_seg = std::numeric_limits<uint32_t>::max();
  irs::doc_id_t _bound_end = 0;
  bool _segment_live = false;
  uint32_t _term_ordinal = 0;
  bool _from_counts = false;
  std::unique_ptr<TsDictRowReader> _rows;
  uint64_t _count_bytes = 0;
  uint64_t _emit_bytes = 0;
  uint64_t _row_bytes = 0;
  uint64_t _segment_units = 1;
  uint64_t _segment_rows = 1;
  bool _checks_values = false;
  size_t _rows_field = 0;
  irs::doc_id_t _next_row = irs::doc_limits::kEOF;
};

namespace {

constexpr uint32_t kPlanBatch = STANDARD_VECTOR_SIZE;

class MinMaxTermsIterator : public irs::TermIterator {
 public:
  MinMaxTermsIterator(const std::array<irs::bytes_view, 2>& terms,
                      size_t count) noexcept
    : _terms{terms}, _count{count} {}

  bool next() final {
    if (_next == _count) {
      return false;
    }
    ++_next;
    return true;
  }

  irs::bytes_view value() const noexcept final { return _terms[_next - 1]; }

  const irs::PostingMeta& cookie() const noexcept final { SDB_UNREACHABLE(); }

  irs::PostingPositions positions() const noexcept final { SDB_UNREACHABLE(); }

  irs::Attribute* GetMutable(irs::TypeInfo::type_id) noexcept final {
    return nullptr;
  }

 private:
  std::array<irs::bytes_view, 2> _terms;
  size_t _count;
  size_t _next = 0;
};

struct TsDictEmitContext {
  duckdb::string_t* term_data;
  duckdb::string_t* raw_data;
  int32_t* count_data;
  int64_t* freq_data;
  float* score_data;
  duckdb::StringHeap* term_heap;
  duckdb::StringHeap* raw_heap;
  bool needs_meta;
  const irs::TermBoost* boost;
  TsDictLocalState* state;
  TsDictLocalState::CountMode count_mode;
  duckdb::idx_t row;
  duckdb::idx_t end_row;
};

struct TsDictEmitter {
  explicit TsDictEmitter(TsDictEmitContext ctx) noexcept : ctx{ctx} {}

  void Emit(irs::bytes_view term, uint32_t docs) {
    const auto row = ctx.row;
    const auto* p = reinterpret_cast<const char*>(term.data());
    if (ctx.term_data) {
      ctx.term_data[row] = ctx.term_heap->AddString(p, term.size());
    }
    if (ctx.raw_data) {
      ctx.raw_data[row] = ctx.raw_heap->AddBlob(p, term.size());
    }
    if (ctx.count_data) {
      ctx.count_data[row] = static_cast<int32_t>(docs);
    }
    if (ctx.freq_data) {
      ctx.freq_data[row] = static_cast<int64_t>(meta->freq);
    }
    if (ctx.score_data) {
      ctx.score_data[row] = ctx.boost ? ctx.boost->value : irs::kNoBoost;
    }
    ++ctx.row;
  }

  uint32_t LiveDocs(irs::TermIterator& it) const {
    if (ctx.count_mode == TsDictLocalState::CountMode::Meta) {
      return meta ? meta->docs_count : 1;
    }
    return ctx.state->TermCount(it, ctx.count_data);
  }

  bool Next(irs::TermIterator& it) const {
    return ctx.count_mode == TsDictLocalState::CountMode::Meta ? it.next()
                                                               : it.skip();
  }

  void OnTerm(irs::TermIterator& it) {
    meta = ctx.needs_meta ? &it.cookie() : nullptr;
    const auto live_docs = LiveDocs(it);
    if (live_docs == 0) {
      return;
    }
    if (ctx.count_mode != TsDictLocalState::CountMode::Meta) {
      it.read();
    }
    if (ctx.state->Accepts(it.value())) {
      Emit(it.value(), live_docs);
    }
  }

  TsDictEmitContext ctx;
  const irs::PostingMeta* meta = nullptr;
};

}  // namespace

void TsDictLocalState::StartSegment(const irs::SegmentView& seg,
                                    uint32_t seg_idx, ScanGlobalState& g) {
  _seg = &seg;
  ReleasePlans();
  _all_query = {};
  _segment_live = false;
  _checks_values = false;
  Classify(g, seg_idx);
  if (seg_cls.segment_dead) {
    _next_field = nullptr;
    return;
  }
  _col_verify.Begin(seg, seg_cls.active, *g.client_context, filter_states);
  count_mode =
    seg.LiveDocs() != seg.Docs() || g.ts_dict_segments[seg_idx].rows_only
      ? CountMode::Masked
      : CountMode::Meta;
  where_query = nullptr;
  _next_field = fields.empty() ? nullptr : fields.data();
  if (g.filter) {
    where_query = &EnsureSegmentQuery(g, this, seg_idx);
    if (irs::QueryBuilder::IsEmpty(*where_query)) {
      _next_field = nullptr;
      return;
    }
    count_mode = CountMode::Where;
  }
  _segment_live = true;
  if (!_col_verify.Empty() && count_mode == CountMode::Meta) {
    count_mode = CountMode::Masked;
  }
  if (count_mode == CountMode::Meta) {
    return;
  }
  if (!where_query) {
    _all_query = MatchAllFilter().PrepareSegment(seg, {});
  }
  uint64_t values = 0;
  for (const auto& field : fields) {
    if (const auto* reader = Terms(field)) {
      values += field.having_filter ? field.having_filter->TermsToRead(*reader)
                                    : reader->size();
    }
  }
  _segment_units = unit.whole ? 1 : g.segments[seg_idx].groups.Count();
  _segment_rows = std::max<uint64_t>(
    1, where_query ? where_query->EstimateMatches() : seg.LiveDocs());
  _count_bytes = values * kCountBytes;
  _emit_bytes = values * kEmitBytes;
  _row_bytes = RowBytes(g.ts_dict_rows, seg);
  _checks_values = !g.ts_dict_segments[seg_idx].rows_only &&
                   !_col_verify.Empty() && values != 0 &&
                   absl::c_all_of(fields, &TsDictField::having_filter) &&
                   values * kRowsPerCheckedValue < seg.Docs() / _segment_units;
}

bool TsDictLocalState::CountsEveryTerm(const TsDictField& field,
                                       const irs::TermReader& reader) const {
  return !field.having_filter ||
         (!_checks_values &&
          field.slots[TsDictColumn::Score] ==
            duckdb::DConstants::INVALID_INDEX &&
          2 * field.having_filter->TermsToRead(reader) >= reader.size());
}

void TsDictLocalState::BindTermCounts(const irs::TermReader& reader) {
  _term_counts = nullptr;
  if (count_mode == CountMode::Meta || _checks_values) {
    return;
  }
  if (!irs::detail::DocOf(reader)) {
    return;
  }
  const auto field = FieldIndex();
  if (_term_counts_cache.size() <= field) {
    _term_counts_cache.resize(fields.size());
  }
  auto& slot = _term_counts_cache[field];
  if (!slot) {
    slot = irs::count::MakeTermCounts(Live(), reader, reader.size());
  }
  _term_counts = slot.get();
}

irs::detail::LazyBitset& TsDictLocalState::Live() {
  if (!_live) {
    const auto& query = where_query ? *where_query : *_all_query;
    SDB_ASSERT(!irs::QueryBuilder::IsEmpty(query));
    auto node = irs::fill::MakeRoot(query, _reach);
    EnsurePlanned(node != nullptr);
    auto* const table =
      _col_verify.Empty() || _checks_values ? nullptr : &_col_verify;
    if (auto* folded = table ? nullptr : node->Folded()) {
      _live = std::make_unique<irs::detail::LazyBitset>(
        std::move(*folded), irs::MakeGenericDocsMask(*_seg));
    } else {
      _live = std::make_unique<irs::detail::LazyBitset>(
        std::move(node), _seg->Docs(), irs::MakeGenericDocsMask(*_seg), table);
    }
    _live->SkipTo(_range.begin);
  }
  return *_live;
}

uint32_t TsDictLocalState::WalkLive(irs::docs::Root& root, bool count_all) {
  if (_checks_values) {
    _col_verify.Rewind();
  }
  auto& live = Live();
  uint32_t total = 0;
  irs::SlackBuf<irs::doc_id_t, kPlanBatch, irs::doc_limits::kDocsSlack> docs;
  const auto stop = std::min<irs::doc_id_t>(_range.end, _seg->Docs());
  for (auto at = _range.begin; at < stop;) {
    const irs::doc_id_t upto =
      at + std::min<irs::doc_id_t>(kPlanBatch, stop - at);
    const auto read = root.Run(at, upto, docs.data());
    at = upto;
    if (read == 0) {
      continue;
    }
    uint32_t n = 0;
    for (uint32_t i = 0; i != read; ++i) {
      if (live.Contains(docs[i])) {
        docs[n++] = docs[i];
      }
    }
    if (_checks_values) {
      n = _col_verify.Narrow(docs.data(), nullptr, n);
    }
    total += n;
    if (!count_all && total != 0) {
      return 1;
    }
  }
  return total;
}

uint32_t TsDictLocalState::GroupDocs(const irs::Filter& rows, bool count_all) {
  const auto query = irs::PrepareFilter(rows, *_seg, {});
  if (irs::QueryBuilder::IsEmpty(*query)) {
    return 0;
  }
  if (count_mode == CountMode::Meta) {
    auto root = irs::count::MakeRoot(*query);
    EnsurePlanned(root != nullptr);
    const auto docs =
      root->Run(irs::doc_limits::kMin, irs::doc_limits::kEOF) + root->Finish();
    return static_cast<uint32_t>(docs);
  }
  auto root = irs::docs::MakeRoot(*query, {.span = _reach});
  EnsurePlanned(root != nullptr);
  return WalkLive(*root, count_all);
}

const irs::TermReader* TsDictLocalState::Terms(const TsDictField& field) const {
  return _seg->Field(
    irs::ResolveField(*_seg, field.field),
    {.layout = field.layout, .member = irs::DictMember::Strings});
}

bool TsDictLocalState::PrefersRows() {
  if (_g->ts_dict_rows.projections.empty() || _checks_values) {
    return false;
  }
  if (_g->ts_dict_segments[_seg_idx].rows_only) {
    return true;
  }
  auto& live = Live();
  live.SkipTo(_range.begin);
  const auto end = std::min(_range.end, live.End());
  live.Reach(end);
  const uint64_t rows = irs::CountBitRange(live.Words(), _range.begin, end);
  const auto emit_bytes = std::clamp(_emit_bytes * rows / _segment_rows,
                                     _emit_bytes / _segment_units, _emit_bytes);
  return rows != 0 && rows * _row_bytes < _count_bytes + emit_bytes;
}

void TsDictLocalState::StartRows() {
  if (!_rows) {
    _rows = std::make_unique<TsDictRowReader>(*_g);
  }
  if (!_rows->batcher.Bound(_seg_idx) || _range.begin < _rows->stop_row) {
    _rows->batcher.BeginSegment(_seg_idx, *_seg, _g->client_context);
  }
  _rows->stop_row = _range.end;
  auto& live = Live();
  live.SkipTo(_range.begin);
  if (_g->remote) {
    _rows->batcher.ReadAhead({.next =
                                [&live, end = _range.end](uint64_t& row) {
                                  row = static_cast<uint64_t>(live.Probe(
                                    static_cast<irs::doc_id_t>(row), end));
                                  return true;
                                },
                              .end = static_cast<uint64_t>(_range.end),
                              .bytes = _g->ahead_bytes,
                              .max_bytes = _g->ahead_bytes});
  }
  _next_row = live.Probe(_range.begin, _range.end);
  _rows_field = fields.size();
}

bool TsDictLocalState::NextRows() {
  auto& batcher = _rows->batcher;
  for (;;) {
    while (!batcher.Ready() && !irs::doc_limits::eof(_next_row)) {
      const auto span = batcher.OpenWindow(_next_row);
      if (span == 0) {
        break;
      }
      const auto end = _next_row + static_cast<irs::doc_id_t>(span);
      auto* const docs = batcher.WindowHead();
      duckdb::idx_t n = 0;
      for (; _next_row < end;
           _next_row = _live->Probe(_next_row + 1, _range.end)) {
        docs[n++] = _next_row;
      }
      batcher.CommitWindow(n);
    }
    if (!batcher.Ready()) {
      if (batcher.Empty()) {
        return false;
      }
      batcher.Finalize();
      if (!batcher.Ready()) {
        return false;
      }
    }
    _rows->columns.Reset();
    if (const auto n = batcher.Emit(_rows->columns).count; n != 0) {
      _rows->columns.SetChildCardinality(n);
      _rows_field = 0;
      return true;
    }
  }
}

void TsDictLocalState::StartUnit(ScanGlobalState& g) {
  _g = &g;
  _range = g.RangeOf(unit);
  const bool resume = _bound_seg == unit.seg && _range.begin >= _bound_end;
  _seg_idx = unit.seg;
  emitting = false;
  if (resume) {
    _next_field = _segment_live && !fields.empty() ? fields.data() : nullptr;
  } else {
    _reach = g.UnitSpan(unit);
    StartSegment(g.reader[unit.seg], unit.seg, g);
    _bound_seg = unit.seg;
  }
  if (g.remote && _segment_live && !_col_verify.Empty()) {
    _col_verify.ReadAhead(
      FoundRows(g, *this, where_query ? *where_query : *_all_query));
  }
  _bound_end = _range.end;
  _emit_fields = _next_field;
  const bool counts = count_mode != CountMode::Meta && _next_field;
  reads_rows = counts && PrefersRows();
  counting = counts && !reads_rows && !unit.whole;
  if (reads_rows) {
    StartRows();
  }
  if (reads_rows || (!unit.whole && !counting)) {
    _next_field = nullptr;
  }
}

void TsDictLocalState::CountUnit(ScanGlobalState& g) {
  if (_live) {
    _live->SkipTo(_range.begin);
  }
  _range.begin = Live().Probe(_range.begin, _range.end);
  if (irs::doc_limits::eof(_range.begin)) {
    SDB_ASSERT(!_cursor && _groups.empty());
    _next_field = nullptr;
    return;
  }
  while (NextField()) {
    auto& slot = Counts();
    slot.Open(_reader ? static_cast<uint32_t>(_reader->size()) : 0,
              _groups.size());
    const bool count_all =
      _field->slots[TsDictColumn::Count] != duckdb::DConstants::INVALID_INDEX;
    uint32_t ordinal = 0;
    const auto count = [&](const irs::PostingMeta& term) {
      const bool known =
        !count_all && ordinal < slot.terms &&
        slot.Term(ordinal).load(std::memory_order_relaxed) != 0;
      if (!known) {
        const auto live = LiveDocs(term, count_all, ordinal);
        if (live != 0 && ordinal < slot.terms) {
          slot.Term(ordinal).fetch_add(live, std::memory_order_relaxed);
        }
      }
      ++ordinal;
    };
    if (_cursor) {
      while (_cursor->next()) {
        count(_cursor->cookie());
      }
      _cursor.reset();
    } else if (_reader) {
      _reader->VisitRecords(count);
    }
    for (size_t i = 0; i != _groups.size(); ++i) {
      auto& docs = slot.Group(i);
      if (count_all || docs.load(std::memory_order_relaxed) == 0) {
        docs.fetch_add(GroupDocs(*_groups[i].rows, count_all),
                       std::memory_order_relaxed);
      }
    }
    _groups = {};
  }
}

void TsDictLocalState::BeginEmit() {
  _from_counts = count_mode != CountMode::Meta;
  emitting = true;
  counting = false;
  _range = {};
  ReleasePlans();
  _cursor.reset();
  _field = nullptr;
  _next_field = _emit_fields;
  _term_ordinal = 0;
  _counts = nullptr;
}

uint32_t TsDictLocalState::TermCount(irs::TermIterator& it, bool count_all) {
  if (!_counts) {
    return LiveDocs(it.cookie(), count_all);
  }
  const auto ordinal = _term_ordinal++;
  if (ordinal >= _counts->terms) {
    return 0;
  }
  return static_cast<uint32_t>(
    _counts->Term(ordinal).load(std::memory_order_relaxed));
}

uint32_t TsDictLocalState::LiveDocs(const irs::PostingMeta& term,
                                    bool count_all, uint32_t ordinal) {
  if (_term_counts) {
    if (count_all) {
      return static_cast<uint32_t>(
        _term_counts->Count(term, _range.begin, _range.end));
    }
    if (_range.begin == irs::doc_limits::kMin &&
        irs::doc_limits::eof(_range.end)) {
      return static_cast<uint32_t>(_term_counts->Any(term));
    }
    return static_cast<uint32_t>(
      _term_counts->Any(ordinal, term, _range.begin, _range.end));
  }
  SDB_ASSERT(_reader);
  auto postings = irs::docs::Family::MakePosting(
    irs::detail::PostingClause{irs::TermState{_reader, term}}, *_seg, {},
    irs::ScoreMergeType::Noop);
  SDB_ASSERT(postings);
  return WalkLive(*postings, count_all);
}

irs::TermIterator::ptr TsDictLocalState::MakeDictSource(
  const TsDictField& field, const irs::TermReader& reader) {
  if (!field.having_filter) {
    return reader.iterator();
  }
  auto cursor = field.having_filter->CompileTermIterator(reader);
  SDB_ENSURE(cursor,
             "ts_dict: claimed having filter failed to compile a term "
             "iterator");
  return cursor;
}

irs::TermIterator::ptr TsDictLocalState::MakeTermSource(
  const TsDictField& field, const irs::TermReader& reader) {
  if (field.having_filter) {
    return MakeDictSource(field, reader);
  }
  const bool max_only = field.term_uses == TsDictTermUses::Max;
  const bool min_max =
    field.term_uses == (TsDictTermUses::Min | TsDictTermUses::Max);
  if ((max_only || min_max) && count_mode != CountMode::Masked) {
    std::array<irs::bytes_view, 2> terms;
    size_t count = 0;
    const auto max = reader.max();
    if (count_mode == CountMode::Meta) {
      if (min_max) {
        terms[count++] = reader.min();
      }
      terms[count++] = max;
    } else {
      auto it = reader.iterator();
      const auto pin = [&](irs::bytes_view term) {
        if (!it->seek(term) || LiveDocs(it->cookie(), false) == 0) {
          return false;
        }
        terms[count++] = term;
        return true;
      };
      if (!(min_max ? pin(reader.min()) && pin(max) : pin(max))) {
        count = 0;
      }
    }
    if (count != 0) {
      _cursor_mode = CountMode::Meta;
      return std::make_unique<MinMaxTermsIterator>(terms, count);
    }
  }
  return MakeDictSource(field, reader);
}

bool TsDictLocalState::NextField() {
  while (_next_field) {
    const auto& field = *_next_field++;
    if (_next_field == fields.data() + fields.size()) {
      _next_field = nullptr;
    }
    _field = &field;
    _groups = field.groups;
    _cursor_mode = count_mode;
    _cursor.reset();
    _accepts.reset();
    _term_ordinal = 0;
    _reader = nullptr;
    _counts = nullptr;
    if (emitting && _from_counts) {
      _counts = &Counts();
      if (!_counts->slots) {
        _groups = {};
        continue;
      }
    }
    if (const auto* reader = Terms(field); reader && reader->size() != 0) {
      _reader = reader;
      if (!emitting) {
        BindTermCounts(*reader);
      }
      if (!emitting && !counting) {
        _cursor = MakeTermSource(field, *reader);
      } else if (!CountsEveryTerm(field, *reader)) {
        _cursor = MakeDictSource(field, *reader);
      } else if (emitting) {
        _cursor = reader->iterator();
        if (field.having_filter) {
          _accepts = field.having_filter->CompileTermPredicate();
        }
      }
    }
    if (_reader || !_groups.empty()) {
      return true;
    }
  }
  return false;
}

duckdb::idx_t TsDictLocalState::EmitField(duckdb::DataChunk& output,
                                          duckdb::idx_t output_start,
                                          duckdb::idx_t capacity) {
  using duckdb::DConstants;

  if (!_cursor && _groups.empty()) {
    return 0;
  }
  const auto& field = *_field;
  const auto vec = [&](TsDictColumn kind) -> duckdb::Vector* {
    const auto slot = field.slots[kind];
    return slot == DConstants::INVALID_INDEX ? nullptr : &output.data[slot];
  };
  const auto data = [&]<typename T>(TsDictColumn kind) -> T* {
    auto* v = vec(kind);
    return v ? duckdb::FlatVector::GetDataMutable<T>(*v) : nullptr;
  };

  const auto heap = [&](TsDictColumn kind) -> duckdb::StringHeap* {
    auto* v = vec(kind);
    return v ? &duckdb::StringVector::GetStringHeap(*v) : nullptr;
  };
  auto* term_data = data.operator()<duckdb::string_t>(TsDictColumn::Term);
  auto* raw_data = data.operator()<duckdb::string_t>(TsDictColumn::TermRaw);
  auto* count_data = data.operator()<int32_t>(TsDictColumn::Count);
  auto* freq_data = data.operator()<int64_t>(TsDictColumn::Freq);
  auto* score_data = data.operator()<float>(TsDictColumn::Score);

  const bool min_only = field.term_uses == TsDictTermUses::Min;
  const auto field_capacity = min_only ? duckdb::idx_t{1} : capacity;

  duckdb::idx_t n = 0;
  if (_cursor && field_capacity != 0) {
    TsDictEmitter emitter{TsDictEmitContext{
      .term_data = term_data,
      .raw_data = raw_data,
      .count_data = count_data,
      .freq_data = freq_data,
      .score_data = score_data,
      .term_heap = heap(TsDictColumn::Term),
      .raw_heap = heap(TsDictColumn::TermRaw),
      .needs_meta =
        freq_data || (count_data && _cursor_mode == CountMode::Meta),
      .boost = score_data ? irs::get<irs::TermBoost>(*_cursor) : nullptr,
      .state = this,
      .count_mode = _cursor_mode,
      .row = output_start,
      .end_row = output_start + field_capacity}};
    while (emitter.ctx.row < emitter.ctx.end_row) {
      if (!emitter.Next(*_cursor)) {
        _cursor.reset();
        break;
      }
      emitter.OnTerm(*_cursor);
    }
    n = emitter.ctx.row - output_start;
  }

  if (min_only && n != 0) {
    _cursor.reset();
  }
  while (!_cursor && !_groups.empty() && n < field_capacity) {
    n += AppendGroup(output, output_start + n);
  }
  if (n == 0) {
    return 0;
  }

  for (const auto slot : field.foreign_slots) {
    auto& validity = duckdb::FlatVector::ValidityMutable(output.data[slot]);
    validity.EnsureWritable();
    for (auto row = output_start, end = output_start + n; row != end; ++row) {
      validity.SetInvalidUnsafe(row);
    }
  }
  return n;
}

duckdb::idx_t TsDictLocalState::AppendGroup(duckdb::DataChunk& output,
                                            duckdb::idx_t row) {
  const auto& group = _groups.front();
  const auto index = _field->groups.size() - _groups.size();
  _groups = _groups.subspan(1);
  const auto count_slot = _field->slots[TsDictColumn::Count];
  const bool count_all = count_slot != duckdb::DConstants::INVALID_INDEX;
  const auto docs = _counts ? static_cast<uint32_t>(_counts->Group(index).load(
                                std::memory_order_relaxed))
                            : GroupDocs(*group.rows, count_all);
  if (docs == 0) {
    return 0;
  }
  if (const auto slot = _field->slots[TsDictColumn::Term];
      slot != duckdb::DConstants::INVALID_INDEX) {
    output.data[slot].SetValue(row, group.value);
  }
  if (count_all) {
    duckdb::FlatVector::GetDataMutable<int32_t>(output.data[count_slot])[row] =
      static_cast<int32_t>(docs);
  }
  return 1;
}

duckdb::idx_t TsDictLocalState::EmitChunk(duckdb::DataChunk& output,
                                          duckdb::idx_t output_start) {
  const auto capacity = STANDARD_VECTOR_SIZE - output_start;
  do {
    if (const auto n = EmitField(output, output_start, capacity); n != 0) {
      return n;
    }
  } while (NextField());
  return 0;
}

duckdb::idx_t TsDictLocalState::EmitRows(duckdb::DataChunk& output) {
  while (_rows_field != fields.size() || NextRows()) {
    const auto& field = fields[_rows_field];
    const auto term = field.slots[TsDictColumn::Term];
    SDB_ASSERT(term != duckdb::DConstants::INVALID_INDEX);
    const auto rows = _rows->Evaluate(_rows_field++, output.data[term]);
    if (rows == 0) {
      output.ResetColumn(term);
      continue;
    }
    if (const auto count = field.slots[TsDictColumn::Count];
        count != duckdb::DConstants::INVALID_INDEX) {
      output.data[count].Reference(duckdb::Value::INTEGER(1),
                                   duckdb::count_t(rows));
    }
    for (const auto slot : field.foreign_slots) {
      duckdb::ConstantVector::SetNull(output.data[slot], duckdb::count_t(rows));
    }
    return rows;
  }
  reads_rows = false;
  return 0;
}

void BuildTsDictFields(ScanGlobalState& g) {
  const auto& requests = g.Bind().ts_dict.requests;
  g.ts_dict_fields.resize(requests.size());
  for (size_t i = 0; i != requests.size(); ++i) {
    const auto& req = requests[i];
    auto& field = g.ts_dict_fields[i];
    field.field = req.field;
    field.layout = req.layout;
    field.groups = req.groups;
    field.term_uses = req.term_uses;
    field.having_filter = req.having_filter.get();
    for (const auto kind : magic_enum::enum_values<TsDictColumn>()) {
      if (const auto column = req.bind_columns[kind];
          column != duckdb::DConstants::INVALID_INDEX) {
        field.slots[kind] = g.bind_slots[column];
      }
    }
  }
  for (auto& field : g.ts_dict_fields) {
    for (const auto& other : g.ts_dict_fields) {
      if (&other == &field) {
        continue;
      }
      for (const auto slot : other.slots) {
        if (slot != duckdb::DConstants::INVALID_INDEX) {
          field.foreign_slots.push_back(slot);
        }
      }
    }
  }
  if (!absl::c_all_of(requests, [](const TsDictRequest& req) {
        return req.value != nullptr;
      })) {
    return;
  }
  auto& rows = g.ts_dict_rows;
  for (const auto& req : requests) {
    duckdb::ExpressionIterator::VisitExpression<
      duckdb::BoundColumnRefExpression>(
      *req.value, [&](const duckdb::BoundColumnRefExpression& ref) {
        const auto column =
          static_cast<ColumnId>(ref.Binding().column_index.GetIndex());
        const auto known = absl::c_find(rows.columns, column);
        if (known != rows.columns.end()) {
          ++rows.uses[known - rows.columns.begin()];
          return;
        }
        rows.projections.push_back(
          {.output_slot = rows.columns.size(), .column_id = column});
        rows.columns.push_back(column);
        rows.types.push_back(ref.GetReturnType());
        rows.uses.push_back(1);
      });
  }
}

void BuildTsDictSegments(ScanGlobalState& g) {
  const auto& requests = g.Bind().ts_dict.requests;
  const bool readable = !g.ts_dict_rows.projections.empty();
  g.ts_dict_segments.resize(g.reader.size());
  for (size_t seg = 0; seg != g.reader.size(); ++seg) {
    const auto& segment = g.reader[seg];
    auto& state = g.ts_dict_segments[seg];
    state.counts = std::vector<ScanGlobalState::TsDictCounts>(requests.size());
    state.rows_only =
      readable && (RowsOnlySegment(segment) ||
                   absl::c_any_of(requests, [&](const TsDictRequest& req) {
                     return !req.field.path.empty() &&
                            !HoldsOnlyTexts(segment, req.field);
                   }));
  }
}

std::unique_ptr<duckdb::LocalTableFunctionState> MakeTsDictLocal(
  const ScanGlobalState& g) {
  return std::make_unique<TsDictLocalState>(g.ts_dict_fields);
}

void RunTsDictScan(duckdb::ClientContext&, ScanGlobalState& g,
                   duckdb::LocalTableFunctionState& lstate,
                   duckdb::DataChunk& output) {
  auto& l = lstate.Cast<TsDictLocalState>();
  duckdb::idx_t collected = 0;
  while (collected < STANDARD_VECTOR_SIZE) {
    if (l.reads_rows) {
      if (collected == 0) {
        collected = l.EmitRows(output);
      }
      if (collected != 0) {
        break;
      }
    }
    const auto added = l.EmitChunk(output, collected);
    SDB_ASSERT(collected + added <= STANDARD_VECTOR_SIZE);
    collected += added;
    if (added != 0) {
      continue;
    }
    if (l.has_unit) {
      const bool split = !l.unit.whole;
      if (FinishUnit(g, l) && split) {
        l.BeginEmit();
        continue;
      }
    }
    if (!ClaimUnit(g, l)) {
      break;
    }
    l.StartUnit(g);
    if (l.counting) {
      l.CountUnit(g);
    }
  }
  output.SetChildCardinality(collected);
}

}  // namespace sdb::connector
