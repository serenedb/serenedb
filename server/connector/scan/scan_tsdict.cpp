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
#include <iresearch/search/detail/term_predicate.hpp>
#include <iresearch/search/docs/family.hpp>
#include <iresearch/search/docs/make.hpp>
#include <iresearch/search/fill/make.hpp>
#include <iresearch/search/filters/resolve_field.hpp>
#include <iresearch/search/queries/term_state.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/index_expression.hpp"
#include "connector/scan/scan_plan.hpp"
#include "connector/scan/scan_state.hpp"
#include "connector/term_dict.hpp"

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
      requests{g.Bind().ts_dict.requests},
      executor{*g.client_context} {
    const auto& rows = g.ts_dict_rows;
    columns.Initialize(*g.client_context, rows.types);
    values.reserve(requests.size());
    accepts.reserve(requests.size());
    for (const auto& request : requests) {
      values.push_back(ResolveOverChunk(*request.value, columns, rows.columns));
      executor.AddExpression(*values.back());
      accepts.push_back(request.having_filter
                          ? request.having_filter->CompileTermPredicate()
                          : nullptr);
    }
    executor.SetChunk(columns);
  }

  duckdb::idx_t Evaluate(size_t field, duckdb::Vector& out);
  duckdb::idx_t KeepAccepted(size_t field, duckdb::Vector& value) const;

  irs::HitBatcher batcher;
  irs::doc_id_t stop_row = 0;
  std::span<const TsDictRequest> requests;
  duckdb::DataChunk columns;
  std::vector<std::unique_ptr<duckdb::Expression>> values;
  std::vector<irs::TermPredicate::ptr> accepts;
  duckdb::ExpressionExecutor executor;
};

duckdb::idx_t TsDictRowReader::Evaluate(size_t field, duckdb::Vector& out) {
  duckdb::Vector value{values[field]->GetReturnType(), nullptr};
  value.Reinterpret(out);
  executor.ExecuteExpression(field, value);
  const auto rows = KeepAccepted(field, value);
  out.Reinterpret(value);
  return rows;
}

duckdb::idx_t TsDictRowReader::KeepAccepted(size_t field,
                                            duckdb::Vector& value) const {
  const auto rows = columns.size();
  const auto* predicate = accepts[field].get();
  if (!predicate && !requests[field].groups.empty()) {
    return rows;
  }
  duckdb::UnifiedVectorFormat format;
  value.ToUnifiedFormat(format);
  if (!predicate && format.validity.CannotHaveNull()) {
    return rows;
  }
  const auto* texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
  duckdb::SelectionVector accepted{rows};
  duckdb::idx_t n = 0;
  for (duckdb::idx_t row = 0; row != rows; ++row) {
    const auto at = format.sel->get_index(row);
    if (format.validity.RowIsValid(at) &&
        (!predicate || predicate->Accepts(texts[at].AsBytesView()))) {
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
  explicit TsDictLocalState(std::span<const TsDictField> fields)
    : fields{fields}, _terms(fields.size()), _next_field{fields.size()} {}

  std::span<const TsDictField> fields;
  bool counting = false;
  bool reads_rows = false;

  void StartUnit(ScanGlobalState& g);
  void CountUnit();
  void BeginEmit();
  duckdb::idx_t EmitChunk(duckdb::DataChunk& output,
                          duckdb::idx_t output_start);
  duckdb::idx_t EmitRows(duckdb::DataChunk& output);
  bool SkipToCounted(irs::TermIterator& it);
  uint32_t TermCount(irs::TermIterator& it, bool count_all);
  bool Accepts(irs::bytes_view term) const {
    return !_accepts || _accepts->Accepts(term);
  }

  void ReleasePlans() final {
    for (auto& terms : _terms) {
      terms.counts.reset();
      terms.groups.clear();
    }
    _live.reset();
  }

 private:
  struct FieldTerms {
    const irs::TermReader* reader = nullptr;
    irs::count::TermCounts::ptr counts;
    std::vector<irs::ColFilterLeaf> groups;
  };

  void StartSegment();
  bool PrefersRows();
  void StartRows();
  bool NextRows();
  void CountField();
  bool CountsEveryTerm(const TsDictField& field,
                       const irs::TermReader& reader) const;
  uint32_t CountedTerms(const TsDictField& field,
                        const irs::TermReader& reader) const;
  irs::detail::LazyBitset& Live();
  uint32_t LiveDocs(const irs::PostingMeta& term, bool count_all,
                    uint32_t ordinal = irs::count::TermCounts::kNoOrdinal);
  uint32_t WalkLive(irs::docs::Root& root, bool count_all);
  uint32_t GroupDocs(size_t group, bool count_all);
  bool NextField();
  irs::TermIterator::ptr MakeTermSource(const TsDictRequest& request,
                                        const irs::TermReader& reader);
  duckdb::idx_t EmitField(duckdb::DataChunk& output, duckdb::idx_t output_start,
                          duckdb::idx_t capacity);
  duckdb::idx_t AppendGroup(duckdb::DataChunk& output, duckdb::idx_t row);
  ScanGlobalState::TsDictCounts& Counts() const noexcept {
    return _g->ts_dict_segments[_seg_idx].counts[_field];
  }

  ScanGlobalState* _g = nullptr;
  const irs::SegmentView* _seg = nullptr;
  const irs::QueryBuilder* _where_query = nullptr;
  irs::QueryBuilder::ptr _all_query;
  ColFilterVerify _col_verify;
  std::vector<FieldTerms> _terms;
  std::unique_ptr<irs::detail::LazyBitset> _live;
  irs::DocRange _range;
  irs::doc_id_t _reach = 0;
  uint32_t _seg_idx = 0;
  uint32_t _bound_seg = std::numeric_limits<uint32_t>::max();
  irs::doc_id_t _bound_end = 0;
  uint32_t _term_ordinal = 0;
  bool _segment_live = false;
  bool _counts_live = false;
  bool _checks_values = false;
  bool _from_counts = false;
  bool _cursor_counts_live = false;
  size_t _field = 0;
  size_t _next_field;
  irs::TermIterator::ptr _cursor;
  irs::TermPredicate::ptr _accepts;
  std::span<const TsDictGroup> _groups;
  ScanGlobalState::TsDictCounts* _counts = nullptr;
  uint64_t _count_bytes = 0;
  uint64_t _emit_bytes = 0;
  uint64_t _row_bytes = 0;
  uint64_t _segment_units = 1;
  uint64_t _segment_rows = 1;
  std::unique_ptr<TsDictRowReader> _rows;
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
  bool counts_live;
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
    if (!ctx.counts_live) {
      return meta ? meta->docs_count : 1;
    }
    return ctx.state->TermCount(it, ctx.count_data);
  }

  bool Next(irs::TermIterator& it) const {
    return ctx.counts_live ? ctx.state->SkipToCounted(it) : it.next();
  }

  void OnTerm(irs::TermIterator& it) {
    meta = ctx.needs_meta ? &it.cookie() : nullptr;
    const auto live_docs = LiveDocs(it);
    if (live_docs == 0) {
      return;
    }
    if (ctx.counts_live) {
      it.read();
    }
    if (ctx.state->Accepts(it.value())) {
      Emit(it.value(), live_docs);
    }
  }

  TsDictEmitContext ctx;
  const irs::PostingMeta* meta = nullptr;
};

irs::TermIterator::ptr MakeDictSource(const TsDictRequest& request,
                                      const irs::TermReader& reader) {
  if (!request.having_filter) {
    return reader.iterator();
  }
  auto cursor = request.having_filter->CompileTermIterator(reader);
  SDB_ENSURE(cursor,
             "ts_dict: claimed having filter failed to compile a term "
             "iterator");
  return cursor;
}

}  // namespace

void TsDictLocalState::StartSegment() {
  const auto& seg = _g->reader[_seg_idx];
  _seg = &seg;
  ReleasePlans();
  _where_query = nullptr;
  _all_query = {};
  _segment_live = false;
  _checks_values = false;
  Classify(*_g, _seg_idx);
  if (seg_cls.segment_dead) {
    return;
  }
  _col_verify.Begin(seg, seg_cls.active, *_g->client_context, filter_states);
  if (_g->filter) {
    _where_query = &EnsureSegmentQuery(*_g, this, _seg_idx);
    if (irs::QueryBuilder::IsEmpty(*_where_query)) {
      return;
    }
  }
  _segment_live = true;
  const bool rows_only = _g->ts_dict_segments[_seg_idx].rows_only;
  _counts_live = _where_query || !_col_verify.Empty() || rows_only ||
                 seg.LiveDocs() != seg.Docs();
  uint64_t values = 0;
  for (size_t i = 0; i != fields.size(); ++i) {
    const auto& request = *fields[i].request;
    const auto* reader =
      seg.Field(irs::ResolveField(seg, request.field),
                {.layout = request.layout, .member = irs::DictMember::Strings});
    const auto size = reader ? reader->size() : 0;
    auto& terms = _terms[i];
    terms.reader = size != 0 ? reader : nullptr;
    terms.groups.reserve(request.groups.size());
    for (const auto& group : request.groups) {
      terms.groups.emplace_back(*group.rows, seg);
    }
    if (size != 0 && _counts_live) {
      values += request.having_filter
                  ? request.having_filter->TermsToRead(*reader)
                  : size;
    }
  }
  if (!_counts_live) {
    return;
  }
  if (!_where_query) {
    _all_query = MatchAllFilter().PrepareSegment(seg, {});
  }
  _segment_units = unit.whole ? 1 : _g->segments[_seg_idx].groups.Count();
  _segment_rows = std::max<uint64_t>(
    1, _where_query ? _where_query->EstimateMatches() : seg.LiveDocs());
  _count_bytes = values * kCountBytes;
  _emit_bytes = values * kEmitBytes;
  _row_bytes = RowBytes(_g->ts_dict_rows, seg);
  _checks_values =
    !rows_only && !_col_verify.Empty() && values != 0 &&
    absl::c_all_of(fields,
                   [](const TsDictField& field) {
                     return field.request->having_filter != nullptr;
                   }) &&
    values * kRowsPerCheckedValue < seg.Docs() / _segment_units;
}

irs::detail::LazyBitset& TsDictLocalState::Live() {
  if (!_live) {
    const auto& query = _where_query ? *_where_query : *_all_query;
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
  }
  _live->SkipTo(_range.begin);
  return *_live;
}

uint32_t TsDictLocalState::WalkLive(irs::docs::Root& root, bool count_all) {
  _col_verify.Rewind();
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
    total += _col_verify.Narrow(docs.data(), nullptr, n);
    if (!count_all && total != 0) {
      return 1;
    }
  }
  return total;
}

uint32_t TsDictLocalState::GroupDocs(size_t group, bool count_all) {
  if (_counts_live && !_checks_values) {
    return static_cast<uint32_t>(
      _terms[_field].groups[group].CountIn(Live(), _range.begin, _range.end));
  }
  const auto query =
    irs::PrepareFilter(*fields[_field].request->groups[group].rows, *_seg, {});
  if (irs::QueryBuilder::IsEmpty(*query)) {
    return 0;
  }
  if (!_counts_live) {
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

bool TsDictLocalState::PrefersRows() {
  if (_g->ts_dict_segments[_seg_idx].rows_only) {
    return true;
  }
  if (!_g->ts_dict_rows.by_price || _checks_values) {
    return false;
  }
  auto& live = Live();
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
  while (!irs::doc_limits::eof(_next_row)) {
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
  _rows->columns.SetChildCardinality(batcher.Emit(_rows->columns).count);
  _rows_field = 0;
  return true;
}

void TsDictLocalState::StartUnit(ScanGlobalState& g) {
  _g = &g;
  _range = g.RangeOf(unit);
  const bool resume = _bound_seg == unit.seg && _range.begin >= _bound_end;
  if (!resume) {
    _seg_idx = unit.seg;
    _reach = g.UnitSpan(unit);
    StartSegment();
    _bound_seg = unit.seg;
  }
  _bound_end = _range.end;
  _from_counts = false;
  if (g.remote && _segment_live && !_col_verify.Empty()) {
    _col_verify.ReadAhead(
      FoundRows(g, *this, _where_query ? *_where_query : *_all_query));
  }
  const bool counts = _segment_live && _counts_live;
  reads_rows = counts && PrefersRows();
  counting = counts && !reads_rows && !unit.whole;
  _next_field = _segment_live && unit.whole && !reads_rows ? 0 : fields.size();
  if (reads_rows) {
    StartRows();
  }
}

void TsDictLocalState::CountUnit() {
  _range.begin = Live().Probe(_range.begin, _range.end);
  if (irs::doc_limits::eof(_range.begin)) {
    return;
  }
  for (_field = 0; _field != fields.size(); ++_field) {
    CountField();
  }
}

bool TsDictLocalState::CountsEveryTerm(const TsDictField& field,
                                       const irs::TermReader& reader) const {
  const auto* having = field.request->having_filter.get();
  return !having || (!_checks_values && !field.slots.Has(TsDictColumn::Score) &&
                     2 * having->TermsToRead(reader) >= reader.size());
}

uint32_t TsDictLocalState::CountedTerms(const TsDictField& field,
                                        const irs::TermReader& reader) const {
  if (CountsEveryTerm(field, reader)) {
    return static_cast<uint32_t>(reader.size());
  }
  uint32_t terms = 0;
  const auto cursor = MakeDictSource(*field.request, reader);
  while (cursor->skip()) {
    ++terms;
  }
  return terms;
}

void TsDictLocalState::CountField() {
  const auto& field = fields[_field];
  const auto& request = *field.request;
  const auto* reader = _terms[_field].reader;
  if (!reader && request.groups.empty()) {
    return;
  }
  auto& counts = Counts();
  counts.opened.Call([&] {
    counts.Open(reader ? CountedTerms(field, *reader) : 0,
                request.groups.size());
  });
  const bool count_all = field.slots.Has(TsDictColumn::Count);
  uint32_t ordinal = 0;
  const auto count = [&, terms = counts.terms](const irs::PostingMeta& term) {
    const auto at = ordinal++;
    if (at >= terms ||
        (!count_all && counts.Term(at).load(std::memory_order_relaxed) != 0)) {
      return;
    }
    if (const auto live = LiveDocs(term, count_all, at); live != 0) {
      counts.Term(at).fetch_add(live, std::memory_order_relaxed);
    }
  };
  if (reader && CountsEveryTerm(field, *reader)) {
    reader->VisitRecords(count);
  } else if (reader) {
    const auto cursor = MakeDictSource(request, *reader);
    while (cursor->next()) {
      count(cursor->cookie());
    }
  }
  for (size_t i = 0; i != request.groups.size(); ++i) {
    auto& docs = counts.Group(i);
    if (count_all || docs.load(std::memory_order_relaxed) == 0) {
      docs.fetch_add(GroupDocs(i, count_all), std::memory_order_relaxed);
    }
  }
}

void TsDictLocalState::BeginEmit() {
  counting = false;
  _from_counts = _counts_live;
  _next_field = _segment_live ? 0 : fields.size();
  ReleasePlans();
}

bool TsDictLocalState::SkipToCounted(irs::TermIterator& it) {
  const auto* counts = _counts;
  if (!counts) {
    return it.skip();
  }
  auto ordinal = _term_ordinal;
  bool found = it.skip();
  while (found && counts->Term(ordinal).load(std::memory_order_relaxed) == 0) {
    ++ordinal;
    found = it.skip();
  }
  _term_ordinal = ordinal;
  return found;
}

uint32_t TsDictLocalState::TermCount(irs::TermIterator& it, bool count_all) {
  return _counts
           ? _counts->Term(_term_ordinal++).load(std::memory_order_relaxed)
           : LiveDocs(it.cookie(), count_all);
}

uint32_t TsDictLocalState::LiveDocs(const irs::PostingMeta& term,
                                    bool count_all, uint32_t ordinal) {
  auto& terms = _terms[_field];
  if (!terms.counts) {
    if (_checks_values) {
      auto postings = irs::docs::Family::MakePosting(
        irs::detail::PostingClause{irs::TermState{terms.reader, term}}, *_seg,
        {}, irs::ScoreMergeType::Noop);
      SDB_ASSERT(postings);
      return WalkLive(*postings, count_all);
    }
    terms.counts = irs::count::MakeTermCounts(Live(), *terms.reader);
  }
  if (count_all) {
    return static_cast<uint32_t>(
      terms.counts->Count(term, _range.begin, _range.end));
  }
  if (_range.begin == irs::doc_limits::kMin &&
      irs::doc_limits::eof(_range.end)) {
    return static_cast<uint32_t>(terms.counts->Any(term));
  }
  return static_cast<uint32_t>(
    terms.counts->Any(ordinal, term, _range.begin, _range.end));
}

irs::TermIterator::ptr TsDictLocalState::MakeTermSource(
  const TsDictRequest& request, const irs::TermReader& reader) {
  const bool max_only = request.term_uses == TsDictTermUses::Max;
  const bool min_max =
    request.term_uses == (TsDictTermUses::Min | TsDictTermUses::Max);
  if (request.having_filter || (!max_only && !min_max)) {
    return MakeDictSource(request, reader);
  }
  std::array<irs::bytes_view, 2> terms;
  size_t count = 0;
  if (min_max) {
    terms[count++] = reader.min();
  }
  terms[count++] = reader.max();
  if (_counts_live) {
    const auto cursor = reader.iterator();
    const auto live = [&](irs::bytes_view term) {
      return cursor->seek(term) && LiveDocs(cursor->cookie(), false) != 0;
    };
    if (!absl::c_all_of(std::span{terms}.first(count), live)) {
      return reader.iterator();
    }
  }
  _cursor_counts_live = false;
  return std::make_unique<MinMaxTermsIterator>(terms, count);
}

bool TsDictLocalState::NextField() {
  SDB_ASSERT(!_cursor && _groups.empty());
  if (_counts) {
    _counts->slots.reset();
    _counts = nullptr;
  }
  while (_next_field != fields.size()) {
    _field = _next_field++;
    if (_from_counts && !Counts().slots) {
      continue;
    }
    const auto& request = *fields[_field].request;
    const auto* reader = _terms[_field].reader;
    if (!reader && request.groups.empty()) {
      continue;
    }
    _groups = request.groups;
    _term_ordinal = 0;
    _cursor_counts_live = _counts_live;
    if (_from_counts) {
      _counts = &Counts();
    }
    _accepts.reset();
    if (reader && !_from_counts) {
      _cursor = MakeTermSource(request, *reader);
    } else if (reader && CountsEveryTerm(fields[_field], *reader)) {
      _cursor = reader->iterator();
      if (request.having_filter) {
        _accepts = request.having_filter->CompileTermPredicate();
      }
    } else if (reader) {
      _cursor = MakeDictSource(request, *reader);
    }
    return true;
  }
  return false;
}

duckdb::idx_t TsDictLocalState::EmitField(duckdb::DataChunk& output,
                                          duckdb::idx_t output_start,
                                          duckdb::idx_t capacity) {
  if (!_cursor && _groups.empty()) {
    return 0;
  }
  const auto& field = fields[_field];
  const auto vec = [&](TsDictColumn kind) -> duckdb::Vector* {
    return field.slots.Has(kind) ? &output.data[field.slots[kind]] : nullptr;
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

  const bool min_only = field.request->term_uses == TsDictTermUses::Min;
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
      .needs_meta = freq_data || (count_data && !_cursor_counts_live),
      .boost = score_data ? irs::get<irs::TermBoost>(*_cursor) : nullptr,
      .state = this,
      .counts_live = _cursor_counts_live,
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
  const auto& field = fields[_field];
  const auto& group = _groups.front();
  const auto index = field.request->groups.size() - _groups.size();
  _groups = _groups.subspan(1);
  const bool count_all = field.slots.Has(TsDictColumn::Count);
  const auto docs = _counts
                      ? _counts->Group(index).load(std::memory_order_relaxed)
                      : GroupDocs(index, count_all);
  if (docs == 0) {
    return 0;
  }
  if (field.slots.Has(TsDictColumn::Term)) {
    output.data[field.slots[TsDictColumn::Term]].SetValue(row, group.value);
  }
  if (count_all) {
    duckdb::FlatVector::GetDataMutable<int32_t>(
      output.data[field.slots[TsDictColumn::Count]])[row] =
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
    const auto raw = field.slots[TsDictColumn::TermRaw];
    const auto term = field.slots.Has(TsDictColumn::Term)
                        ? field.slots[TsDictColumn::Term]
                        : raw;
    const auto rows = _rows->Evaluate(_rows_field++, output.data[term]);
    if (rows == 0) {
      output.ResetColumn(term);
      continue;
    }
    if (field.slots.Has(TsDictColumn::TermRaw) && raw != term) {
      output.data[raw].Reinterpret(output.data[term]);
    }
    if (field.slots.Has(TsDictColumn::Count)) {
      output.data[field.slots[TsDictColumn::Count]].Reference(
        duckdb::Value::INTEGER(1), duckdb::count_t(rows));
    }
    if (field.slots.Has(TsDictColumn::Freq)) {
      output.data[field.slots[TsDictColumn::Freq]].Reference(
        duckdb::Value::BIGINT(0), duckdb::count_t(rows));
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
    field.request = &req;
    for (const auto kind : magic_enum::enum_values<TsDictColumn>()) {
      if (req.bind_columns.Has(kind)) {
        field.slots[kind] = g.bind_slots[req.bind_columns[kind]];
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
  if (!absl::c_all_of(g.ts_dict_fields, [](const TsDictField& field) {
        return field.request->value &&
               (field.slots.Has(TsDictColumn::Term) ||
                field.slots.Has(TsDictColumn::TermRaw)) &&
               !field.slots.Has(TsDictColumn::Score);
      })) {
    return;
  }
  auto& rows = g.ts_dict_rows;
  rows.by_price =
    absl::c_all_of(g.ts_dict_fields, [](const TsDictField& field) {
      return (field.request->term_uses & TsDictTermUses::Full) !=
               TsDictTermUses::None &&
             !field.slots.Has(TsDictColumn::Freq);
    });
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
    if (!readable && RowsOnlySegment(segment)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("ts_dict_score() can't score the rows this transaction "
                "inserted, because the column has no inverted index"),
        ERR_HINT("Commit them first, or create an inverted index on the "
                 "column."));
    }
    auto& state = g.ts_dict_segments[seg];
    state.counts = std::vector<ScanGlobalState::TsDictCounts>(requests.size());
    state.rows_only =
      readable && !absl::c_all_of(requests, [&](const TsDictRequest& req) {
        return DictionaryHoldsGroups(segment, req.field);
      });
  }
}

std::unique_ptr<duckdb::LocalTableFunctionState> MakeTsDictLocal(
  const ScanGlobalState& g) {
  return std::make_unique<TsDictLocalState>(g.ts_dict_fields);
}

void RunTsDictScan(duckdb::ClientContext&, ScanGlobalState& g,
                   duckdb::LocalTableFunctionState& lstate,
                   duckdb::DataChunk& output) {
  auto& l = irs::utils::downCast<TsDictLocalState>(lstate);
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
      l.CountUnit();
    }
  }
  output.SetChildCardinality(collected);
}

}  // namespace sdb::connector
