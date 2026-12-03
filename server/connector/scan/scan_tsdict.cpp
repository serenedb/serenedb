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
#include <duckdb/common/types/string_heap.hpp>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/count/term_counts.hpp>
#include <iresearch/search/detail/lazy_bitset.hpp>
#include <iresearch/search/detail/resolve.hpp>
#include <iresearch/search/docs/family.hpp>
#include <iresearch/search/fill/make.hpp>
#include <iresearch/search/queries/term_state.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/query_memory.hpp>
#include <optional>

#include "connector/scan/scan_plan.h"
#include "connector/scan/scan_state.h"
#include "connector/term_dict.h"

namespace sdb::connector {

struct TsDictLocalState final : public ScanLocalState {
  enum class CountMode {
    Meta,
    Masked,
    Where,
  };

  TsDictLocalState(irs::TrackedAllocator<> account,
                   std::span<const TsDictField> fields)
    : ScanLocalState{account},
      fields{fields},
      _query_memory{account},
      _term_memory{account},
      _cursor_memory{account} {}

  std::span<const TsDictField> fields;
  CountMode count_mode = CountMode::Meta;
  const irs::QueryBuilder* where_query = nullptr;

  void StartSegment(const irs::SegmentView& seg, uint32_t seg_idx,
                    ScanGlobalState& g);
  duckdb::idx_t EmitChunk(duckdb::DataChunk& output,
                          duckdb::idx_t output_start);
  uint32_t LiveDocs(irs::TermIterator& it, bool count_all,
                    uint32_t ordinal = irs::count::TermCounts::kNoOrdinal);

  void ReleasePlans() final {
    _live.reset();
    _term_counts = nullptr;
    _term_counts_cache.clear();
    plan_memory.Rewind();
  }

 private:
  bool NextField();
  void ResetCursor() noexcept {
    _cursor = nullptr;
    _cursor_memory.Rewind();
  }
  irs::TermIterator* MakeDictSource(const TsDictField& field,
                                    const irs::TermReader& reader);
  irs::TermIterator* MakeTermSource(const TsDictField& field,
                                    const irs::TermReader& reader);
  duckdb::idx_t EmitField(duckdb::DataChunk& output, duckdb::idx_t output_start,
                          duckdb::idx_t capacity);
  duckdb::idx_t AppendNullRow(duckdb::DataChunk& output,
                              const TsDictField& field, duckdb::idx_t row);
  irs::detail::LazyBitset& Live();
  uint32_t WalkLive(const irs::TermReader& reader, irs::TermIterator& it,
                    bool count_all);
  uint32_t NullDocs(const irs::TermReader& reader, bool count_all);
  void BindTermCounts(const irs::TermReader& reader);

  const irs::SegmentView* _seg = nullptr;
  const irs::TermReader* _reader = nullptr;
  ColFilterVerify _col_verify;
  irs::QueryMemory _query_memory;
  irs::PlanMemory _term_memory;
  std::optional<irs::detail::LazyBitset> _live;
  irs::count::TermCounts* _term_counts = nullptr;
  std::vector<irs::count::TermCounts::ptr> _term_counts_cache;
  irs::QueryBuilder::ptr _all_query = nullptr;
  bool _null_pending = false;
  const TsDictField* _field = nullptr;
  const TsDictField* _next_field = nullptr;
  CountMode _cursor_mode = CountMode::Meta;
  irs::OwnedArena _cursor_memory;
  irs::TermIterator* _cursor = nullptr;

 public:
  void StartUnit(ScanGlobalState& g);
  void CountUnit(ScanGlobalState& g);
  void BeginEmit(ScanGlobalState& g);
  uint32_t TermCount(irs::TermIterator& it, bool count_all);

  bool counting = false;
  bool emitting = false;

 private:
  uint32_t FieldIndex() const noexcept {
    return static_cast<uint32_t>(_field - fields.data());
  }
  ScanGlobalState::TsDictCounts* CountsFor(ScanGlobalState& g) const;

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

  irs::TermPostings& postings(irs::IndexFeatures) final {
    return irs::TermPostings::empty();
  }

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

  void OnTerm(irs::TermIterator& it) {
    meta = ctx.needs_meta ? &it.cookie() : nullptr;
    const auto live_docs = LiveDocs(it);
    if (live_docs != 0) {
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
  _all_query = nullptr;
  _query_memory.Rewind();
  _segment_live = false;
  Classify(g, seg_idx);
  if (seg_cls.segment_dead) {
    _next_field = nullptr;
    return;
  }
  _col_verify.Begin(seg, seg_cls.active, *g.client_context, filter_states);
  count_mode =
    seg.LiveDocs() != seg.Docs() ? CountMode::Masked : CountMode::Meta;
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
  if (count_mode != CountMode::Meta && !where_query) {
    _all_query =
      MatchAllFilter().PrepareSegment(seg, {.memory = _query_memory});
  }
}

void TsDictLocalState::BindTermCounts(const irs::TermReader& reader) {
  _term_counts = nullptr;
  if (count_mode == CountMode::Meta || !_col_verify.Empty()) {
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
    slot =
      irs::count::MakeTermCounts(plan_memory, Live(), reader, reader.size());
  }
  _term_counts = slot;
}

irs::detail::LazyBitset& TsDictLocalState::Live() {
  if (!_live) {
    const auto& query = where_query ? *where_query : *_all_query;
    SDB_ASSERT(!irs::QueryBuilder::IsEmpty(query));
    auto node = irs::fill::MakeRoot(plan_memory, query);
    EnsurePlanned(node != nullptr);
    if (auto* folded = node->Folded()) {
      _live.emplace(std::move(*folded), irs::MakeGenericDocsMask(*_seg));
    } else {
      _live.emplace(plan_memory, std::move(node), _seg->Docs(),
                    irs::MakeGenericDocsMask(*_seg));
    }
  }
  return *_live;
}

uint32_t TsDictLocalState::WalkLive(const irs::TermReader& reader,
                                    irs::TermIterator& it, bool count_all) {
  _term_memory.Rewind();
  auto postings = irs::docs::Family::MakePosting(
    irs::detail::PostingClause{irs::TermState{&reader, it.cookie()}}, *_seg,
    {.memory = _term_memory}, irs::ScoreMergeType::Noop);
  SDB_ASSERT(postings);
  _col_verify.Rewind();
  auto& live = Live();
  uint32_t total = 0;
  irs::SlackBuf<irs::doc_id_t, kPlanBatch, irs::doc_limits::kDocsSlack> docs;
  const auto stop =
    std::min<irs::doc_id_t>(_range.end, irs::doc_limits::min() + _seg->Docs());
  for (auto at = _range.begin; at < stop;) {
    const auto upto = static_cast<irs::doc_id_t>(
      std::min<uint64_t>(uint64_t{at} + kPlanBatch, stop));
    const auto read = postings->Run(at, upto, docs.data());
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
    if (n == 0) {
      continue;
    }
    total += static_cast<uint32_t>(_col_verify.Narrow(docs.data(), nullptr, n));
    if (!count_all && total != 0) {
      return 1;
    }
  }
  return total;
}

uint32_t TsDictLocalState::NullDocs(const irs::TermReader& reader,
                                    bool count_all) {
  auto* it = reader.iterator(_cursor_memory);
  if (!it->next()) {
    return 0;
  }
  if (_col_verify.Empty() && irs::detail::DocOf(reader)) {
    _term_memory.Rewind();
    if (auto counts = irs::count::MakeTermCounts(_term_memory, Live(), reader,
                                                 reader.size())) {
      const auto& term = it->cookie();
      if (count_all) {
        return static_cast<uint32_t>(
          counts->Count(term, _range.begin, _range.end));
      }
      if (_range.begin == irs::doc_limits::min() &&
          irs::doc_limits::eof(_range.end)) {
        return static_cast<uint32_t>(counts->Any(term));
      }
      return static_cast<uint32_t>(counts->Any(
        irs::count::TermCounts::kNoOrdinal, term, _range.begin, _range.end));
    }
  }
  return WalkLive(reader, *it, count_all);
}

ScanGlobalState::TsDictCounts* TsDictLocalState::CountsFor(
  ScanGlobalState& g) const {
  if (g.ts_dict_counts.empty()) {
    return nullptr;
  }
  auto& per_field = g.ts_dict_counts[_seg_idx];
  const auto field = FieldIndex();
  return field < per_field.size() ? &per_field[field] : nullptr;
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
    StartSegment(g.reader[unit.seg], unit.seg, g);
    _bound_seg = unit.seg;
  }
  _bound_end = _range.end;
  _emit_fields = _next_field;
  counting = !unit.whole && count_mode != CountMode::Meta && _emit_fields &&
             _seg_idx < g.ts_dict_counts.size() &&
             !g.ts_dict_counts[_seg_idx].empty();
  if (!unit.whole && !counting) {
    _next_field = nullptr;
  }
}

void TsDictLocalState::CountUnit(ScanGlobalState& g) {
  if (_live) {
    _live->SkipTo(_range.begin);
  }
  while (NextField()) {
    auto* slot = CountsFor(g);
    if (!slot || !_cursor) {
      continue;
    }
    const bool count_all =
      _field->slots[TsDictColumn::Count] != duckdb::DConstants::INVALID_INDEX;
    uint32_t ordinal = 0;
    while (_cursor->next()) {
      const bool known =
        !count_all && ordinal < slot->terms &&
        slot->Term(ordinal).load(std::memory_order_relaxed) != 0;
      if (!known) {
        const auto live = LiveDocs(*_cursor, count_all, ordinal);
        if (live != 0 && ordinal < slot->terms) {
          slot->Term(ordinal).fetch_add(live, std::memory_order_relaxed);
        }
      }
      ++ordinal;
    }
    ResetCursor();
    if (_null_pending) {
      const bool known =
        !count_all && slot->Nulls().load(std::memory_order_relaxed) != 0;
      const auto* nulls =
        known
          ? nullptr
          : _seg->Field(_field->field_id, {
                                            .layout = _field->layout,
                                            .member = irs::DictMember::Nulls,
                                          });
      if (nulls) {
        slot->Nulls().fetch_add(NullDocs(*nulls, count_all),
                                std::memory_order_relaxed);
      }
      _null_pending = false;
    }
  }
}

void TsDictLocalState::BeginEmit(ScanGlobalState& g) {
  _g = &g;
  _from_counts = counting;
  emitting = true;
  counting = false;
  _range = {};
  ReleasePlans();
  ResetCursor();
  _field = nullptr;
  _next_field = _emit_fields;
  _term_ordinal = 0;
  _counts = nullptr;
}

uint32_t TsDictLocalState::TermCount(irs::TermIterator& it, bool count_all) {
  if (!emitting || !_from_counts) {
    return LiveDocs(it, count_all);
  }
  const auto ordinal = _term_ordinal++;
  if (!_counts || ordinal >= _counts->terms) {
    return 0;
  }
  return static_cast<uint32_t>(
    _counts->Term(ordinal).load(std::memory_order_relaxed));
}

uint32_t TsDictLocalState::LiveDocs(irs::TermIterator& it, bool count_all,
                                    uint32_t ordinal) {
  if (_term_counts) {
    const auto& term = it.cookie();
    if (count_all) {
      return static_cast<uint32_t>(
        _term_counts->Count(term, _range.begin, _range.end));
    }
    if (_range.begin == irs::doc_limits::min() &&
        irs::doc_limits::eof(_range.end)) {
      return static_cast<uint32_t>(_term_counts->Any(term));
    }
    return static_cast<uint32_t>(
      _term_counts->Any(ordinal, term, _range.begin, _range.end));
  }
  SDB_ASSERT(_reader);
  return WalkLive(*_reader, it, count_all);
}

irs::TermIterator* TsDictLocalState::MakeDictSource(
  const TsDictField& field, const irs::TermReader& reader) {
  if (!field.having_filter) {
    return reader.iterator(_cursor_memory);
  }
  auto* cursor =
    field.having_filter->CompileTermIterator(reader, _cursor_memory);
  SDB_ENSURE(cursor,
             "ts_dict: claimed having filter failed to compile a term "
             "iterator");
  return cursor;
}

irs::TermIterator* TsDictLocalState::MakeTermSource(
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
      auto* it = reader.iterator(_cursor_memory);
      const auto pin = [&](irs::bytes_view term) {
        if (!it->seek(term) || LiveDocs(*it, false) == 0) {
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
      return _cursor_memory.Make<irs::TermIterator, MinMaxTermsIterator>(terms,
                                                                         count);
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
    _null_pending = field.nulls;
    _cursor_mode = count_mode;
    ResetCursor();
    _term_ordinal = 0;
    _counts = nullptr;
    _reader = nullptr;
    if (const auto* reader = _seg->Field(
          field.field_id,
          {.layout = field.layout, .member = irs::DictMember::Strings});
        reader && reader->size() != 0) {
      _reader = reader;
      if (emitting || counting) {
        _counts = CountsFor(*_g);
        if (!emitting) {
          BindTermCounts(*reader);
        }
        _cursor = MakeDictSource(field, *reader);
      } else {
        BindTermCounts(*reader);
        _cursor = MakeTermSource(field, *reader);
      }
    }
    if (_cursor || _null_pending) {
      return true;
    }
  }
  return false;
}

duckdb::idx_t TsDictLocalState::EmitField(duckdb::DataChunk& output,
                                          duckdb::idx_t output_start,
                                          duckdb::idx_t capacity) {
  using duckdb::DConstants;

  if (!_cursor && !_null_pending) {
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
      .needs_meta = count_data || freq_data,
      .boost = score_data ? irs::get<irs::TermBoost>(*_cursor) : nullptr,
      .state = this,
      .count_mode = _cursor_mode,
      .row = output_start,
      .end_row = output_start + field_capacity}};
    while (emitter.ctx.row < emitter.ctx.end_row) {
      if (!_cursor->next()) {
        ResetCursor();
        break;
      }
      emitter.OnTerm(*_cursor);
    }
    n = emitter.ctx.row - output_start;
  }

  if (min_only && n != 0) {
    ResetCursor();
  }
  if (_null_pending && n < field_capacity && !_cursor) {
    _null_pending = false;
    n += AppendNullRow(output, field, output_start + n);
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

duckdb::idx_t TsDictLocalState::AppendNullRow(duckdb::DataChunk& output,
                                              const TsDictField& field,
                                              duckdb::idx_t row) {
  const auto* reader = _seg->Field(
    field.field_id, {.layout = field.layout, .member = irs::DictMember::Nulls});
  if (!reader) {
    return 0;
  }
  uint32_t nulls = 0;
  if (emitting && _from_counts) {
    nulls = !_counts ? 0
                     : static_cast<uint32_t>(
                         _counts->Nulls().load(std::memory_order_relaxed));
  } else if (count_mode == CountMode::Meta) {
    nulls = static_cast<uint32_t>(reader->docs_count());
  } else {
    nulls = NullDocs(*reader, field.slots[TsDictColumn::Count] !=
                                duckdb::DConstants::INVALID_INDEX);
  }
  if (nulls == 0) {
    return 0;
  }
  const auto set_null = [&](TsDictColumn kind) {
    if (const auto slot = field.slots[kind];
        slot != duckdb::DConstants::INVALID_INDEX) {
      duckdb::FlatVector::SetNull(output.data[slot], row, true);
    }
  };
  set_null(TsDictColumn::Term);
  set_null(TsDictColumn::TermRaw);
  set_null(TsDictColumn::Freq);
  set_null(TsDictColumn::Score);
  if (const auto slot = field.slots[TsDictColumn::Count];
      slot != duckdb::DConstants::INVALID_INDEX) {
    duckdb::FlatVector::GetDataMutable<int32_t>(output.data[slot])[row] =
      static_cast<int32_t>(nulls);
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

void BuildTsDictCounts(ScanGlobalState& g) {
  const auto& reqs = g.Bind().ts_dict.requests;
  const auto& reader = g.reader;
  auto& counts = g.ts_dict_field_counts;
  const auto split = absl::c_count_if(
    g.segment_order, [&](uint32_t seg) { return g.segments[seg].split; });
  counts.reserve(static_cast<size_t>(split) * reqs.size());
  size_t slots = 0;
  for (const auto seg : g.segment_order) {
    if (!g.segments[seg].split) {
      continue;
    }
    for (const auto& req : reqs) {
      const auto* terms = reader[seg].Field(
        req.field_id,
        {.layout = req.layout, .member = irs::DictMember::Strings});
      const auto n = !terms ? 0 : static_cast<uint32_t>(terms->size());
      counts.push_back({.terms = n});
      slots += n + 1;
    }
  }
  g.ts_dict_slots.resize(slots);
  g.ts_dict_counts.resize(reader.size());
  auto* slot = g.ts_dict_slots.data();
  auto* next = counts.data();
  for (const auto seg : g.segment_order) {
    if (!g.segments[seg].split) {
      continue;
    }
    g.ts_dict_counts[seg] = {next, reqs.size()};
    for (auto& field : g.ts_dict_counts[seg]) {
      field.slots = slot;
      slot += field.terms + 1;
    }
    next += reqs.size();
  }
}

void BuildTsDictFields(ScanGlobalState& g) {
  const auto& requests = g.Bind().ts_dict.requests;
  g.ts_dict_fields.resize(requests.size());
  for (size_t i = 0; i != requests.size(); ++i) {
    const auto& req = requests[i];
    auto& field = g.ts_dict_fields[i];
    field.field_id = req.field_id;
    field.layout = req.layout;
    field.nulls = req.nulls;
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
}

duckdb::unique_ptr<duckdb::LocalTableFunctionState> MakeTsDictLocal(
  const ScanGlobalState& g) {
  return duckdb::make_uniq<TsDictLocalState>(g.Account(), g.ts_dict_fields);
}

void RunTsDictScan(duckdb::ClientContext&, ScanGlobalState& g,
                   duckdb::LocalTableFunctionState& lstate,
                   duckdb::DataChunk& output) {
  auto& l = lstate.Cast<TsDictLocalState>();
  for (;;) {
    duckdb::idx_t collected = 0;
    bool exhausted = false;
    while (collected < STANDARD_VECTOR_SIZE) {
      const auto added = l.EmitChunk(output, collected);
      SDB_ASSERT(collected + added <= STANDARD_VECTOR_SIZE);
      collected += added;
      if (added != 0) {
        continue;
      }
      if (l.has_unit) {
        const bool split = !l.unit.whole;
        if (FinishUnit(g, l) && split) {
          l.BeginEmit(g);
          continue;
        }
      }
      if (!ClaimUnit(g, l)) {
        exhausted = true;
        break;
      }
      l.StartUnit(g);
      if (l.counting) {
        l.CountUnit(g);
      }
    }
    if (collected != 0 || exhausted) {
      output.SetChildCardinality(collected);
      return;
    }
    output.Reset();
  }
}

}  // namespace sdb::connector
