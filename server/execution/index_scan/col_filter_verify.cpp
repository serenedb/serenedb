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

#include "server/execution/index_scan/col_filter_verify.hpp"

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/index_scan/col_filter_share.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace sdb::connector {

void ColFilterVerify::Begin(const irs::SegmentView& seg,
                            std::span<const irs::ColFilterSpec> active,
                            duckdb::ClientContext& context,
                            irs::ColFilterStateCache& states,
                            const irs::EmptyRowsPtr* known) {
  _chain.Clear();
  _active = active;
  _score_state = nullptr;
  bool any_col = false;
  for (const auto& spec : active) {
    if (spec.is_score) {
      _score_state = &states.State(context, *spec.filter);
    } else {
      any_col = true;
    }
  }
  if (!any_col) {
    _ctx.reset();
    return;
  }
  const auto& columns = seg.Base().Reader();
  if (_ctx) {
    _ctx->Reset(columns);
  } else {
    _ctx = std::make_unique<irs::ReadContext>(columns);
  }
  _chain.Bind(seg, *_ctx, active, context, states, known);
  _chain.FinishBind();
}

uint32_t ColFilterVerify::Narrow(irs::doc_id_t* docs, irs::score_t* scores,
                                 uint32_t n) {
  if (n == 0) {
    return 0;
  }
  SDB_ASSERT(!_score_state || scores);
  duckdb::idx_t left = n;
  if (_score_state) {
    left =
      irs::ColFilterChain::FilterDocsScores(*_score_state, docs, scores, left);
  }
  return static_cast<uint32_t>(_chain.FilterDocs(docs, scores, left));
}

uint32_t ColFilterVerify::Narrow(irs::doc_id_t base, const uint64_t* in,
                                 uint64_t* out, irs::score_t* scores,
                                 uint32_t words) {
  SDB_ASSERT(!_score_state || scores);
  if (_score_state) {
    irs::ColFilterChain::FilterMaskScores(*_score_state, in, out, scores,
                                          words);
    in = out;
  }
  return static_cast<uint32_t>(_chain.FilterMask(base, in, out, words));
}

uint64_t ColFilterVerify::CountAndClear(irs::doc_id_t base, uint64_t* mask,
                                        uint32_t words) {
  SDB_ASSERT(!_score_state);
  return static_cast<uint64_t>(_chain.CountMask(base, mask, words));
}

double ColFilterVerify::Share() const {
  double share = 1.0;
  for (const auto& spec : _active) {
    if (spec.stats) {
      share *= EstimateShare(
        *irs::utils::downCast<duckdb::ExpressionFilter>(*spec.filter).expr,
        *spec.stats);
    }
  }
  return share;
}

void ClassifySegmentColFilters(
  const irs::SegmentView& seg, ScanGlobalState& g,
  std::span<const ScanGlobalState::ColFilter> filters,
  irs::ColFilterStateCache& states, irs::ColFilterClassification& out) {
  out.segment_dead = false;
  out.active.clear();
  if (filters.empty()) {
    return;
  }
  for (const auto& cf : filters) {
    irs::ColFilterSpec spec{
      .field = cf.field,
      .filter = cf.filter,
      .is_score = cf.is_score,
      .is_dynamic = cf.is_dynamic,
      .optional = cf.optional,
      .null_check = cf.null_check,
      .row_gather = cf.row_gather,
      .not_null = cf.not_null.get(),
      .extract_path = cf.extract_path,
      .extract_type = &cf.type,
      .row_fields = cf.row_fields,
      .row_types = cf.row_types,
      .row_leaves = cf.row_leaves,
      .split = cf.split ? &*cf.split : nullptr,
    };
    if (spec.is_score || !spec.row_fields.empty()) {
      out.active.push_back(spec);
      continue;
    }
    const auto* column = seg.Column(spec.field);
    if (cf.lasting && column) {
      spec.lasting = cf.lasting.get();
      if (column->Patched()) {
        spec.updates =
          irs::utils::downCast<irs::PatchedColumnReader>(*column).Patch().get();
      }
    }
    if (spec.row_gather) {
      if (!column) {
        out.segment_dead = true;
        out.active.clear();
        return;
      }
      out.active.push_back(spec);
      continue;
    }
    const auto* reader =
      column && !cf.extract_path.empty()
        ? irs::DirectExtractLeaf(*column, cf.extract_path, cf.type)
        : column;
    if (column && !reader) {
      out.active.push_back(spec);
      continue;
    }
    if (!reader) {
      if (!states.AdmitsNull(*g.client_context, *spec.filter, cf.type)) {
        out.segment_dead = true;
        out.active.clear();
        return;
      }
      continue;
    }
    const auto& stats = reader->MergedStatistics();
    const auto& filter =
      irs::utils::downCast<duckdb::ExpressionFilter>(*spec.filter);
    auto& state = states.State(*g.client_context, filter);
    switch (filter.CheckStatistics(stats, state)) {
      case duckdb::FilterPropagateResult::FILTER_ALWAYS_FALSE:
      case duckdb::FilterPropagateResult::FILTER_FALSE_OR_NULL:
        out.segment_dead = true;
        out.active.clear();
        return;
      case duckdb::FilterPropagateResult::FILTER_ALWAYS_TRUE:
        if (spec.is_dynamic) {
          out.active.push_back(spec);
        }
        break;
      case duckdb::FilterPropagateResult::FILTER_TRUE_OR_NULL:
        if (!spec.optional && !spec.is_dynamic && spec.not_null &&
            filter.HoldsForAllButNull(stats, state)) {
          spec.filter = spec.not_null;
          spec.null_check = irs::NullCheckKind::IsNotNull;
          spec.split = nullptr;
        }
        out.active.push_back(spec);
        break;
      case duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE:
        spec.stats = &stats;
        out.active.push_back(spec);
        break;
    }
  }
}

bool UsesColumnForms(const ScanGlobalState& g, const irs::SegmentView& seg) {
  return !g.vector_scorer && !g.dual_filters.empty() && RowsOnlySegment(seg);
}

bool ScanGlobalState::TakesNotes() const noexcept {
  if (notes_for == irs::NotesFor::Nothing || reads_every_row) {
    return notes_for != irs::NotesFor::Nothing;
  }
  const auto asked = segments_asked.fetch_add(1, std::memory_order_relaxed) + 1;
  const auto futile = futile_notes.load(std::memory_order_relaxed);
  return futile < 64 && asked >> futile != 0;
}

const irs::EmptyRowsPtr* ScanGlobalState::AskMemory(
  uint32_t seg, std::span<const irs::ColFilterSpec> active) const {
  auto& memory = reader[seg].Base().Reader().Filters();
  const auto& segment = known_segments[seg];
  const bool takes_notes = TakesNotes();
  uint64_t hash = 0;
  if (takes_notes || memory.MayKnow(filter_bits)) {
    for (const auto& spec : active) {
      hash += spec.lasting ? spec.lasting->hash : 0;
    }
  }
  if (hash != 0 && !memory.FindsNothing(hash)) {
    const auto& known = segment.empty_rows.Get([&] {
      return std::make_shared<const irs::EmptyRows>(
        memory, irs::LastingFilters(active), hash, reader[seg].Docs(),
        takes_notes ? notes_for : irs::NotesFor::Nothing);
    });
    if (known->Any() || known->CountNotes() != 0) {
      return &known;
    }
  }
  segment.nothing.store(true, std::memory_order_relaxed);
  return nullptr;
}

void ScanLocalState::Classify(ScanGlobalState& g, uint32_t seg) {
  if (classified_seg == seg) {
    return;
  }
  const auto& segment = g.reader[seg];
  ClassifySegmentColFilters(segment, g, g.col_filters, filter_states, seg_cls);
  if (!seg_cls.segment_dead && UsesColumnForms(g, segment)) {
    ClassifySegmentColFilters(segment, g, g.dual_filters, filter_states,
                              column_form_cls);
    if (column_form_cls.segment_dead) {
      seg_cls.segment_dead = true;
      seg_cls.active.clear();
    } else {
      seg_cls.active.append_range(column_form_cls.active);
    }
  }
  classified_seg = seg;
}

irs::detail::TableFilter* BeginVerify(ColFilterVerify& verify,
                                      const irs::SegmentView& seg,
                                      ScanGlobalState& g, ScanLocalState& l) {
  verify.Begin(seg, l.seg_cls.active, *g.client_context, l.filter_states,
               g.KnownEmpty(l.classified_seg, l.seg_cls.active));
  return verify.Empty() ? nullptr : &verify;
}

irs::detail::TableFilter* BeginColumnVerify(const irs::SegmentView& seg,
                                            ScanGlobalState& g,
                                            AnnLocalState& l) {
  if (g.dual_filters.empty()) {
    return nullptr;
  }
  ClassifySegmentColFilters(seg, g, g.dual_filters, l.filter_states,
                            l.dual_cls);
  if (l.dual_cls.segment_dead) {
    return nullptr;
  }
  l.column_specs.assign(l.dual_cls.active.begin(), l.dual_cls.active.end());
  l.column_specs.append_range(l.seg_cls.active);
  l.column_verify.Begin(seg, l.column_specs, *g.client_context,
                        l.filter_states);
  return l.column_verify.Empty() ? nullptr : &l.column_verify;
}

}  // namespace sdb::connector
