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

#include "connector/scan/col_filter_verify.h"

#include <absl/algorithm/container.h>

#include <duckdb/planner/filter/expression_filter.hpp>
#include <duckdb/storage/table/column_segment.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/scan/col_filter_share.h"
#include "connector/scan/scan_state.h"

namespace sdb::connector {

void ColFilterVerify::Begin(const irs::SegmentView& seg,
                            std::span<const irs::ColFilterSpec> active,
                            duckdb::ClientContext& context,
                            irs::ColFilterStateCache& states) {
  _chain.Clear();
  _active = active;
  _score_filter = nullptr;
  _score_state = nullptr;
  bool any_col = false;
  for (const auto& spec : active) {
    if (spec.is_score) {
      _score_filter = spec.filter;
      _score_state = &states.State(context, *spec.filter);
    } else {
      any_col = true;
    }
  }
  if (!any_col) {
    _ctx.reset();
    return;
  }
  const auto& columns = seg.Base().Columns();
  if (_ctx) {
    _ctx->Reset(columns);
  } else {
    _ctx = std::make_unique<irs::ReadContext>(columns);
  }
  _chain.Bind(seg, *_ctx, active, context, states);
  _chain.FinishBind();
}

uint32_t ColFilterVerify::Narrow(irs::doc_id_t* docs, irs::score_t* scores,
                                 uint32_t n) {
  if (n == 0) {
    return 0;
  }
  SDB_ASSERT(_score_filter == nullptr || scores != nullptr);
  duckdb::idx_t left = n;
  if (_score_filter != nullptr) {
    left = irs::ColFilterChain::FilterDocsScores(*_score_filter, *_score_state,
                                                 docs, scores, left);
  }
  return static_cast<uint32_t>(_chain.FilterDocs(docs, scores, left));
}

uint32_t ColFilterVerify::Narrow(irs::doc_id_t base, const uint64_t* in,
                                 uint64_t* out, irs::score_t* scores,
                                 uint32_t words) {
  SDB_ASSERT(_score_filter == nullptr || scores != nullptr);
  if (_score_filter != nullptr) {
    irs::ColFilterChain::FilterMaskScores(*_score_filter, *_score_state, in,
                                          out, scores, words);
    in = out;
  }
  return static_cast<uint32_t>(_chain.FilterMask(base, in, out, words));
}

uint64_t ColFilterVerify::CountAndClear(irs::doc_id_t base, uint64_t* mask,
                                        uint32_t words) {
  SDB_ASSERT(_score_filter == nullptr);
  return static_cast<uint64_t>(_chain.CountMask(base, mask, words));
}

double ColFilterVerify::Share() const {
  double share = 1.0;
  for (const auto& spec : _active) {
    if (spec.stats) {
      share *= EstimateShare(
        *spec.filter->Cast<duckdb::ExpressionFilter>().expr, *spec.stats);
    }
  }
  return share;
}

void ClassifySegmentColFilters(
  const irs::SegmentView& seg, ScanGlobalState& g,
  std::span<const ScanGlobalState::ColFilter> filters,
  irs::ColFilterStateCache& states, irs::ColFilterClassification& out,
  bool prepare_leaves, uint64_t groups) {
  out.segment_dead = false;
  out.active.clear();
  if (filters.empty()) {
    return;
  }
  for (const auto& cf : filters) {
    if (cf.group != irs::ClauseGroups::kNone && (groups >> cf.group & 1) == 0) {
      continue;
    }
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
    };
    if (prepare_leaves && !cf.row_leaves.empty()) {
      spec.row_leaves = states.Leaves(*cf.filter, seg, cf.row_leaves);
    }
    if (spec.is_score || !spec.row_fields.empty()) {
      out.active.push_back(spec);
      continue;
    }
    const auto* column = seg.Column(spec.field);
    if (spec.row_gather) {
      if (column == nullptr) {
        out.segment_dead = true;
        out.active.clear();
        return;
      }
      out.active.push_back(spec);
      continue;
    }
    const auto* reader =
      column != nullptr && !cf.extract_path.empty()
        ? irs::DirectExtractLeaf(*column, cf.extract_path, cf.type)
        : column;
    if (column != nullptr && reader == nullptr) {
      out.active.push_back(spec);
      continue;
    }
    if (reader == nullptr) {
      if (!states.AdmitsNull(*g.client_context, *spec.filter, cf.type)) {
        out.segment_dead = true;
        out.active.clear();
        return;
      }
      continue;
    }
    const auto& stats = reader->MergedStatistics();
    const auto verdict =
      spec.filter->Cast<duckdb::ExpressionFilter>().CheckStatistics(
        stats, states.State(*g.client_context, *spec.filter));
    switch (verdict) {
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
        if (!spec.optional && !spec.is_dynamic && spec.not_null) {
          spec.filter = spec.not_null;
          spec.null_check = irs::NullCheckKind::IsNotNull;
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
  return g.vector_scorer == nullptr && !g.dual_filters.empty() &&
         !g.GroupsClaims() && RowsOnlySegment(seg);
}

uint64_t CheckedGroups(ScanGlobalState& g, ScanLocalState& l, uint32_t seg) {
  if (g.GroupsClaims()) {
    EnsureSegmentQuery(g, &l, seg);
    return g.segments[seg].checked;
  }
  return UsesColumnForms(g, g.reader[seg]) ? ~uint64_t{0} : 0;
}

void ScanLocalState::Classify(ScanGlobalState& g, uint32_t seg) {
  if (classified_seg == seg) {
    return;
  }
  const auto& segment = g.reader[seg];
  ClassifySegmentColFilters(segment, g, g.col_filters, filter_states, seg_cls,
                            true);
  if (const auto groups =
        seg_cls.segment_dead ? 0 : CheckedGroups(g, *this, seg);
      groups != 0) {
    if (absl::c_any_of(g.col_filters,
                       [&](const ScanGlobalState::ColFilter& cf) {
                         return cf.group != irs::ClauseGroups::kNone &&
                                (groups >> cf.group & 1) != 0;
                       })) {
      ClassifySegmentColFilters(segment, g, g.col_filters, filter_states,
                                seg_cls, true, ~groups);
    }
    ClassifySegmentColFilters(segment, g, g.dual_filters, filter_states,
                              column_form_cls, true, groups);
    if (column_form_cls.segment_dead) {
      seg_cls.segment_dead = true;
      seg_cls.active.clear();
    } else {
      seg_cls.active.insert(seg_cls.active.end(),
                            column_form_cls.active.begin(),
                            column_form_cls.active.end());
    }
  }
  classified_seg = seg;
}

irs::detail::TableFilter* BeginVerify(ColFilterVerify& verify,
                                      const irs::SegmentView& seg,
                                      ScanGlobalState& g, ScanLocalState& l) {
  verify.Begin(seg, l.seg_cls.active, *g.client_context, l.filter_states);
  return verify.Empty() ? nullptr : &verify;
}

irs::detail::TableFilter* BeginColumnVerify(const irs::SegmentView& seg,
                                            ScanGlobalState& g,
                                            AnnLocalState& l) {
  if (g.dual_filters.empty()) {
    return nullptr;
  }
  ClassifySegmentColFilters(seg, g, g.dual_filters, l.filter_states, l.dual_cls,
                            true);
  if (l.dual_cls.segment_dead) {
    return nullptr;
  }
  l.column_specs.assign(l.dual_cls.active.begin(), l.dual_cls.active.end());
  l.column_specs.insert(l.column_specs.end(), l.seg_cls.active.begin(),
                        l.seg_cls.active.end());
  l.column_verify.Begin(seg, l.column_specs, *g.client_context,
                        l.filter_states);
  return l.column_verify.Empty() ? nullptr : &l.column_verify;
}

}  // namespace sdb::connector
