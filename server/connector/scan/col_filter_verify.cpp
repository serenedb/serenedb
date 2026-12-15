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

#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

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
  const auto& columns = seg.Base().Reader();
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

namespace {

bool AddSegmentColFilter(const irs::SegmentView& seg, ScanGlobalState& g,
                         const ScanGlobalState::ColFilter& cf,
                         irs::ColFilterStateCache& states,
                         irs::ColFilterClassification& out) {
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
  };
  if (spec.is_score || !spec.row_fields.empty()) {
    out.active.push_back(spec);
    return true;
  }
  const auto* column = seg.Column(spec.field);
  if (spec.row_gather) {
    if (!column) {
      out.segment_dead = true;
      out.active.clear();
      return false;
    }
    out.active.push_back(spec);
    return true;
  }
  const auto* reader =
    column && !cf.extract_path.empty()
      ? irs::DirectExtractLeaf(*column, cf.extract_path, cf.type)
      : column;
  if (column && !reader) {
    out.active.push_back(spec);
    return true;
  }
  if (!reader) {
    if (!states.AdmitsNull(*g.client_context, *spec.filter, cf.type)) {
      out.segment_dead = true;
      out.active.clear();
      return false;
    }
    return true;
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
      return false;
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
  return true;
}

}  // namespace

void ClassifySegmentColFilters(
  const irs::SegmentView& seg, ScanGlobalState& g,
  std::span<const ScanGlobalState::ColFilter> filters,
  irs::ColFilterStateCache& states, irs::ColFilterClassification& out) {
  out.segment_dead = false;
  out.active.clear();
  for (const auto& cf : filters) {
    if (!AddSegmentColFilter(seg, g, cf, states, out)) {
      return;
    }
  }
}

bool UsesColumnForms(const ScanGlobalState& g, const irs::SegmentView& seg) {
  return !g.vector_scorer && !g.dual_filters.empty() && RowsOnlySegment(seg);
}

void ScanLocalState::Classify(ScanGlobalState& g, uint32_t seg) {
  if (std::exchange(classified_seg, seg) == seg) {
    return;
  }
  const auto& segment = g.reader[seg];
  const bool uses_column_forms = UsesColumnForms(g, segment);
  const bool per_segment = !uses_column_forms && g.column_checks.Active();
  if (!per_segment) {
    seg_cls.segment_dead = false;
    seg_cls.active.clear();
    for (size_t i = 0; i != g.col_filters.size(); ++i) {
      if (uses_column_forms && g.col_filters[i].row_gather &&
          g.column_checks.IsDeferred(i)) {
        continue;
      }
      if (!AddSegmentColFilter(segment, g, g.col_filters[i], filter_states,
                               seg_cls)) {
        return;
      }
    }
    if (uses_column_forms) {
      for (const auto& cf : g.dual_filters) {
        if (!AddSegmentColFilter(segment, g, cf, filter_states, seg_cls)) {
          return;
        }
      }
    }
    return;
  }
  seg_cls.segment_dead = false;
  seg_cls.active.clear();
  for (size_t i = 0; i != g.col_filters.size(); ++i) {
    if (g.col_filters[i].row_gather && g.column_checks.IsDeferred(i)) {
      continue;
    }
    if (!AddSegmentColFilter(segment, g, g.col_filters[i], filter_states,
                             seg_cls)) {
      return;
    }
  }
  EnsureSegmentQuery(g, this, seg);
  const auto checked = g.segments[seg].checked_duals;
  for (const auto& deferred : g.column_checks.deferred) {
    if ((checked & deferred.dual_mask) == 0 &&
        !AddSegmentColFilter(segment, g, g.col_filters[deferred.col_filter],
                             filter_states, seg_cls)) {
      return;
    }
  }
  irs::ForEachSetBit(checked, [&](uint32_t i) {
    if (!seg_cls.segment_dead) {
      AddSegmentColFilter(segment, g, g.dual_filters[i], filter_states,
                          seg_cls);
    }
  });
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
  ClassifySegmentColFilters(seg, g, g.dual_filters, l.filter_states,
                            l.dual_cls);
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
