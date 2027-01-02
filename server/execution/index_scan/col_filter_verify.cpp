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
                            irs::ColFilterStateCache& states) {
  _chain.Clear();
  _checks.Clear();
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
  if (_split.Of(active, context, states)) {
    _chain.Bind(seg, *_ctx, _split.cheap, context, states);
    _checks.Bind(seg, *_ctx, _split.checks, context, states);
    _checks.FinishBind();
  } else {
    _chain.Bind(seg, *_ctx, active, context, states);
  }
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
  left = _chain.FilterDocs(docs, scores, left);
  return static_cast<uint32_t>(_checks.FilterDocs(docs, scores, left));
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
  const auto left = _chain.FilterMask(base, in, out, words);
  return static_cast<uint32_t>(
    _checks.Empty() ? left : _checks.FilterMask(base, out, out, words));
}

uint64_t ColFilterVerify::CountAndClear(irs::doc_id_t base, uint64_t* mask,
                                        uint32_t words) {
  SDB_ASSERT(!_score_state);
  if (_checks.Empty()) {
    return _chain.CountMask(base, mask, words);
  }
  return _chain.FilterMask(base, mask, mask, words) == 0
           ? 0
           : _checks.CountMask(base, mask, words);
}

double ColFilterVerify::Share() const { return EstimateShare(_active); }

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
      .axes = cf.axes,
      .row_gather = cf.row_gather,
      .not_null = cf.not_null.get(),
      .extract_path = cf.extract_path.Empty() ? nullptr : &cf.extract_path,
      .type = &cf.type,
      .row_fields = cf.row_fields,
      .row_types = cf.row_types,
      .row_leaves = cf.row_leaves,
      .split = cf.split ? &*cf.split : nullptr,
      .source = cf.source,
    };
    if (spec.is_score || !spec.row_fields.empty()) {
      out.active.push_back(spec);
      continue;
    }
    const auto* column = seg.Column(spec.field);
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
      column && spec.extract_path
        ? irs::DirectExtractLeaf(*column, *spec.extract_path, cf.type)
        : column;
    std::unique_ptr<duckdb::BaseStatistics> field_stats;
    if (column && !reader) {
      field_stats = irs::FieldStatistics(column->MergedStatistics(),
                                         *spec.extract_path, cf.type);
      if (!field_stats) {
        out.active.push_back(spec);
        continue;
      }
    }
    if (!column) {
      switch (states.OnNull(*g.client_context, *spec.filter, cf.type)) {
        case irs::NullVerdict::Passes:
          break;
        case irs::NullVerdict::Drops:
          out.segment_dead = true;
          out.active.clear();
          return;
        case irs::NullVerdict::Unknown:
          spec.row_fields = {&cf.field, 1};
          spec.row_types = {&cf.type, 1};
          out.active.push_back(spec);
          break;
      }
      continue;
    }
    const auto& stats = reader ? reader->MergedStatistics() : *field_stats;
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
        spec.stats = reader ? &stats : nullptr;
        out.active.push_back(spec);
        break;
    }
  }
}

bool UsesColumnForms(const ScanGlobalState& g, const irs::SegmentView& seg) {
  return !g.vector_scorer && !g.dual_filters.empty() && RowsOnlySegment(seg);
}

void ScanLocalState::Classify(ScanGlobalState& g, uint32_t seg) {
  if (classified_seg == seg) {
    return;
  }
  const auto& segment = g.reader[seg];
  ClassifySegmentColFilters(segment, g, g.col_filters, filter_states, seg_cls);
  auto& own = g.segments[seg];
  for (auto& spec : seg_cls.active) {
    spec.folds = own.folds ? &*own.folds : nullptr;
  }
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
  finds_certain = false;
}

void ScanLocalState::LeaveOutCertain(const ScanGlobalState& g, uint32_t seg) {
  if (classified_seg != seg) {
    return;
  }
  const auto& doubtful = g.segments[seg].doubtful;
  const auto are_certain = [&](irs::ColFilterSpec& spec) {
    spec.doubtful = doubtful;
    return spec.source &&
           absl::c_any_of(doubtful, [&](const irs::DoubtfulDocs& rows) {
             return rows.filter == spec.source && rows.docs &&
                    irs::QueryBuilder::IsEmpty(*rows.docs);
           });
  };
  finds_certain |= std::erase_if(seg_cls.active, are_certain) != 0;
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
  l.column_specs.append_range(l.seg_cls.active);
  for (auto& spec : l.column_specs) {
    spec.doubtful = {};
  }
  l.column_verify.Begin(seg, l.column_specs, *g.client_context,
                        l.filter_states);
  return l.column_verify.Empty() ? nullptr : &l.column_verify;
}

}  // namespace sdb::connector
