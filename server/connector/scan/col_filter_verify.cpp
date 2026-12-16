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

#include <algorithm>
#include <array>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/storage/statistics/numeric_stats.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>

#include "connector/scan/col_filter_share.h"
#include "connector/scan/scan_state.h"

namespace sdb::connector {

void ColFilterVerify::Begin(const ScanGlobalState& g,
                            const irs::SegmentView& seg,
                            std::span<const irs::ColFilterSpec> active,
                            irs::ColFilterStateCache& states) {
  auto& context = *g.client_context;
  _chain.Clear();
  _active = active;
  _score_filter = nullptr;
  _score_state = nullptr;
  _vector_scorer = g.vector_scorer;
  _rescorer = nullptr;
  bool any_col = false;
  for (const auto& spec : active) {
    if (spec.is_score) {
      _score_filter = spec.filter;
      _score_state = &states.State(context, *spec.filter);
    } else {
      any_col = true;
    }
  }
  if (_score_filter && _vector_scorer) {
    _source = _vector_scorer->Source();
    const auto* column = seg.Column(_vector_scorer->field_id);
    if (_source == ScoreSource::ExactOrMissing &&
        (!column || !irs::detail::MayHaveNullRows(*column))) {
      _source = ScoreSource::Exact;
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

uint32_t ColFilterVerify::NarrowScores(irs::doc_id_t* docs,
                                       irs::score_t* scores, uint32_t n) {
  SDB_ASSERT(n <= STANDARD_VECTOR_SIZE);
  if (_rescorer) {
    _rescorer->ComputeDistances({docs, n}, {scores, n});
  }
  const auto filter = [&](duckdb::Vector& values) {
    return static_cast<uint32_t>(irs::ColFilterChain::FilterDocsScores(
      values, *_score_state, docs, scores, n));
  };
  duckdb::Vector raw{duckdb::LogicalType::FLOAT,
                     reinterpret_cast<duckdb::data_ptr_t>(scores), n};
  if (!_vector_scorer) {
    return filter(raw);
  }
  std::array<float, STANDARD_VECTOR_SIZE> buffer;
  duckdb::Vector distances{duckdb::LogicalType::FLOAT,
                           reinterpret_cast<duckdb::data_ptr_t>(buffer.data()),
                           n};
  EmitDistances(*_vector_scorer, _source, raw, n, distances);
  return filter(distances);
}

uint32_t ColFilterVerify::Narrow(irs::doc_id_t* docs, irs::score_t* scores,
                                 uint32_t n) {
  if (n == 0) {
    return 0;
  }
  SDB_ASSERT(_score_filter == nullptr || scores != nullptr);
  if (_rescorer) {
    n = static_cast<uint32_t>(_chain.FilterDocs(docs, scores, n));
    return NarrowScores(docs, scores, n);
  }
  if (_score_filter != nullptr) {
    n = NarrowScores(docs, scores, n);
  }
  return static_cast<uint32_t>(_chain.FilterDocs(docs, scores, n));
}

uint32_t ColFilterVerify::Narrow(irs::doc_id_t base, const uint64_t* in,
                                 uint64_t* out, irs::score_t* scores,
                                 uint32_t words) {
  SDB_ASSERT(_score_filter == nullptr ||
             (scores != nullptr) == (_vector_scorer == nullptr));
  if (_score_filter != nullptr && scores != nullptr) {
    irs::ColFilterChain::FilterMaskScores(*_score_filter, *_score_state, in,
                                          out, scores, words);
    in = out;
  }
  return static_cast<uint32_t>(_chain.FilterMask(base, in, out, words));
}

bool ColFilterVerify::MayPassBelow(irs::score_t score) {
  SDB_ASSERT(_score_filter && _vector_scorer);
  constexpr float kFarthestScore = std::numeric_limits<float>::lowest() / 4;
  std::array<float, 2> raw{score, kFarthestScore};
  std::array<float, 2> range;
  const auto& type = duckdb::LogicalType::FLOAT;
  duckdb::Vector scores{type, reinterpret_cast<duckdb::data_ptr_t>(raw.data()),
                        raw.size()};
  duckdb::Vector distances{
    type, reinterpret_cast<duckdb::data_ptr_t>(range.data()), range.size()};
  EmitDistances(*_vector_scorer, ScoreSource::Estimated, scores, range.size(),
                distances);
  const auto [min, max] = std::minmax(range[0], range[1]);
  auto stats = duckdb::NumericStats::CreateEmpty(type);
  stats.SetHasNoNullFast();
  duckdb::NumericStats::SetMin(stats, duckdb::Value::FLOAT(min));
  duckdb::NumericStats::SetMax(stats, duckdb::Value::FLOAT(max));
  return !irs::ZoneDead(
    _score_filter->Cast<duckdb::ExpressionFilter>().CheckStatistics(
      stats, *_score_state));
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
    };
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
         RowsOnlySegment(seg);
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
  verify.Begin(g, seg, l.seg_cls.active, l.filter_states);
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
  l.column_verify.Begin(g, seg, l.column_specs, l.filter_states);
  return l.column_verify.Empty() ? nullptr : &l.column_verify;
}

}  // namespace sdb::connector
