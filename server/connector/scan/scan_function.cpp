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

#include "connector/scan/scan_function.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <cmath>
#include <iresearch/catalog/catalog_entry/table_catalog_entry.hpp>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/multi_file/multi_file_reader.hpp>
#include <iresearch/common/time_point.hpp>
#include <iresearch/common/vector/array_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/execution/operator/helper/physical_limit.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/main/profiler/profiling_node.hpp>
#include <iresearch/main/query_profiler.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/planner/bound_result_modifier.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/search/filters/nested_filter.hpp>
#include <iresearch/search/scorers/vector_similarity_scorer.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/settings.hpp>
#include <magic_enum/magic_enum.hpp>

#include "connector/column_id.h"
#include "connector/optimizer/iresearch_plan.h"
#include "connector/scan/scan_state.h"
#include "query/config.h"
#include "search/scorer_options.h"

namespace sdb::connector {
namespace {

void PrefetchTerms(const irs::Filter& filter,
                   std::span<const irs::SegmentView> reader) {
  const auto count = reader.size();
  if (count == 0) {
    return;
  }
  bool fetching = filter.Prefetch(reader[0]);
  if (count > 1) {
    fetching = filter.Prefetch(reader[count - 1]) || fetching;
  }
  if (!fetching) {
    return;
  }
  for (size_t i = 1; i + 1 < count; ++i) {
    filter.Prefetch(reader[i]);
  }
}

bool HasNested(const irs::Filter& filter) {
  if (filter.type() == irs::Type<irs::ByNestedFilter>::id()) {
    return true;
  }
  bool nested = false;
  const_cast<irs::Filter&>(filter).VisitChildren(
    [&](irs::Filter::ptr& child, bool) {
      if (!nested && child && HasNested(*child)) {
        nested = true;
      }
    });
  return nested;
}

constexpr std::string_view kIndexProfileMetric = "operator.index_profile";

void OpenSegmentFiles(const ScanGlobalState& g, bool terms) {
  const auto* version = g.view.version;
  if (!version || version->Segments().data() != g.reader.data()) {
    return;
  }
  version->Open();
  if (!g.col_filters.empty()) {
    version->LoadColumnStats();
  }
  if (terms) {
    version->LoadTermStats();
  }
}

void ClassifySegments(ScanGlobalState& g) {
  const auto start = g.profile ? duckdb::TimePoint::Now() : 0;
  absl::Cleanup classified = [&] {
    if (g.profile) {
      g.profile->SetSegments(ElapsedTicks(start), g.segment_order.size(),
                             g.total_segments);
    }
  };
  g.segment_order.clear();
  g.segment_order.reserve(g.total_segments);
  if (g.col_filters.empty()) {
    for (uint32_t si = 0; si < g.total_segments; ++si) {
      g.segment_order.push_back(si);
    }
    return;
  }
  irs::ColFilterStateCache init_states;
  irs::ColFilterClassification cls;
  for (uint32_t si = 0; si < g.total_segments; ++si) {
    ClassifySegmentColFilters(g.reader[si], g, g.col_filters, init_states, cls);
    SDB_IF_FAILURE("classify_segments_keep_dead") { cls.segment_dead = false; }
    if (!cls.segment_dead) {
      g.segment_order.push_back(si);
    }
  }
}

void StartProfile(ScanGlobalState& g, const ScanBindData& bind,
                  uint64_t snapshot_ticks) {
  g.profile = std::make_unique<ScanProfile>(
    g.filter ? IndexFilterTree(bind, *g.filter)
             : irs::FilterTree{duckdb::ExplainNode{}},
    ColumnChecks(g), bind.lookup.label,
    irs::GetBoolSetting(*g.client_context, "sdb_index_profile_nodes"),
    snapshot_ticks);
}

std::optional<uint64_t> EvaluateLimitValue(duckdb::ClientContext& context,
                                           const duckdb::Expression& expr) {
  const auto value =
    duckdb::ExpressionExecutor::EvaluateScalar(context, expr, true);
  if (value.IsNull()) {
    return std::nullopt;
  }
  const auto n = value.GetValue<duckdb::idx_t>();
  if (n > duckdb::PhysicalLimit::MAX_LIMIT_VALUE) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Max value ", n, " for LIMIT/OFFSET is ",
                            duckdb::PhysicalLimit::MAX_LIMIT_VALUE));
  }
  return n;
}

void EvaluateTopK(duckdb::ClientContext& context, const ScanBindData& ss,
                  ScanGlobalState& g) {
  const auto limit = EvaluateLimitValue(context, *ss.score.top_k_expr);
  const uint64_t offset =
    ss.score.top_offset_expr
      ? EvaluateLimitValue(context, *ss.score.top_offset_expr).value_or(0)
      : 0;
  constexpr uint64_t kMaxTopK = std::numeric_limits<uint32_t>::max();
  if (!ss.score.top_n_consumed) {
    if (limit && *limit != 0 && *limit + offset <= kMaxTopK) {
      g.top_k = *limit + offset;
    }
    return;
  }
  const uint64_t live = g.view.version->LiveDocs();
  if ((limit && *limit == 0) || offset >= live) {
    g.empty_answer = true;
    g.top_k = 1;
    return;
  }
  g.top_k = std::min({limit ? *limit + offset : kMaxTopK, live, kMaxTopK});
  g.top_offset = offset;
}

bool SameLimit(const duckdb::BoundLimitNode& node,
               const duckdb::Expression* expr) {
  switch (node.Type()) {
    case duckdb::LimitNodeType::UNSET:
      return !expr;
    case duckdb::LimitNodeType::CONSTANT_VALUE:
      return expr &&
             expr->Equals(duckdb::BoundConstantExpression{duckdb::Value::BIGINT(
               static_cast<int64_t>(node.GetConstantValue()))});
    case duckdb::LimitNodeType::EXPRESSION_VALUE:
      return expr && expr->Equals(node.GetValueExpression());
    default:
      return false;
  }
}

std::vector<float> EvaluateQueryVector(duckdb::ClientContext& context,
                                       const VectorScorerOptions& vs) {
  const auto target =
    duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, vs.dims);
  const auto bad = [&](const char* what) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("the query vector of a vector search ", what));
  };
  duckdb::Vector evaluated{vs.query_expr->GetReturnType(), 1};
  {
    duckdb::ExpressionExecutor executor{context, *vs.query_expr};
    executor.ExecuteExpression(evaluated);
  }
  duckdb::Vector casted{target, 1};
  std::string error;
  if (!duckdb::VectorOperations::TryCast(context, evaluated, casted, 1,
                                         &error)) {
    bad(absl::StrCat("is not a ", target.ToString(), ": ", error).c_str());
  }
  casted.Flatten();
  if (!duckdb::FlatVector::Validity(casted).RowIsValid(0)) {
    bad("is NULL");
  }
  auto& child = duckdb::ArrayVector::GetChild(casted);
  child.Flatten();
  if (!duckdb::FlatVector::Validity(child).CheckAllValid(vs.dims)) {
    bad("holds NULL");
  }
  const auto* data = duckdb::FlatVector::GetData<float>(child);
  return std::vector<float>{data, data + vs.dims};
}

const VectorScorerOptions& PrepareVectorScorer(
  ScanGlobalState& state, duckdb::ClientContext& context,
  const VectorScorerOptions& planned) {
  auto& vs = state.owned_vector_scorer.emplace(planned);
  RefreshVectorKnobs(vs, context);
  vs.rescore_all = state.has_lookup_filter;
  if (vs.query_expr) {
    vs.query_vector = EvaluateQueryVector(context, vs);
  }
  SDB_ENSURE(!vs.query_vector.empty(),
             "a vector search has a query vector to search for");
  if (state.top_k) {
    if (vs.kind == irs::AnnKind::Hnsw) {
      const auto k = static_cast<double>(*state.top_k);
      vs.min_ef = ClampCandidates(SegmentBeamShare(k, state.total_segments), k,
                                  state.view.version->LiveDocs());
    }
    vs.top_k = static_cast<uint32_t>(*state.top_k);
  } else if (vs.radius == std::numeric_limits<float>::max()) {
    vs.exact = true;
  }
  if (vs.kind == irs::AnnKind::Hnsw && vs.ef_search == 0) {
    vs.ef_search =
      std::max(vs.ef_construction,
               state.top_k ? static_cast<uint32_t>(*state.top_k) : uint32_t{1});
  }
  state.vector_scorer = &vs;
  return vs;
}

}  // namespace

std::unique_ptr<duckdb::GlobalTableFunctionState> IResearchScanInitGlobal(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  auto& bind_data = input.bind_data->Cast<ScanBindData>();
  auto state = std::make_unique<ScanGlobalState>();
  const bool profiled =
    duckdb::QueryProfiler::Get(context).MetricIsTracked(kIndexProfileMetric);
  absl::Cleanup finish_init = [g = state.get()] {
    if (g->profile) {
      g->profile->FinishInit();
    }
  };

  InitScanState(*state, &context, bind_data, input);

  const auto& ss = bind_data;
  if (!ss.offsets.requests.empty() && !ss.search.filter) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("ts_offsets() requires an inverted index scan in the same "
              "sub-query"));
  }
  if (state->ScanExplain() && !ss.score.text && !ss.score.vector) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("ts_explain() requires a scorer function on the same index in "
              "the query"),
      ERR_HINT("Add a scorer such as BM25(", ss.RelationName(),
               ".tableoid) to the select list or ORDER BY."));
  }
  state->scan = &ss;
  const auto snapshot_start = profiled ? duckdb::TimePoint::Now() : 0;
  AcquireScanSnapshot(*state, context, ss);
  const auto snapshot_ticks = profiled ? ElapsedTicks(snapshot_start) : 0;
  if (input.sample_options) {
    state->sampling = duckdb::ScanSamplingInfo::FromOptions(
      *input.sample_options, state->view.version->LiveDocs());
    state->sample_seed = input.sample_options->seed;
  }
  if (ss.score.text && ss.relation.kind == ScanEntryKind::SearchTable &&
      !state->ClaimedWhere()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG(ss.score.text->Name(),
              "() requires an inverted index scan in the same sub-query"));
  }
  state->vector_scorer = ss.score.vector ? &*ss.score.vector : nullptr;
  state->top_k = ss.score.top_k;
  state->top_offset = ss.score.top_n_consumed ? ss.score.top_offset : 0;
  if (!state->top_k && ss.score.top_k_expr) {
    EvaluateTopK(context, ss, *state);
  }
  if (state->top_k) {
    state->top_k = std::min<uint64_t>(
      {*state->top_k, std::max<uint64_t>(state->view.version->LiveDocs(), 1),
       std::numeric_limits<uint32_t>::max()});
  }

  ClassifyColumnstoreProjections(*state, bind_data);
  state->shape = DecideShape(*state, ss);

  if (state->shape == ScanShape::TsDict) {
    const auto& out = state->output_projection_ids;
    const bool real_output = out.empty()
                               ? state->has_real_column
                               : absl::c_any_of(out, [&](duckdb::idx_t proj) {
                                   return state->projected_columns[proj] !=
                                          duckdb::DConstants::INVALID_INDEX;
                                 });
    if (real_output) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("ts_dict_agg() cannot be combined with other table columns"));
    }
    if (ss.search.filter) {
      state->filter = ss.search.filter.get();
    }
    if (profiled) {
      StartProfile(*state, bind_data, snapshot_ticks);
    }
    state->queries.resize(state->total_segments);
    const bool seeks_one_term =
      absl::c_any_of(ss.ts_dict.requests, [](const TsDictRequest& req) {
        return !req.having_filter && req.term_uses != TsDictTermUses::None &&
               (req.term_uses & TsDictTermUses::Full) == TsDictTermUses::None;
      });
    state->splittable =
      !seeks_one_term && (ss.search.filter || !state->col_filters.empty() ||
                          absl::c_any_of(state->reader, [](const auto& seg) {
                            return seg.HasDeletes();
                          }));
    OpenSegmentFiles(*state, true);
    BuildTsDictFields(*state);
    ClassifySegments(*state);
    BuildClaimPlan(*state, context);
    if (state->splittable) {
      BuildTsDictCounts(*state);
    }
    return state;
  }

  if (state->needs_lookup && ss.relation.IsInvertedIndex()) {
    const auto pk_kind = ss.relation.ScannedIndex().pk;
    if (pk_kind == catalog::PkColumnKind::None) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("inverted index \"",
                ss.relation.inverted_index->name.GetIdentifierName(),
                "\" was created WITH (store_pk = 'none'), so it does not store "
                "row PKs and hits cannot be mapped back to source rows; select "
                "only INCLUDE'd columns, counts or scores through this index"));
    }
    if (pk_kind == catalog::PkColumnKind::Unable) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("materialising real columns from this view-backed inverted "
                "index is not yet supported -- view body must be a simple "
                "`SELECT * FROM <reader>(literal_args)` over a recognised "
                "fast-path source (read_parquet/csv/json/...)"));
    }
  }
  const auto where = state->ClaimedWhere();
  if (ss.score.vector) {
    const auto& vs = PrepareVectorScorer(*state, context, *ss.score.vector);
    state->owned_filter =
      MakeVectorFilter(vs, where, vs.EffectiveRadius(),
                       state->ClaimedIndexOnly(), !state->dual_filters.empty());
    state->filter = state->owned_filter.get();
  } else {
    state->filter = where ? where.get() : &MatchAllFilter();
  }
  if (profiled) {
    StartProfile(*state, bind_data, snapshot_ticks);
  }
  OpenSegmentFiles(*state, state->filter != &MatchAllFilter());
  if (state->remote) {
    PrefetchTerms(*state->filter, state->reader);
  }
  state->queries.resize(state->total_segments);

  ClassifySegments(*state);

  state->splittable = !(where && HasNested(*where)) && !ss.score.vector;

  if (state->shape == ScanShape::Count) {
    if (state->remote) {
      state->head_prefetch_min = 2;
    }
    BuildClaimPlan(*state, context);
    return state;
  }

  state->needs_terms = !ss.offsets.requests.empty() || state->ScanExplain();
  BuildOffsetsOutputs(*state);

  if (state->shape == ScanShape::TopK || state->shape == ScanShape::Ann ||
      state->shape == ScanShape::Stream) {
    if (ss.score.text) {
      state->scorer_obj = search::MakeScorer(*ss.score.text);
    } else if (ss.score.order) {
      state->scorer_obj = std::make_unique<irs::VectorSimilarityScorer>();
    }
    state->stats_stage =
      state->scorer_obj && state->total_segments != 0 && !ss.score.vector;
  }
  if (state->remote && state->stats_stage) {
    state->head_prefetch_min = 1;
  }

  if (state->shape == ScanShape::TopK) {
    state->prune_scorer =
      ResolvePruneScorer(bind_data.score.prune, state->scorer_obj.get());
    if (state->score_static_floor >
        std::numeric_limits<irs::score_t>::lowest()) {
      state->topk.global_kth_score.store(state->score_static_floor,
                                         std::memory_order_relaxed);
    }
  } else if (state->shape == ScanShape::Stream) {
    const bool topk_disabled =
      irs::GetBoolSetting(context, "sdb_disable_top_k_optimization");
    const bool dynamic_bound =
      state->score_dynamic_filter &&
      (state->score_dynamic_filter->comparison_type ==
         duckdb::ExpressionType::COMPARE_GREATERTHAN ||
       state->score_dynamic_filter->comparison_type ==
         duckdb::ExpressionType::COMPARE_GREATERTHANOREQUALTO);
    const bool static_bound =
      state->score_static_floor > std::numeric_limits<irs::score_t>::lowest();
    if (!topk_disabled && ss.score.text && state->ScanScore() &&
        (dynamic_bound || static_bound)) {
      state->prune_scorer =
        ResolvePruneScorer(bind_data.score.prune, state->scorer_obj.get());
    }
  }

  BuildClaimPlan(*state, context);

  if (state->scorer_obj && (!ss.score.vector || !ss.score.text)) {
    state->collect_threads = std::max<uint32_t>(1, state->workers);
    state->stats_arena.emplace(duckdb::Allocator::Get(context));
    state->collector.emplace(*state->filter, *state->scorer_obj,
                             *state->stats_arena, state->collect_threads);
    state->stats_scorer = state->collector->GetScorer();
    if (ss.score.vector) {
      state->collector->Finish();
    }
  }
  state->stats_barrier.Reset(static_cast<uint32_t>(state->total_segments));

  if (state->shape == ScanShape::TopK) {
    BuildFetchedCopy(*state);
    InitTopKGlobal(*state, context);
  } else if (state->shape == ScanShape::Ann) {
    BuildFetchedCopy(*state);
    InitAnnGlobal(*state, context);
  }
  return state;
}

std::unique_ptr<duckdb::LocalTableFunctionState> IResearchScanInitLocal(
  duckdb::ExecutionContext&, duckdb::TableFunctionInitInput&,
  duckdb::GlobalTableFunctionState* state) {
  auto& g = state->Cast<ScanGlobalState>();
  const auto worker = g.worker_count.fetch_add(1, std::memory_order_relaxed);
  std::unique_ptr<duckdb::LocalTableFunctionState> result;
  switch (g.shape) {
    case ScanShape::TsDict: {
      result = MakeTsDictLocal(g);
      break;
    }
    case ScanShape::Count: {
      result = std::make_unique<CountLocalState>();
      break;
    }
    case ScanShape::TopK: {
      auto l = std::make_unique<TopKLocalState>();
      l->worker = worker;
      InitTopKLocal(g, *l);
      result = std::move(l);
      break;
    }
    case ScanShape::Ann: {
      auto l = std::make_unique<AnnLocalState>();
      l->worker = worker;
      InitAnnLocal(g, *l);
      result = std::move(l);
      break;
    }
    case ScanShape::ColScan: {
      result = std::make_unique<ColScanLocalState>();
      break;
    }
    case ScanShape::Stream: {
      if (g.ScanScore()) {
        auto l = std::make_unique<StreamLocalState<true>>();
        l->BindOffsets(g);
        result = std::move(l);
      } else {
        auto l = std::make_unique<StreamLocalState<false>>();
        l->BindOffsets(g);
        result = std::move(l);
      }
      break;
    }
  }
  result->Cast<ScanLocalState>().worker = worker;
  return result;
}

duckdb::RandomEngine& SampleRandom(const ScanGlobalState& g,
                                   ScanLocalState& l) {
  if (!l.sample_seeded) {
    if (g.sample_seed.IsValid()) {
      l.sample_random.SetSeed(g.sample_seed.GetIndex());
    }
    l.sample_seeded = true;
  }
  return l.sample_random;
}

void IResearchScanFunction(duckdb::ClientContext& context,
                           duckdb::TableFunctionInput& data,
                           duckdb::DataChunk& output) {
  auto& g = data.global_state->Cast<ScanGlobalState>();
  if (g.empty_answer) {
    return;
  }
  const bool reorder = !g.output_projection_ids.empty();
  auto& base = data.local_state->Cast<ScanLocalState>();
  if (reorder) {
    if (base.scan_chunk.ColumnCount() == 0) {
      base.scan_chunk.Initialize(context, g.projected_types);
    }
    base.scan_chunk.Reset();
  }
  auto& out = reorder ? base.scan_chunk : output;
  switch (g.shape) {
    case ScanShape::TsDict:
      RunTsDictScan(context, g, *data.local_state, out);
      break;
    case ScanShape::Count:
      RunCountScan(data, g, data.local_state->Cast<CountLocalState>(), out);
      break;
    case ScanShape::TopK:
      RunTopKScan(context, data, g, data.local_state->Cast<TopKLocalState>(),
                  out);
      break;
    case ScanShape::Ann:
      RunAnnScan(context, data, g, data.local_state->Cast<AnnLocalState>(),
                 out);
      break;
    case ScanShape::ColScan:
      RunColScan(context, data, g, data.local_state->Cast<ColScanLocalState>(),
                 out);
      break;
    case ScanShape::Stream:
      if (g.ScanScore()) {
        RunStreamScan<true>(context, data, g,
                            data.local_state->Cast<StreamLocalState<true>>(),
                            out);
      } else {
        RunStreamScan<false>(context, data, g,
                             data.local_state->Cast<StreamLocalState<false>>(),
                             out);
      }
      break;
  }
  base.produced_rows += out.size();
  if (reorder) {
    output.ReferenceColumns(out, g.output_projection_ids);
  }
}

void IResearchScanGetMetrics(duckdb::TableFunctionGetMetricsInput& input) {
  auto& l = input.local_state->Cast<ScanLocalState>();
  input.operator_metrics.rows_scanned = l.produced_rows;
  input.operator_metrics.row_groups_scanned = l.rg_units;
  auto& g = input.global_state->Cast<ScanGlobalState>();
  if (!g.profile) {
    return;
  }
  l.ReleasePlans();
  g.profile->Report(input.operator_metrics);
}

duckdb::OperatorPartitionData IResearchGetPartitionData(
  duckdb::ClientContext&, duckdb::TableFunctionGetPartitionInput& input) {
  return duckdb::OperatorPartitionData{
    input.local_state->Cast<ScanLocalState>().batch};
}

double IResearchScanProgress(duckdb::ClientContext&,
                             const duckdb::FunctionData*,
                             const duckdb::GlobalTableFunctionState* gstate_p) {
  return gstate_p->Cast<ScanGlobalState>().units.Progress();
}

void IResearchSetScanOrder(
  duckdb::ClientContext& context,
  std::unique_ptr<duckdb::RowGroupOrderOptions> options,
  duckdb::optional_ptr<duckdb::FunctionData> bind_data) {
  if (!bind_data || !options) {
    return;
  }
  auto& bd = bind_data->Cast<ScanBindData>();
  const auto order_col =
    ScanColumnOfStorage(bd, options->column_idx.GetPrimaryIndex());
  const auto order = [&] {
    return ScanOrderSpec{
      .column = bd.columns.ids[order_col],
      .order_type = options->order_type,
      .null_order = options->null_order,
      .order_by = options->order_by,
      .column_type = options->column_type,
      .storage = options->column_idx,
      .skipped_groups = options->row_group_offset,
      .skipped_null_groups = options->leading_null_group_offset,
      .row_limit = options->row_limit,
    };
  };
  if (options->row_group_offset != 0 ||
      options->leading_null_group_offset != 0) {
    SDB_ASSERT(order_col < bd.columns.ids.size() &&
               bd.relation.Stores(bd.columns.ids[order_col]));
    bd.scan_order = order();
    return;
  }
  if (irs::GetBoolSetting(context, "sdb_disable_top_k_optimization") ||
      order_col >= bd.columns.ids.size()) {
    return;
  }
  const auto col_id = bd.columns.ids[order_col];
  if (col_id != kInvertedIndexScoreId) {
    if (bd.relation.Stores(col_id) && !bd.scan_order) {
      bd.scan_order = order();
    }
    return;
  }
  if (!options->single_order_key ||
      (!options->row_limit.IsValid() && !options->row_limit_expression) ||
      bd.score.HasTopK()) {
    return;
  }
  const auto take_limit = [&] {
    if (options->row_limit.IsValid()) {
      bd.score.top_k = options->row_limit.GetIndex();
    } else {
      bd.score.top_k_expr = options->row_limit_expression;
      bd.score.top_offset_expr = options->row_offset_expression;
    }
  };
  if (bd.score.text) {
    if (options->order_type != duckdb::OrderType::DESCENDING) {
      return;
    }
    take_limit();
    return;
  }
  if (bd.score.vector) {
    if (options->order_type != bd.score.vector->natural_order ||
        options->null_order == duckdb::OrderByNullType::NULLS_FIRST) {
      return;
    }
    take_limit();
  }
}

void IResearchSetPartitionsToScan(
  std::vector<duckdb::idx_t> partition_indices,
  duckdb::optional_ptr<duckdb::FunctionData> bind_data) {
  auto& bd = bind_data->Cast<ScanBindData>();
  bd.partitions_to_scan.emplace(partition_indices.begin(),
                                partition_indices.end());
}

bool IResearchConsumeTopN(duckdb::ClientContext&,
                          duckdb::FunctionData& bind_data,
                          const duckdb::BoundLimitNode& limit,
                          const duckdb::BoundLimitNode& offset) {
  auto& bd = bind_data.Cast<ScanBindData>();
  if (bd.score.top_k_expr) {
    if (!SameLimit(limit, bd.score.top_k_expr.get()) ||
        !SameLimit(offset, bd.score.top_offset_expr.get())) {
      return false;
    }
  } else {
    if (limit.Type() != duckdb::LimitNodeType::CONSTANT_VALUE ||
        offset.Type() == duckdb::LimitNodeType::EXPRESSION_VALUE) {
      return false;
    }
    const auto skip = offset.Type() == duckdb::LimitNodeType::CONSTANT_VALUE
                        ? offset.GetConstantValue()
                        : duckdb::idx_t{0};
    if (!bd.score.top_k || *bd.score.top_k != limit.GetConstantValue() + skip) {
      return false;
    }
    bd.score.top_offset = skip;
  }
  bd.score.top_n_consumed = true;
  return true;
}

namespace {

void ScanVerifyDmlTarget(duckdb::ClientContext&,
                         duckdb::optional_ptr<duckdb::FunctionData> bind_data) {
  const auto& bind = bind_data->Cast<ScanBindData>();
  if (bind.relation.IsInvertedIndex()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
      ERR_MSG("cannot open relation \"",
              bind.relation.inverted_index->name.GetIdentifierName(), "\""),
      ERR_DETAIL("This operation is not supported for indexes."));
  }
}

duckdb::BindInfo ScanGetBindInfo(
  const duckdb::optional_ptr<duckdb::FunctionData> bind_data) {
  auto& bind = const_cast<ScanBindData&>(bind_data->Cast<ScanBindData>());
  if (bind.relation.table_entry) {
    return duckdb::BindInfo(*bind.relation.table_entry);
  }
  return duckdb::BindInfo(duckdb::ScanType::TABLE);
}

std::unique_ptr<duckdb::NodeStatistics> ScanCardinality(
  duckdb::ClientContext& context, const duckdb::FunctionData* bind_data) {
  if (!bind_data) {
    return nullptr;
  }
  return bind_data->Cast<ScanBindData>().Cardinality(context);
}

duckdb::virtual_column_map_t ScanGetVirtualColumns(
  duckdb::ClientContext&, duckdb::optional_ptr<duckdb::FunctionData> bind_p) {
  duckdb::virtual_column_map_t result;
  if (!bind_p) {
    return result;
  }
  const auto& bind = bind_p->Cast<ScanBindData>();
  if (bind.relation.table_entry) {
    result = bind.relation.table_entry->GetVirtualColumns();
  }
  if (bind.IsViewBacked()) {
    result.insert(
      {duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX,
       duckdb::TableColumn("file_index", duckdb::LogicalType::UBIGINT)});
    result.insert(
      {kColumnIdentifierPkRowNumber,
       duckdb::TableColumn("row_number", duckdb::LogicalType::BIGINT)});
  }
  if (LooksUpByPk(bind)) {
    result.insert({kColumnIdentifierGeneratedPk,
                   duckdb::TableColumn("pk", *GeneratedPkTypeOf(bind))});
  }
  result.insert(
    {kColumnIdentifierDocAddress,
     duckdb::TableColumn("iresearch_pk", duckdb::LogicalType::BIGINT)});
  result.insert({kColumnIdentifierTableOid,
                 duckdb::TableColumn("tableoid", duckdb::LogicalType::BIGINT)});
  if (bind.relation.kind == ScanEntryKind::SearchTable &&
      !bind.HasPushdowns()) {
    result.insert(
      {duckdb::COLUMN_IDENTIFIER_ROW_NUMBER,
       duckdb::TableColumn("row_number", duckdb::LogicalType::BIGINT)});
  }
  result.insert({duckdb::COLUMN_IDENTIFIER_EMPTY,
                 duckdb::TableColumn("", duckdb::LogicalType::BOOLEAN)});
  return result;
}

void ScanSerialize(duckdb::Serializer& serializer,
                   const duckdb::optional_ptr<duckdb::FunctionData> bind_data,
                   const duckdb::BoundTableFunction&) {
  const auto& bind = bind_data->Cast<ScanBindData>();
  if (bind.HasPushdowns()) {
    throw duckdb::NotImplementedException(
      "iresearch_scan serialization of pushed-down search not implemented");
  }
  const auto& relation = bind.relation;
  const duckdb::InCatalogEntry& entry =
    relation.inverted_index
      ? static_cast<const duckdb::InCatalogEntry&>(*relation.inverted_index)
      : *relation.table_entry;
  serializer.WriteProperty(100, "relation", std::string{bind.RelationName()});
  serializer.WriteProperty(101, "catalog", entry.catalog.GetName());
  serializer.WriteProperty(102, "oid", entry.oid);
  serializer.WriteProperty(103, "kind",
                           std::string{magic_enum::enum_name(relation.kind)});
  serializer.WriteList(104, "columns", bind.columns.ids.size(),
                       [&](auto& list, duckdb::idx_t i) {
                         list.WriteElement(bind.columns.ids[i]);
                       });
  serializer.WriteList(
    105, "pushed", bind.columns.pushed.size(),
    [&](auto& list, duckdb::idx_t i) {
      const auto& [output, name] = bind.columns.pushed[i];
      list.WriteObject([&](auto& object) {
        object.WriteProperty(
          100, "output", std::string{magic_enum::enum_name(output.Output())});
        object.WriteProperty(101, "skip", output.Args().skip);
        object.WriteProperty(102, "take", output.Args().take);
        object.WriteProperty(103, "name", name);
      });
    });
}

std::unique_ptr<duckdb::FunctionData> ScanDeserialize(
  duckdb::Deserializer& deserializer, duckdb::BoundTableFunction&) {
  deserializer.ReadProperty<std::string>(100, "relation");
  const auto catalog =
    deserializer.ReadProperty<duckdb::Identifier>(101, "catalog");
  const auto oid = deserializer.ReadProperty<duckdb::idx_t>(102, "oid");
  const auto kind = magic_enum::enum_cast<ScanEntryKind>(
    deserializer.ReadProperty<std::string>(103, "kind"));
  std::vector<ColumnId> columns;
  deserializer.ReadList(104, "columns", [&](auto& list, duckdb::idx_t) {
    columns.push_back(list.template ReadElement<ColumnId>());
  });
  std::vector<PushedOutput> pushed;
  deserializer.ReadList(105, "pushed", [&](auto& list, duckdb::idx_t) {
    list.ReadObject([&](auto& object) {
      const auto output = magic_enum::enum_cast<irs::ColumnOutput>(
        object.template ReadProperty<std::string>(100, "output"));
      SDB_ASSERT(output);
      const auto skip = object.template ReadProperty<uint32_t>(101, "skip");
      const auto take = object.template ReadProperty<uint32_t>(102, "take");
      pushed.push_back(
        {.output = irs::ScanColumn{*output, skip, take},
         .name = object.template ReadProperty<std::string>(103, "name")});
    });
  });
  SDB_ASSERT(kind);
  auto bind =
    RebindScan(deserializer.Get<duckdb::ClientContext&>(), catalog, oid, *kind);
  SDB_ASSERT(bind->columns.ids == columns);
  bind->columns.pushed = std::move(pushed);
  return bind;
}

}  // namespace

duckdb::TableFunction CreateIResearchScanFunction() {
  duckdb::FunctionSignature signature;
  signature.AddArgs("path", duckdb::LogicalType::VARCHAR);
  duckdb::TableFunction func{
    "iresearch_scan", std::move(signature),    IResearchScanFunction,
    ScanBind,         IResearchScanInitGlobal,
  };
  func.init_local = IResearchScanInitLocal;
  func.cardinality = ScanCardinality;
  func.get_partition_stats = &IResearchScanPartitionStats;
  func.get_metrics = IResearchScanGetMetrics;
  func.to_string_value = ScanToStringValue;
  func.table_scan_progress = IResearchScanProgress;
  func.get_partition_data = &IResearchGetPartitionData;
  func.get_bind_info = ScanGetBindInfo;
  func.get_virtual_columns = ScanGetVirtualColumns;
  func.get_row_id_columns = IResearchGetRowIdColumns;
  func.verify_dml_target = ScanVerifyDmlTarget;
  func.supports_lookup = &IResearchSupportsLookup;
  func.get_lookup_function = &IResearchGetLookupFunction;
  func.get_lookup_source = &IResearchGetLookupSource;
  func.pushdown_complex_filter = &optimizer::IResearchPushdownComplexFilter;
  func.pushdown_expression = &IResearchPushdownExpression;
  func.projection_expression_pushdown = &IResearchPushdownProjectionExpression;
  func.projection_cast_pushdown = false;
  func.projection_pushdown_keeps_filters = true;
  func.pushdown_remaining_filter = &optimizer::IResearchPushdownRemainingFilter;
  func.set_scan_order = &IResearchSetScanOrder;
  func.set_partitions_to_scan = &IResearchSetPartitionsToScan;
  func.consume_top_n = &IResearchConsumeTopN;
  func.supports_pushdown_extract = &IResearchSupportsPushdownExtract;
  func.supports_pushdown_filter = &IResearchSupportsPushdownFilter;
  func.statistics_extended = &IResearchScanStatistics;
  func.serialize = ScanSerialize;
  func.deserialize = ScanDeserialize;
  func.projection_pushdown = true;
  func.filter_pushdown = true;
  func.filter_prune = true;
  func.sampling_pushdown = true;
  func.multi_column_filter_pushdown = true;
  func.ordered_filter_pushdown = true;
  func.order_preservation_type = duckdb::OrderPreservationType::NO_ORDER;
  return func;
}

void RegisterIResearchScanFunction(duckdb::DatabaseInstance& db) {
  duckdb::BuiltinFunctions loader(db);
  loader.AddFunction(CreateIResearchScanFunction());
  loader.AddMetric({
    .name = std::string{kIndexProfileMetric},
    .metric_type = "map",
    .description = "Time an inverted index scan spends preparing the index "
                   "and running its execution plans",
    .unit = "",
  });
}

}  // namespace sdb::connector
