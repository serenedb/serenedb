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

#include "server/execution/index_scan/function.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <cmath>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/index/segment/view.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/search/filters/nested.hpp"
#include "iresearch/search/scorers/vector_similarity.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/time_point.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/view.hpp"
#include "server/execution/aggregate/group_counts.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/filter/limit.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/execution/scan/table_scan.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/optimizer/search/plan.hpp"
#include "server/optimizer/search/scorer_options.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/planner/result_modifier.hpp"
#include "server/session/profiler/profiling_node.hpp"
#include "server/session/profiler/query_profiler.hpp"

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
    duckdb::Settings::Get<"sdb_index_profile_nodes", bool>(*g.client_context),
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

size_t EstimateLiveWindows(ScanGlobalState& g, duckdb::ClientContext& context,
                           size_t row_groups) {
  static constexpr size_t kLooks = 256;
  const auto step = irs::math::DivCeil64(row_groups, kLooks);
  irs::ColFilterStateCache states;
  irs::ColFilterClassification classified;
  RowGroupChecks checks;
  size_t live = 0;
  size_t next = 0;
  for (uint32_t seg = 0; seg != g.reader.size(); ++seg) {
    const auto& segment = g.reader[seg];
    const SegmentRowGroups groups{segment, g.rg_size};
    const auto& first_windows = g.first_windows[seg];
    if (next < groups.Count()) {
      ClassifySegmentColFilters(segment, g, g.col_filters, states, classified);
      checks.Clear();
      BuildRowGroupChecks(g, segment, classified.active, context, states,
                          checks);
    }
    for (; next < groups.Count(); next += step) {
      const auto rg = static_cast<uint32_t>(next);
      if (!classified.segment_dead &&
          RowGroupLive(context, checks, groups.Begin(rg), groups.End(rg))) {
        live += first_windows[rg + 1] - first_windows[rg];
      }
    }
    next -= groups.Count();
  }
  return live * step;
}

void CountGroups(ScanGlobalState& g, duckdb::ClientContext& context,
                 irs::CountedScan& counted) {
  const auto is_key = [&](const irs::ColumnstoreProjection& projection) {
    return !projection.IsExtract() &&
           absl::c_linear_search(counted.keys.columns, projection.output_slot);
  };
  if (g.shape != ScanShape::ColScan || g.in_order ||
      g.sampling.do_system_sample || g.NumbersRows() ||
      static_cast<size_t>(absl::c_count_if(g.cs_projections, is_key)) !=
        counted.keys.columns.size()) {
    return;
  }
  size_t windows = 0;
  size_t row_groups = 0;
  g.first_windows.reserve(g.reader.size());
  for (const auto& segment : g.reader) {
    const SegmentRowGroups groups{segment, g.rg_size};
    auto& first_windows = g.first_windows.emplace_back();
    first_windows.reserve(groups.Count() + 1);
    row_groups += groups.Count();
    for (uint32_t rg = 0; rg != groups.Count(); ++rg) {
      first_windows.push_back(windows);
      windows += irs::math::DivCeil64(groups.End(rg) - groups.Begin(rg),
                                      STANDARD_VECTOR_SIZE);
    }
    first_windows.push_back(windows);
  }
  g.counts = counted.counts.get();
  if (!g.counts) {
    g.may_stop_early = true;
    counted.windows = windows;
    counted.live_windows = EstimateLiveWindows(g, context, row_groups);
    counted.version = g.view.version;
    return;
  }
  SDB_ENSURE(counted.version == g.view.version,
             "both reads of a scan that counts groups see the same rows");
  if (g.counts->HasWinners()) {
    g.col_filters.clear();
    g.pushed_filters = nullptr;
  } else {
    std::erase_if(g.cs_projections,
                  [&](const auto& projection) { return !is_key(projection); });
  }
}

}  // namespace

std::unique_ptr<duckdb::GlobalTableFunctionState> IResearchScanInitGlobal(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  auto& bind_data = irs::utils::downCast<ScanBindData>(*input.bind_data);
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
      ERR_HINT("Add a scorer such as BM25(", ss.relation.name,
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
  state->row_limit = input.row_limit;
  if (ss.score.text && ss.relation.kind == ScanKind::Table &&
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
  state->in_order = EmitsUnits(state->shape) && input.partition_info &&
                    input.partition_info->RequiresOrder();
  if (input.op && input.op->type == duckdb::PhysicalOperatorType::TABLE_SCAN) {
    if (const auto& counted =
          irs::utils::downCast<duckdb::PhysicalTableScan>(*input.op)
            .counted_scan) {
      CountGroups(*state, context, *counted);
    }
  }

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

  if (state->needs_lookup) {
    const auto pk_kind = ss.relation.config->pk;
    if (pk_kind == search::PkColumnKind::None) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("inverted index \"", ss.relation.name,
                "\" was created WITH (store_pk = 'none'), so it does not store "
                "row PKs and hits cannot be mapped back to source rows; select "
                "only INCLUDE'd columns, counts or scores through this index"));
    }
    if (pk_kind == search::PkColumnKind::Unable) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("materialising real columns from this view-backed inverted "
                "index is not yet supported -- view body must be a simple "
                "`SELECT * FROM <reader>(literal_args)` over a recognised "
                "fast-path source (read_parquet/csv/json/...)"),
        ERR_HINT("A table on another server needs a primary key, or the index "
                 "WITH (key_columns = '...')."));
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
      duckdb::Settings::Get<"sdb_disable_top_k_optimization", bool>(context);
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
  auto& g = irs::utils::downCast<ScanGlobalState>(*state);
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
  auto& local = irs::utils::downCast<ScanLocalState>(*result);
  local.worker = worker;
  local.batch = uint64_t{g.units.Size()} + worker;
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
  auto& g = irs::utils::downCast<ScanGlobalState>(*data.global_state);
  if (g.empty_answer) {
    return;
  }
  const bool reorder = !g.output_projection_ids.empty();
  auto& base = irs::utils::downCast<ScanLocalState>(*data.local_state);
  base.bound_keeper = data.bound_keeper;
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
      RunCountScan(
        data, g, irs::utils::downCast<CountLocalState>(*data.local_state), out);
      break;
    case ScanShape::TopK:
      RunTopKScan(context, data, g,
                  irs::utils::downCast<TopKLocalState>(*data.local_state), out);
      break;
    case ScanShape::Ann:
      RunAnnScan(context, data, g,
                 irs::utils::downCast<AnnLocalState>(*data.local_state), out);
      break;
    case ScanShape::ColScan:
      RunColScan(context, data, g,
                 irs::utils::downCast<ColScanLocalState>(*data.local_state),
                 out);
      break;
    case ScanShape::Stream:
      if (g.ScanScore()) {
        RunStreamScan<true>(
          context, data, g,
          irs::utils::downCast<StreamLocalState<true>>(*data.local_state), out);
      } else {
        RunStreamScan<false>(
          context, data, g,
          irs::utils::downCast<StreamLocalState<false>>(*data.local_state),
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
  auto& l = irs::utils::downCast<ScanLocalState>(*input.local_state);
  input.operator_metrics.rows_scanned = l.produced_rows;
  input.operator_metrics.row_groups_scanned = l.rg_units;
  auto& g = irs::utils::downCast<ScanGlobalState>(*input.global_state);
  if (!g.profile) {
    return;
  }
  l.ReleasePlans();
  g.profile->Report(input.operator_metrics);
}

duckdb::OperatorPartitionData IResearchGetPartitionData(
  duckdb::ClientContext&, duckdb::TableFunctionGetPartitionInput& input) {
  return duckdb::OperatorPartitionData{
    irs::utils::downCast<ScanLocalState>(*input.local_state).batch};
}

double IResearchScanProgress(duckdb::ClientContext&,
                             const duckdb::FunctionData*,
                             const duckdb::GlobalTableFunctionState* gstate_p) {
  return irs::utils::downCast<ScanGlobalState>(*gstate_p).units.Progress();
}

void IResearchSetScanOrder(
  duckdb::ClientContext& context,
  std::unique_ptr<duckdb::RowGroupOrderOptions> options,
  duckdb::optional_ptr<duckdb::FunctionData> bind_data) {
  if (!bind_data || !options) {
    return;
  }
  auto& bd = irs::utils::downCast<ScanBindData>(*bind_data);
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
      .group_limit = options->group_limit,
      .single_key = options->single_order_key,
      .keeps_any_groups = options->keeps_any_groups,
      .cost_above = options->cost_above,
    };
  };
  if (options->row_group_offset != 0 ||
      options->leading_null_group_offset != 0) {
    SDB_ASSERT(order_col < bd.columns.ids.size() &&
               bd.relation.Stores(bd.columns.ids[order_col]));
    bd.scan_order = order();
    return;
  }
  if (duckdb::Settings::Get<"sdb_disable_top_k_optimization", bool>(context) ||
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
  auto& bd = irs::utils::downCast<ScanBindData>(*bind_data);
  bd.partitions_to_scan.emplace(partition_indices.begin(),
                                partition_indices.end());
}

bool IResearchFindsTopN(const duckdb::FunctionData& bind_data) {
  const auto& score = irs::utils::downCast<ScanBindData>(bind_data).score;
  return score.top_k || score.top_k_expr;
}

bool IResearchConsumeTopN(duckdb::ClientContext&,
                          duckdb::FunctionData& bind_data,
                          const duckdb::BoundLimitNode& limit,
                          const duckdb::BoundLimitNode& offset) {
  auto& bd = irs::utils::downCast<ScanBindData>(bind_data);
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

std::unique_ptr<duckdb::NodeStatistics> ScanCardinality(
  duckdb::ClientContext& context, const duckdb::FunctionData* bind_data) {
  if (!bind_data) {
    return nullptr;
  }
  return irs::utils::downCast<ScanBindData>(*bind_data).Cardinality(context);
}

duckdb::virtual_column_map_t ScanGetVirtualColumns(
  duckdb::ClientContext&, duckdb::optional_ptr<duckdb::FunctionData> bind) {
  return ScanVirtualColumns(irs::utils::downCast<ScanBindData>(*bind));
}

void ScanSerialize(duckdb::Serializer& serializer,
                   const duckdb::optional_ptr<duckdb::FunctionData> bind_data,
                   const duckdb::BoundTableFunction&) {
  const auto& bind = irs::utils::downCast<ScanBindData>(*bind_data);
  if (bind.HasPushdowns() || bind.relation.directory) {
    throw duckdb::NotImplementedException(
      "iresearch_scan serialization of this scan not implemented");
  }
  serializer.WriteProperty(100, "oid", bind.relation.scanned);
  serializer.WriteList(
    101, "pushed", bind.columns.pushed.size(),
    [&](auto& list, duckdb::idx_t i) {
      const auto& output = bind.columns.pushed[i].output;
      list.WriteObject([&](auto& object) {
        object.WriteProperty(
          100, "output", std::string{magic_enum::enum_name(output.Output())});
        object.WriteProperty(101, "skip", output.Args().skip);
        object.WriteProperty(102, "take", output.Args().take);
      });
    });
}

}  // namespace

duckdb::virtual_column_map_t ScanVirtualColumns(const ScanBindData& bind) {
  duckdb::virtual_column_map_t result;
  if (bind.relation.OnTable()) {
    result = TableVirtualColumns();
  } else {
    result.insert(
      {duckdb::MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX,
       duckdb::TableColumn("file_index", duckdb::LogicalType::UBIGINT)});
    result.insert(
      {kColumnIdentifierPkRowNumber,
       duckdb::TableColumn("row_number", duckdb::LogicalType::BIGINT)});
    if (auto type = GeneratedPkTypeOf(bind)) {
      result.insert({kColumnIdentifierGeneratedPk,
                     duckdb::TableColumn("pk", std::move(*type))});
    }
    result.insert(
      {kColumnIdentifierRowId,
       duckdb::TableColumn("iresearch_pk", duckdb::LogicalType::BIGINT)});
    result.insert(
      {kColumnIdentifierTableOid,
       duckdb::TableColumn("tableoid", duckdb::LogicalType::BIGINT)});
  }
  result.insert(
    {kColumnIdentifierDocAddress, result.at(kColumnIdentifierRowId)});
  if (bind.relation.kind == ScanKind::Table && !bind.HasPushdowns()) {
    result.insert(
      {duckdb::COLUMN_IDENTIFIER_ROW_NUMBER,
       duckdb::TableColumn("row_number", duckdb::LogicalType::BIGINT)});
  }
  result.insert({duckdb::COLUMN_IDENTIFIER_EMPTY,
                 duckdb::TableColumn("", duckdb::LogicalType::BOOLEAN)});
  return result;
}

duckdb::TableFunction CreateIResearchScanFunction() {
  duckdb::TableFunction func{
    "iresearch_scan",        {}, IResearchScanFunction, nullptr,
    IResearchScanInitGlobal,
  };
  func.init_local = IResearchScanInitLocal;
  func.cardinality = ScanCardinality;
  func.get_partition_stats = &IResearchScanPartitionStats;
  func.get_metrics = IResearchScanGetMetrics;
  func.to_string_value = ScanToStringValue;
  func.table_scan_progress = IResearchScanProgress;
  func.get_partition_data = &IResearchGetPartitionData;
  func.get_virtual_columns = ScanGetVirtualColumns;
  func.get_row_id_columns = IResearchGetRowIdColumns;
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
  func.finds_top_n = &IResearchFindsTopN;
  func.consume_top_n = &IResearchConsumeTopN;
  func.supports_pushdown_extract = &IResearchSupportsPushdownExtract;
  func.supports_pushdown_filter = &IResearchSupportsPushdownFilter;
  func.statistics_extended = &IResearchScanStatistics;
  func.serialize = ScanSerialize;
  func.stability = duckdb::FunctionStability::CONSISTENT_WITHIN_QUERY;
  func.projection_pushdown = true;
  func.filter_pushdown = true;
  func.filter_prune = true;
  func.sampling_pushdown = true;
  func.multi_column_filter_pushdown = true;
  func.ordered_filter_pushdown = true;
  func.order_preservation_type = duckdb::OrderPreservationType::NO_ORDER;
  return func;
}

void RegisterIResearchScanFunction(duckdb::BuiltinFunctions& loader) {
  loader.AddFunction(CreateIResearchScanFunction());
}

}  // namespace sdb::connector
