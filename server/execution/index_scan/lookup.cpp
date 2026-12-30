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

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/column_id.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/execution/index_scan/function.hpp"
#include "server/execution/index_scan/plan.hpp"
#include "server/execution/index_scan/source/factory.hpp"
#include "server/execution/index_scan/source/index_source.hpp"
#include "server/execution/index_scan/state.hpp"
#include "server/planner/index/view_fast_path.hpp"
#include "server/planner/operator/get.hpp"
#include "server/storage/row_position.hpp"

namespace sdb::connector {
namespace {

std::unique_ptr<duckdb::GlobalTableFunctionState> LookupInitGlobal(
  duckdb::ClientContext& context, duckdb::TableFunctionInitInput& input) {
  const auto& bind = irs::utils::downCast<ScanBindData>(*input.bind_data);
  auto state = std::make_unique<ScanGlobalState>();
  InitScanState(*state, &context, bind, input);
  state->scan = &bind;
  state->view = bind.Read(context);
  state->reader = state->view.version->Segments();
  state->total_segments = state->reader.size();
  state->workers = duckdb::TaskScheduler::QueryThreads(context);
  ClassifyColumnstoreProjections(*state, bind);
  BuildFetchedCopy(*state);
  return state;
}

struct LookupLocalState final : duckdb::LocalTableFunctionState,
                                FetchLocalState {
  std::vector<duckdb::idx_t> outputs;
  std::vector<irs::ColumnstoreProjection> projections;
  size_t projections_before = 0;
  duckdb::DataChunk fetched;
  std::unique_ptr<duckdb::Vector> pk;
  irs::ordering::SortBuffer<irs::ordering::WordRow> rows;
  std::vector<irs::ScoreDoc> hits;
};

std::unique_ptr<duckdb::LocalTableFunctionState> LookupInitLocal(
  duckdb::ExecutionContext&, duckdb::TableFunctionInitInput& input,
  duckdb::GlobalTableFunctionState* global_state) {
  const auto& g = irs::utils::downCast<ScanGlobalState>(*global_state);
  auto state = std::make_unique<LookupLocalState>();
  state->outputs = input.projection_ids;
  std::vector<bool> is_output(g.projected_types.size());
  for (const auto output : state->outputs) {
    is_output[output] = true;
  }
  const auto is_read = [&](const irs::ColumnstoreProjection& projection) {
    return is_output[projection.output_slot];
  };
  absl::c_copy_if(g.cs_projections, std::back_inserter(state->projections),
                  is_read);
  state->projections_before =
    absl::c_find_if(g.cs_projections, is_read) - g.cs_projections.begin();
  state->fetched.InitializeEmpty(g.projected_types);
  return state;
}

std::span<const irs::ScoreDoc> ShareOf(const ScanGlobalState& g,
                                       const LookupLocalState& l) {
  const auto rows_before = [&](size_t projections) {
    return irs::math::DivCeil64(l.hits.size() * projections,
                                std::max<size_t>(g.cs_projections.size(), 1));
  };
  const auto begin = rows_before(l.projections_before);
  const auto end = rows_before(l.projections_before + l.projections.size());
  return std::span{l.hits}.subspan(begin, end - begin);
}

duckdb::OperatorResultType LookupFunction(duckdb::ExecutionContext& context,
                                          duckdb::TableFunctionInput& data,
                                          duckdb::DataChunk& input,
                                          duckdb::DataChunk& output) {
  auto& g = irs::utils::downCast<ScanGlobalState>(*data.global_state);
  auto& l = irs::utils::downCast<LookupLocalState>(*data.local_state);
  SDB_ASSERT(l.outputs.size() == output.ColumnCount());
  const auto count = input.size();
  const auto addresses = input.data[0].Values<int64_t>();
  auto* const rows = l.rows.Start(count);
  for (duckdb::idx_t r = 0; r < count; ++r) {
    rows[r] = {.word = static_cast<uint64_t>(addresses[r].GetValue()),
               .row = r};
  }
  const auto order = l.rows.Sort(count, irs::ordering::kByWord);
  l.hits.resize(count);
  for (duckdb::idx_t r = 0; r < count; ++r) {
    l.hits[r] = {.doc = RowPositionDoc(order[r].word),
                 .segment_idx = RowPositionIndex(order[r].word)};
  }
  PrefetchColumns(g, ShareOf(g, l));
  for (duckdb::idx_t c = 0; c < output.ColumnCount(); ++c) {
    l.fetched.data[l.outputs[c]].Reference(output.data[c]);
  }
  duckdb::idx_t appended = 0;
  std::span<const irs::ScoreDoc> hits = l.hits;
  while (!hits.empty()) {
    const auto seg = hits.front().segment_idx;
    const auto in_segment = static_cast<size_t>(
      absl::c_find_if(hits,
                      [&](const auto& hit) { return hit.segment_idx != seg; }) -
      hits.begin());
    AppendHits(context.client, g, l, seg, hits.first(in_segment), l.projections,
               l.fetched, l.pk, appended);
    appended += in_segment;
    hits = hits.subspan(in_segment);
  }
  auto found = count;
  if (g.needs_lookup) {
    EnsureIndexSource(context.client, g, l);
    found =
      l.index_source->Materialize(context.client, *l.pk, count, l.fetched);
    const auto survivors = l.index_source->Survivors();
    for (duckdb::idx_t r = 0; r < found; ++r) {
      data.pk_survivors[r] = order[survivors[r]].row;
    }
  } else {
    absl::c_transform(order, data.pk_survivors.begin(),
                      [](const auto& row) { return row.row; });
  }
  for (duckdb::idx_t c = 0; c < output.ColumnCount(); ++c) {
    output.data[c].Reference(l.fetched.data[l.outputs[c]]);
  }
  output.SetChildCardinality(found);
  return duckdb::OperatorResultType::NEED_MORE_INPUT;
}

duckdb::InsertionOrderPreservingMap<duckdb::ExplainValue> LookupToStringValue(
  duckdb::TableFunctionToStringInput& input) {
  duckdb::InsertionOrderPreservingMap<duckdb::ExplainValue> result;
  const auto& bind = irs::utils::downCast<ScanBindData>(*input.bind_data);
  if (!bind.lookup.label.empty()) {
    result.insert("Lookup", bind.lookup.label);
  }
  return result;
}

struct SourceLookupLocalState final : duckdb::LocalTableFunctionState {
  std::unique_ptr<irs::IndexSource> source;
};

std::unique_ptr<duckdb::LocalTableFunctionState> SourceLookupInitLocal(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput& input,
  duckdb::GlobalTableFunctionState*) {
  const auto& bind = irs::utils::downCast<ScanBindData>(*input.bind_data);
  auto state = std::make_unique<SourceLookupLocalState>();
  std::vector<duckdb::idx_t> columns;
  std::vector<duckdb::LogicalType> types;
  const auto output_count = input.projection_ids.empty()
                              ? input.column_indexes.size()
                              : input.projection_ids.size();
  columns.reserve(output_count);
  types.reserve(output_count);
  for (duckdb::idx_t c = 0; c < output_count; ++c) {
    const auto& column_index =
      input
        .column_indexes[input.projection_ids.empty() ? c
                                                     : input.projection_ids[c]];
    const auto bind_col = column_index.GetPrimaryIndex();
    columns.push_back(bind_col);
    types.push_back(column_index.HasType() ? column_index.GetScanType()
                                           : bind.columns.types[bind_col]);
  }
  state->source = MakeIndexSource(
    context.client, bind,
    bind.IsViewBacked() ? bind.Read(context.client).manifest : nullptr, columns,
    types);
  return state;
}

duckdb::OperatorResultType SourceLookupFunction(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInput& data,
  duckdb::DataChunk& input, duckdb::DataChunk& output) {
  auto& state = irs::utils::downCast<SourceLookupLocalState>(*data.local_state);
  input.Flatten();
  const auto found = state.source->Materialize(context.client, input.data[0],
                                               input.size(), output);
  absl::c_copy(state.source->Survivors().first(found),
               data.pk_survivors.begin());
  output.SetChildCardinality(found);
  return duckdb::OperatorResultType::NEED_MORE_INPUT;
}

duckdb::TableFunction SourceGetLookupFunction(duckdb::ClientContext&,
                                              const duckdb::LogicalGet&) {
  duckdb::TableFunction lookup;
  lookup.init_local = SourceLookupInitLocal;
  lookup.in_out_function = SourceLookupFunction;
  lookup.to_string_value = LookupToStringValue;
  return lookup;
}

}  // namespace

std::vector<duckdb::column_t> IResearchGetRowIdColumns(
  duckdb::ClientContext&, duckdb::optional_ptr<duckdb::FunctionData>) {
  return {kColumnIdentifierDocAddress};
}

bool IResearchSupportsLookup(duckdb::ClientContext& context,
                             const duckdb::LogicalGet& get,
                             duckdb::TableFunctionLookupInfo& info) {
  const auto& bind = irs::utils::downCast<ScanBindData>(*get.bind_data);
  info.filters_rows = !bind.IsMatchAll();
  info.applies_limit = bind.score.HasTopK();
  if (bind.ts_dict.Active()) {
    return false;
  }
  if (bind.relation.OnTable()) {
    info.row_id_names = {"rowid"};
  }
  const auto by_pk = LooksUpByPk(bind);
  const auto& column_ids = get.GetColumnIds();
  for (duckdb::idx_t i = 0; i < column_ids.size(); ++i) {
    info.from_source[i] = by_pk && IsLookupServed(bind, column_ids[i]);
    info.fetchable[i] =
      info.fetchable[i] &&
      (info.from_source[i] || IsStoreServed(bind, column_ids[i]));
  }
  if (by_pk) {
    info.source_row_id_columns = {kColumnIdentifierGeneratedPk};
    info.source_row_id_names = {
      bind.view ? FormatSourceRowId(*bind.view->fast_path) : "rowid"};
    info.prefer_source_lookup =
      duckdb::Settings::Get<"sdb_lookup_join_source_hop", bool>(context);
  }
  return true;
}

std::unique_ptr<duckdb::LogicalGet> IResearchGetLookupSource(
  duckdb::ClientContext&, const duckdb::LogicalGet& get,
  std::span<const duckdb::ProjectionIndex> columns,
  duckdb::TableIndex table_index) {
  duckdb::TableFunction function{"index_source", {}, nullptr};
  function.get_lookup_function = SourceGetLookupFunction;
  function.projection_pushdown = true;
  auto source = std::make_unique<duckdb::LogicalGet>(
    table_index, duckdb::BoundTableFunction{function}, get.bind_data->Copy(),
    get.returned_types, get.names, duckdb::virtual_column_map_t{});
  for (const auto column : columns) {
    source->GetMutableColumnIds().push_back(get.GetColumnIds()[column]);
  }
  return source;
}

duckdb::TableFunction IResearchGetLookupFunction(
  duckdb::ClientContext&, const duckdb::LogicalGet& get) {
  duckdb::TableFunction lookup;
  lookup.projection_pushdown =
    irs::utils::downCast<ScanBindData>(*get.bind_data).relation.OnTable();
  lookup.init_global = LookupInitGlobal;
  lookup.init_local = LookupInitLocal;
  lookup.in_out_function = LookupFunction;
  lookup.to_string_value = IndexLookupToStringValue;
  return lookup;
}

}  // namespace sdb::connector
