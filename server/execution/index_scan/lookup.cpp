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

#include <algorithm>

#include "iresearch/formats/column/gather.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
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

bool ReadsOnlyColumns(const ScanGlobalState& g) noexcept {
  const auto& outputs = g.output_projection_ids;
  return g.scan->relation.OnTable() &&
         g.cs_projections.size() ==
           (outputs.empty() ? g.projected_types.size() : outputs.size());
}

struct LookupLocalState final : duckdb::LocalTableFunctionState,
                                FetchLocalState {
  duckdb::DataChunk tmp;
  duckdb::DataChunk fetched;
  std::unique_ptr<duckdb::Vector> pk;
  irs::ordering::SortBuffer<irs::ordering::WordRow> rows;
  std::vector<irs::ScoreDoc> hits;
  std::vector<const irs::ColumnstoreProjection*> columns;
  std::vector<irs::doc_id_t> docs;
  std::vector<duckdb::FileRange> extents;
  duckdb::SelectionVector sel;
};

std::unique_ptr<duckdb::LocalTableFunctionState> LookupInitLocal(
  duckdb::ExecutionContext& context, duckdb::TableFunctionInitInput& input,
  duckdb::GlobalTableFunctionState* global_state) {
  const auto& g = irs::utils::downCast<ScanGlobalState>(*global_state);
  auto state = std::make_unique<LookupLocalState>();
  if (!ReadsOnlyColumns(g)) {
    state->tmp.Initialize(context.client, g.projected_types);
    state->fetched.Initialize(context.client, g.projected_types);
    return state;
  }
  const auto& outputs = input.projection_ids;
  const auto count = outputs.empty() ? g.cs_projections.size() : outputs.size();
  state->columns.reserve(count);
  for (duckdb::idx_t c = 0; c < count; ++c) {
    const auto output = outputs.empty() ? c : outputs[c];
    const auto column = absl::c_lower_bound(
      g.cs_projections, output,
      [](const irs::ColumnstoreProjection& projection, duckdb::idx_t output) {
        return projection.output_slot < output;
      });
    SDB_ASSERT(column != g.cs_projections.end() &&
               column->output_slot == output);
    state->columns.push_back(&*column);
  }
  return state;
}

void PrefetchBlocks(const ScanGlobalState& g, const irs::SegmentReader& reader,
                    std::span<const irs::doc_id_t> docs,
                    std::vector<duckdb::FileRange>& extents) {
  const auto* file = reader.File();
  if (!file) {
    return;
  }
  extents.clear();
  for (const auto& projection : g.cs_projections) {
    const auto* column = reader.Column(projection.column_id);
    if (column && projection.IsExtract()) {
      const auto* leaf = irs::DirectExtractLeaf(
        *column, projection.extract_path, projection.extract_scan_type);
      column = leaf ? leaf : column;
    }
    for (size_t i = 0; column && i < docs.size();) {
      const uint64_t end = column->CollectBlocks(docs[i], docs[i], extents);
      do {
        ++i;
      } while (i < docs.size() && docs[i] < end);
    }
  }
  file->Prefetch(extents);
}

void FetchRows(const irs::ColumnReader& column, irs::ReadContext& ctx,
               const irs::ScanColumn& output,
               std::span<const irs::doc_id_t> docs,
               duckdb::SelectionVector& sel, duckdb::Vector& values,
               duckdb::idx_t at) {
  if (irs::column_internal::ReadsPoints(column, docs.size(),
                                        docs.back() - docs.front() + 1)) {
    irs::ColumnReader::PointReader{ctx, column, output}.FetchRows(docs, values,
                                                                  at);
    return;
  }
  auto state = column.InitScan(ctx);
  state.column = output;
  auto& rows = irs::column_internal::Allocated(sel);
  for (duckdb::idx_t i = 0; i < docs.size();) {
    const uint64_t anchor = docs[i];
    const auto end =
      std::min(anchor + STANDARD_VECTOR_SIZE, column.RowGroupEnd(anchor));
    duckdb::idx_t count = 0;
    for (; i + count < docs.size(); ++count) {
      const uint64_t row = docs[i + count];
      if (row >= end) {
        break;
      }
      rows.set_index(count, row - anchor);
    }
    irs::column_internal::GatherSelected(column, state, anchor, rows, count,
                                         rows.get_index(count - 1) + 1, values,
                                         at + i, false);
    i += count;
  }
}

void FetchColumns(const ScanGlobalState& g, LookupLocalState& l,
                  std::span<const irs::ordering::WordRow> rows,
                  duckdb::DataChunk& output) {
  l.docs.resize(rows.size());
  absl::c_transform(rows, l.docs.begin(),
                    [](const auto& row) { return RowPositionDoc(row.word); });
  const auto visit_segments = [&](duckdb::idx_t at, duckdb::idx_t last,
                                  auto visit) {
    while (at < last) {
      const auto seg = RowPositionIndex(rows[at].word);
      auto end = at + 1;
      while (end < last && RowPositionIndex(rows[end].word) == seg) {
        ++end;
      }
      visit(g.reader[seg], std::span{l.docs}.subspan(at, end - at), at);
      at = end;
    }
  };
  const auto rows_before = [&](size_t column) {
    return irs::math::DivCeil64(rows.size() * column, g.cs_projections.size());
  };
  const size_t first = l.columns.front() - g.cs_projections.data();
  visit_segments(rows_before(first), rows_before(first + l.columns.size()),
                 [&](const auto& segment, auto docs, duckdb::idx_t) {
                   PrefetchBlocks(g, segment.Base().Reader(), docs, l.extents);
                 });
  visit_segments(
    0, rows.size(), [&](const auto& segment, auto docs, duckdb::idx_t at) {
      irs::ReadContext ctx{segment.Base().Reader()};
      for (duckdb::idx_t c = 0; c < l.columns.size(); ++c) {
        const auto& projection = *l.columns[c];
        auto& values = output.data[c];
        const auto* column = segment.Column(projection.column_id);
        if (!column) {
          for (duckdb::idx_t i = 0; i < docs.size(); ++i) {
            duckdb::FlatVector::SetNull(values, at + i, true);
          }
        } else if (projection.IsExtract()) {
          irs::ExtractBinding extract;
          extract.Bind(*column, ctx, projection.extract_path,
                       projection.extract_scan_type, g.client_context);
          extract.MaterializeRows({docs}, values, at, false);
        } else {
          FetchRows(*column, ctx, projection.output, docs, l.sel, values, at);
        }
      }
    });
}

duckdb::OperatorResultType LookupFunction(duckdb::ExecutionContext& context,
                                          duckdb::TableFunctionInput& data,
                                          duckdb::DataChunk& input,
                                          duckdb::DataChunk& output) {
  auto& g = irs::utils::downCast<ScanGlobalState>(*data.global_state);
  auto& l = irs::utils::downCast<LookupLocalState>(*data.local_state);
  const auto count = input.size();
  const auto addresses = input.data[0].Values<int64_t>();
  auto* const rows = l.rows.Start(count);
  for (duckdb::idx_t r = 0; r < count; ++r) {
    rows[r] = {.word = static_cast<uint64_t>(addresses[r].GetValue()),
               .row = r};
  }
  const auto order = l.rows.Sort(count, irs::ordering::kByWord);
  if (ReadsOnlyColumns(g)) {
    FetchColumns(g, l, order, output);
    absl::c_transform(order, data.pk_survivors.begin(),
                      [](const auto& row) { return row.row; });
    output.SetChildCardinality(count);
    return duckdb::OperatorResultType::NEED_MORE_INPUT;
  }
  l.hits.resize(count);
  for (duckdb::idx_t r = 0; r < count; ++r) {
    l.hits[r] = {.doc = RowPositionDoc(order[r].word),
                 .segment_idx = RowPositionIndex(order[r].word)};
  }
  if (g.remote) {
    PrefetchColumns(g, l, l.hits, FetchUnitsOf(g, l.hits));
  }
  l.fetched.Reset();
  duckdb::idx_t appended = 0;
  std::span<const irs::ScoreDoc> hits = l.hits;
  while (!hits.empty()) {
    const auto seg = hits.front().segment_idx;
    const auto in_segment = static_cast<size_t>(
      absl::c_find_if(hits,
                      [&](const auto& hit) { return hit.segment_idx != seg; }) -
      hits.begin());
    AppendHits(context.client, g, l, l.tmp, seg, hits.first(in_segment), true,
               l.fetched, l.pk, appended);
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
    output.data[c].Reference(l.fetched.data[g.output_projection_ids.empty()
                                              ? c
                                              : g.output_projection_ids[c]]);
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
    irs::utils::downCast<ScanBindData>(*get.bind_data).relation.OnTable() &&
    absl::c_none_of(get.GetColumnIds(), [](const duckdb::ColumnIndex& column) {
      return column.IsVirtualColumn();
    });
  lookup.init_global = LookupInitGlobal;
  lookup.init_local = LookupInitLocal;
  lookup.in_out_function = LookupFunction;
  lookup.to_string_value = IndexLookupToStringValue;
  return lookup;
}

}  // namespace sdb::connector
