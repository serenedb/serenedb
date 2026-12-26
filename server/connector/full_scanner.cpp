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

#include "connector/full_scanner.h"

#include <absl/algorithm/container.h>

#include <cstring>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/formats/column/covering_blocks.hpp>
#include <iresearch/index/docs_mask/docs_mask.hpp>
#include <iresearch/planner/filter/expression_filter.hpp>
#include <iresearch/planner/filter/table_filter_functions.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <limits>

namespace sdb::connector {
namespace {

constexpr size_t kNotLoaded = std::numeric_limits<size_t>::max();

}  // namespace

FullScanner::FullScanner(
  const irs::SegmentView& segment,
  std::span<const irs::ColumnstoreProjection> projections,
  std::span<const irs::ColFilterSpec> filters,
  std::span<const MultiColumnCheck> multi, duckdb::ClientContext* context,
  irs::ColFilterStateCache& states, bool share_payloads, double read_share,
  const irs::SummaryScope* scope, irs::SummaryCounts* counts)
  : _ctx{std::make_shared<irs::ReadContext>(segment.Base().Reader())},
    _context{context} {
  _sel_data = std::make_shared<duckdb::SelectionData>(STANDARD_VECTOR_SIZE);
  _sel.Initialize(_sel_data);
  _multi.reserve(multi.size());
  for (const auto& check : multi) {
    auto& filter = _multi.emplace_back(MultiFilter{
      .filter = check.filter,
      .readers = check.readers,
      .windows = std::vector<irs::BlockWindow>(check.readers.size()),
      .loaded = std::vector<size_t>(check.readers.size(), kNotLoaded),
    });
    filter.stats.reserve(check.readers.size());
    for (const auto* reader : check.readers) {
      filter.stats.push_back(
        duckdb::BaseStatistics::CreateEmpty(reader->Type()));
    }
  }

  // `.col` filters (the score is computed, not stored -- never a bulk filter).
  _filters.Bind(segment, *_ctx, filters, *context, states);

  const auto holds_statistics = [&](const irs::ColumnReader* column,
                                    const duckdb::LogicalType& type) {
    return column && !column->InMemory() &&
           irs::HoldsStatistics(*column, type, segment.Docs());
  };
  if (scope && !scope->answers.empty() &&
      absl::c_all_of(scope->keys, [&](const auto& key) {
        return holds_statistics(segment.Column(key.field), key.type);
      })) {
    _keys.emplace(segment, *scope, *_ctx, *context);
    _summaries.reserve(projections.size());
  }
  _bound.reserve(projections.size());
  for (const auto& projection : projections) {
    const auto* column_reader =
      segment.Column(static_cast<irs::field_id>(projection.column_id));
    if (!column_reader) {
      _absent.push_back(projection.output_slot);
      continue;
    }
    irs::BlockSummary* summary = nullptr;
    if (_keys && projection.answer != irs::Answer::None &&
        holds_statistics(column_reader, projection.type)) {
      summary =
        &_summaries.emplace_back(segment, *column_reader, projection.output,
                                 projection.answer, _filters, *_keys, counts);
    }
    // A projected column that is also a filter column materializes as part of
    // its filter step (decode once into this slot, then Slice) -- record the
    // slot on the filter and don't scan it again below.
    if (!projection.IsExtract() &&
        _filters.AttachOutputSlot(
          static_cast<irs::field_id>(projection.column_id),
          projection.output_slot, projection.output, summary)) {
      continue;
    }
    auto& b = _bound.emplace_back();
    b.reader = column_reader;
    b.output_slot = projection.output_slot;
    if (projection.IsExtract()) {
      b.extract = std::make_unique<irs::ExtractBinding>();
      b.extract->Bind(*column_reader, *_ctx, projection.extract_path,
                      projection.extract_scan_type, context);
      continue;
    }
    const auto type_id = column_reader->Type().id();
    b.is_list_like = type_id == duckdb::LogicalTypeId::LIST ||
                     type_id == duckdb::LogicalTypeId::MAP;
    b.state = std::make_unique<irs::ColumnReader::ScanState>(
      share_payloads ? column_reader->InitScan(_ctx)
                     : column_reader->InitScan(*_ctx));
    b.state->column = projection.output;
    b.state->read_share = read_share;
    b.choice = summary;
  }

  _filters.FinishBind();
}

void FullScanner::BeginUnit(uint64_t begin, uint64_t end) {
  if (_summaries.empty() || begin == end) {
    return;
  }
  const bool choose = _keys->HoldsProofs(begin, end);
  for (auto& summary : _summaries) {
    summary.BeginUnit(begin, end);
  }
  _filters.UseChoices(choose);
  for (auto& b : _bound) {
    if (b.choice) {
      b.state->choice = choose ? b.choice : nullptr;
    }
  }
}

duckdb::idx_t FullScanner::Filter(uint64_t start_row, duckdb::idx_t count,
                                  duckdb::DataChunk& output,
                                  const duckdb::SelectionVector* live,
                                  duckdb::idx_t live_count) {
  _selection = nullptr;
  if (count == 0) {
    return 0;
  }
  _scanned_end = std::max<uint64_t>(_scanned_end, start_row + count);
  SDB_IF_FAILURE("SearchIncludeFetchFault") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }

  if (live != nullptr) {
    if (live_count == 0) {
      return 0;
    }
    if (live_count == count) {
      live = nullptr;
    }
  }
  if (_filters.Empty()) {
    _selection = live;
    return live != nullptr ? live_count : count;
  }

  duckdb::idx_t survivors = live != nullptr ? live_count : count;
  _sel.Initialize(_sel_data);
  if (live != nullptr) {
    std::memcpy(_sel.data(), live->data(), survivors * sizeof(duckdb::sel_t));
  }
  survivors = _filters.FilterWindow(start_row, count, _sel, survivors, &output);
  if (survivors == 0) {
    return 0;
  }
  _filters.FinishOutputs(start_row, count, _sel, survivors, output);
  _selection = survivors == count ? nullptr : &_sel;
  return survivors;
}

void FullScanner::Project(uint64_t start_row, duckdb::idx_t count,
                          duckdb::idx_t survivors, duckdb::DataChunk& output) {
  SDB_ASSERT(survivors != 0);
  if (_selection == nullptr) {
    SDB_ASSERT(survivors == count);
    for (auto& b : _bound) {
      auto& out = output.data[b.output_slot];
      if (b.extract) {
        b.extract->MaterializeContiguous(start_row, count, out);
        continue;
      }
      if (b.is_list_like) {
        duckdb::ListVector::SetListSize(out, 0);
      }
      const auto cursor = b.reader->GatherCursor(*b.state);
      if (cursor != start_row) {
        SDB_ASSERT(cursor <= start_row);
        b.reader->Skip(*b.state, start_row - cursor);
      }
      SDB_ASSERT(
        duckdb::FlatVector::Validity(out).CheckAllValid(count, 0),
        "columnstore Scan requires an all-valid target; validity codec "
        "AND-combines into out_vec");
      b.reader->Scan(*b.state, out, count);
    }
    FillAbsent(output);
    return;
  }
  for (auto& b : _bound) {
    auto& out = output.data[b.output_slot];
    if (b.extract) {
      if (survivors == count) {
        b.extract->MaterializeContiguous(start_row, count, out);
      } else {
        b.extract->MaterializeSelected(start_row, *_selection, survivors, out);
      }
      continue;
    }
    if (b.is_list_like) {
      duckdb::ListVector::SetListSize(out, 0);
    }
    b.reader->GatherDense(*b.state, start_row, *_selection, survivors, count,
                          out);
  }
  FillAbsent(output);
}

uint64_t FullScanner::MultiDeadUntil(uint64_t row) {
  uint64_t dead_end = 0;
  for (auto& multi : _multi) {
    if (multi.live_begin <= row && row < multi.live_end) {
      continue;
    }
    auto end = std::numeric_limits<uint64_t>::max();
    const bool covered =
      absl::c_all_of(multi.readers, [&](const irs::ColumnReader* reader) {
        return row < reader->RowCount();
      });
    if (!covered) {
      continue;
    }
    for (size_t i = 0; i != multi.readers.size(); ++i) {
      const auto* reader = multi.readers[i];
      auto& window = multi.windows[i];
      window = reader->Locate(row, window);
      end = std::min<uint64_t>(end, window.end);
      if (multi.loaded[i] != window.block) {
        multi.stats[i].Copy(reader->DataBlocks()[window.block].statistics);
        multi.loaded[i] = window.block;
      }
    }
    if (irs::ZoneDead(duckdb::ExpressionFilter::CheckExpressionStatistics(
          *_context, *multi.filter->expr, multi.stats))) {
      dead_end = std::max(dead_end, end);
    } else {
      multi.live_begin = row;
      multi.live_end = end;
    }
  }
  return dead_end;
}

void FullScanner::FillAbsent(duckdb::DataChunk& output) const {
  for (const auto slot : _absent) {
    auto& out = output.data[slot];
    out.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    duckdb::ConstantVector::SetNull(out, true);
  }
}

duckdb::idx_t FullScanner::Scan(uint64_t start_row, duckdb::idx_t count,
                                duckdb::DataChunk& output,
                                const duckdb::SelectionVector* live,
                                duckdb::idx_t live_count) {
  const auto survivors = Filter(start_row, count, output, live, live_count);
  if (survivors != 0) {
    Project(start_row, count, survivors, output);
  }
  return survivors;
}

void ScanLiveRows(duckdb::ClientContext& context,
                  const irs::SegmentView& segment, uint64_t begin, uint64_t end,
                  std::span<const irs::ColumnstoreProjection> projections,
                  irs::ColFilterStateCache& filter_states,
                  duckdb::SelectionVector& live, duckdb::DataChunk& chunk,
                  absl::FunctionRef<bool(duckdb::DataChunk&, uint64_t,
                                         std::span<const duckdb::sel_t>)>
                    visit) {
  SDB_ASSERT(begin <= end && end <= segment.Docs());
  FullScanner scanner{segment,  projections,   {},   {},
                      &context, filter_states, false};
  const bool has_mask = static_cast<bool>(segment.Deleted());
  auto mask = irs::MakeGenericDocsMask(segment.Deleted());
  for (uint64_t row = begin; row < end; row += STANDARD_VECTOR_SIZE) {
    const auto take = std::min<uint64_t>(STANDARD_VECTOR_SIZE, end - row);
    chunk.Reset();
    const auto produced = scanner.Scan(row, take, chunk);
    SDB_ASSERT(produced == take, "unfiltered scan produced fewer rows");
    chunk.SetChildCardinality(produced);
    std::span<const duckdb::sel_t> kept;
    if (has_mask) {
      const duckdb::idx_t keep = mask.FillLive(row, produced, live.data());
      if (keep == 0) {
        continue;
      }
      if (keep != produced) {
        chunk.Slice(live, keep);
        kept = {live.data(), keep};
      }
    }
    if (!visit(chunk, row, kept)) {
      return;
    }
  }
}

}  // namespace sdb::connector
