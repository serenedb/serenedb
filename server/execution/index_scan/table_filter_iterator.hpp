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

#pragma once

#include <absl/algorithm/container.h>

#include <array>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include "iresearch/formats/column/filter/adaptive_filter.hpp"
#include "iresearch/formats/column/filter/zonemap_checker.hpp"
#include "iresearch/formats/column/output.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/column_extract.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/bitset/doubtful.hpp"
#include "iresearch/search/bitset/lazy.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/plan/table_filter.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/meta/empty.hpp"
#include "iresearch/vector/cache.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/planner/filter/compile_zonemap.hpp"
#include "server/planner/filter/expression_filter.hpp"
#include "server/planner/filter/state.hpp"
#include "server/planner/filter/table_filter.hpp"

namespace duckdb {

class ClientContext;

}  // namespace duckdb
namespace irs {

class ColFilterLeaf {
 public:
  ColFilterLeaf(const Filter& filter, const SegmentView& segment) noexcept
    : _filter{&filter}, _segment{&segment} {}

  bool Contains(doc_id_t doc);

 private:
  void Prepare();

  const Filter* _filter;
  const SegmentView* _segment;
  QueryBuilder::ptr _query;
  std::unique_ptr<detail::LazyBitset> _set;
};

struct ScanFilter {
  static std::optional<ScanFilter> Of(const duckdb::Expression& expr);

  bool TestsEmptiness() const noexcept {
    return input.Output() == ColumnOutput::NonZeroLength;
  }

  ScanColumn input;
  std::unique_ptr<duckdb::TableFilter> filter;
  bool keeps_empty = false;
};

struct ColFilterSpec {
  irs::field_id field;
  const duckdb::TableFilter* filter;
  // Filter on the computed score column (applied on the score vector after
  // scoring) rather than a `.col` field.
  bool is_score = false;
  // Per-filter invariants, computed once at pushdown (walking the filter
  // expression per segment would repeat identical work):
  // a dynamic filter's bound tightens while the scan runs -- its zonemap
  // verdict is re-evaluated per window instead of cached.
  bool is_dynamic = false;
  bool optional = false;
  // Bare IS [NOT] NULL: evaluated on the validity child alone where the block
  // codec keeps validity separate (see ColumnReader::GatherFilter).
  irs::NullCheckKind null_check = irs::NullCheckKind::None;
  duckdb::GeometryAxes axes;
  // Opaque per-row predicate: no statistics, evaluated on the gathered
  // survivors only (the children-backed path of FilterWindow).
  bool row_gather = false;
  // IS NOT NULL replacement used when the segment's statistics classify the
  // filter TRUE_OR_NULL; owned by the scan state.
  const duckdb::TableFilter* not_null = nullptr;
  const irs::ExtractPath* extract_path = nullptr;
  // The type the filter reads the column with, or the field at the path. The
  // type in a segment can hold names of an enum that have changed since.
  const duckdb::LogicalType* type = nullptr;
  std::span<const irs::field_id> row_fields;
  std::span<const duckdb::LogicalType> row_types;
  std::span<const std::shared_ptr<const Filter>> row_leaves;
  const duckdb::BaseStatistics* stats = nullptr;
  const irs::ScanFilter* split = nullptr;
  const Filter* source = nullptr;
  std::span<const DoubtfulDocs> doubtful;
  detail::SegmentFolds* folds = nullptr;
};

enum class NullVerdict : uint8_t {
  Passes,
  Drops,
  Unknown,
};

// Per-worker cache of duckdb filter-evaluation state, keyed by the pushed
// TableFilter (pointer identity -- the pushed filters and their IS NOT NULL
// replacements live for the query). duckdb builds these once per scan
// (ScanFilterInfo::Initialize) and reuses them across row groups; rebuilding
// an ExpressionExecutor per segment is pure waste. The VectorScratch is the
// filter-only decode target: the engines on one worker run sequentially and
// every use goes through Reset(), so one per filter is enough.
class ColFilterStateCache {
 public:
  duckdb::TableFilterState& State(duckdb::ClientContext& context,
                                  const duckdb::TableFilter& filter);
  const duckdb::MultiColumnChecker& MultiChecker(
    const duckdb::ExpressionFilter& filter);
  NullVerdict OnNull(duckdb::ClientContext& context,
                     const duckdb::TableFilter& filter,
                     const duckdb::LogicalType& type);
  irs::ColumnReader::VectorScratch& Scratch(const duckdb::TableFilter& filter,
                                            const duckdb::LogicalType& type);
  duckdb::DataChunk& Chunk(duckdb::ClientContext& context,
                           const duckdb::TableFilter& filter,
                           std::span<const duckdb::LogicalType> types);

 private:
  struct Entry {
    const duckdb::TableFilter* filter = nullptr;
    std::unique_ptr<duckdb::TableFilterState> state;
    std::unique_ptr<duckdb::MultiColumnChecker> multi_checker;
    std::unique_ptr<irs::ColumnReader::VectorScratch> scratch;
    std::unique_ptr<duckdb::DataChunk> chunk;
    std::optional<NullVerdict> on_null;
  };

  Entry& Find(const duckdb::TableFilter& filter);

  std::vector<Entry> _entries;
};

struct ColFilterSplit {
  bool Of(std::span<const ColFilterSpec> specs, duckdb::ClientContext& context,
          ColFilterStateCache& states);

  std::vector<ColFilterSpec> cheap;
  std::vector<ColFilterSpec> checks;
};

// One segment's bound `.col` filters plus the per-block filter chain shared
// by the filter engines (HitBatcher::EmitFiltered, FullScanner::Scan):
// cached zonemap verdict ->
// codec GatherFilter narrowing -> Slice/Reference (or deferred dense gather)
// of the projected filter columns.
class ColFilterChain {
 public:
  struct Col {
    const irs::ColumnReader* reader = nullptr;
    irs::field_id field = 0;
    const duckdb::TableFilter* filter = nullptr;
    const duckdb::ExpressionFilter* expr = nullptr;
    // Projected slots this filter column also outputs to (a column can be
    // projected more than once): the codec decode doubles as the
    // materialization of the first slot (Sliced), the rest Reference it
    // zero-copy. Empty => filter-only: decodes into `scratch` purely to
    // evaluate the predicate.
    std::vector<duckdb::idx_t> output_slots;
    std::vector<duckdb::idx_t> constant_slots;
    const irs::ScanFilter* split = nullptr;
    irs::ScanColumn column;
    std::optional<irs::ScanColumn> projected;
    const duckdb::TableFilter* column_filter = nullptr;
    duckdb::TableFilterState* column_state = nullptr;
    // Window-local: the zonemap said ALWAYS_TRUE, so the filter pass skipped
    // this column and the final survivors gather it densely instead.
    bool deferred = false;
    // A dynamic filter's bound tightens while the scan runs; its verdict is
    // re-evaluated per window instead of cached (duckdb's segment_checked).
    bool is_dynamic = false;
    // Bare IS [NOT] NULL on a filter-only column: GatherFilter answers it
    // from the validity child alone where the block codec keeps validity
    // separate (a projected column decodes anyway, so it filters as usual).
    irs::NullCheckKind null_check = irs::NullCheckKind::None;
    bool list_like = false;
    bool nested = false;
    bool shapes = false;
    bool gathers = false;
    // A row-gather column may end before the segment does: a row past its
    // end holds no value and fails the filter.
    bool row_gather = false;
    duckdb::FilterPropagateResult verdict =
      duckdb::FilterPropagateResult::NO_PRUNING_POSSIBLE;
    // Per-zone zonemap verdict, computed once per zone: windows ascend, so
    // the cache is re-filled exactly when the anchor leaves `checked`.
    irs::ColumnReader::Zone checked;
    // Owned by the worker's ColFilterStateCache, reused across segments.
    duckdb::TableFilterState* state = nullptr;
    irs::ColumnReader::ScanState scan;
    // Codec Scan/Filter may morph the vector (e.g. dict_fsst emits a
    // DICTIONARY view over codec-owned buffers), so every use goes through
    // VectorScratch::Reset() -- never reuse it dirty. Cache-owned.
    irs::ColumnReader::VectorScratch* scratch = nullptr;
    std::unique_ptr<irs::ColumnReader::PointReader> point;
    std::unique_ptr<irs::ColumnReader::VectorScratch> point_scratch;
    duckdb::FilterExecutor* point_filter = nullptr;
    uint32_t point_heap_fetches = 0;
    bool point_heap = false;
    const irs::ExtractPath* extract_path = nullptr;
    const duckdb::LogicalType* type = nullptr;
    std::unique_ptr<irs::ExtractBinding> extract;
    std::unique_ptr<duckdb::BaseStatistics> field_stats;
    duckdb::SelectionVector gathered;
    duckdb::idx_t gathered_count = 0;
    const Filter* source = nullptr;
    std::span<const DoubtfulDocs> found;
    detail::SegmentFolds* folds = nullptr;
    std::optional<detail::DoubtfulRows> doubtful;
    std::vector<doc_id_t> failed_ahead;
    uint64_t ahead_from = 0;
    uint64_t ahead_to = 0;
    duckdb::idx_t ahead_count = 0;
  };

  bool Empty() const noexcept { return _cols.empty() && _rows.empty(); }
  irs::SharedColumns& Shared() noexcept { return _shared; }
  std::span<Col> Cols() noexcept { return {_cols.data(), _cols.size()}; }
  void Clear() noexcept {
    _cols.clear();
    _rows.clear();
    _shared.Clear();
  }
  // The column whose blocks bound a window; null when only row-gather
  // columns are bound, which hold no rows past their last value.
  const irs::ColumnReader* WindowColumn() const noexcept;

  // Binds the non-score specs against this segment's columnstore (score specs
  // are the caller's -- they filter the computed score vector, not `.col`).
  // A single-column spec's column must exist: the per-segment classification
  // resolves absent columns (all NULL there) before anything reaches a chain;
  // a multi-column spec reads a column the segment lacks as NULL. Filter
  // states and scratches come from the worker's `states` cache.
  void Bind(const irs::SegmentView& segment, irs::ReadContext& ctx,
            std::span<const ColFilterSpec> specs,
            duckdb::ClientContext& context, ColFilterStateCache& states);
  bool AttachOutputSlot(irs::field_id field, duckdb::idx_t slot,
                        const irs::ScanColumn& output);
  bool AttachField(const ColumnstoreProjection& projection);
  // Allocates the private scratches of filter-only columns; call once after
  // every AttachOutputSlot.
  void FinishBind();

  // The filter chain over one block window [anchor, anchor+span): narrows
  // sel[0..survivors) in place and returns the new survivor count. The span is
  // what gets decoded, so it -- and not just the survivor count -- is what a
  // caller must keep to one vector. Projected
  // filter columns decode into their `output` slot (the
  // caller Slices via FinishOutputs); null when nothing is projected. A
  // window that crosses a block boundary falls back to per-row evaluation
  // (the cached block verdict cannot cover it).
  duckdb::idx_t FilterWindow(uint64_t anchor, duckdb::idx_t span,
                             duckdb::SelectionVector& sel,
                             duckdb::idx_t survivors,
                             duckdb::DataChunk* output);
  // Slice each projected filter column down to
  // the final survivors -- zero-copy dictionary view, like RowGroup::Scan's
  // Slice -- and Reference it into any further slots; a window-deferred
  // column (zonemap ALWAYS_TRUE) was not decoded by the filter pass and
  // gathers the survivors densely instead.
  void FinishOutputs(uint64_t anchor, duckdb::idx_t span,
                     const duckdb::SelectionVector& sel,
                     duckdb::idx_t survivors, duckdb::DataChunk& output);

  // Puts every bound column's scan back at the first row. The scans only move
  // forward, so a caller that walks one segment more than once -- a pass per
  // dictionary term -- rewinds between passes.
  void Rewind(irs::ReadContext& ctx);

  // Zonemap skip: when some filter's block verdict at `row` is a definite
  // FALSE, no row before that block's end can survive -- returns the furthest
  // such end so the caller can jump the scan there (duckdb
  // CheckZonemapSegments) instead of emitting and dropping window by window.
  // 0 = no skip. Shares the per-filter verdict cache with FilterWindow.
  uint64_t DeadUntil(uint64_t row);

  // Compacts docs[0..n) (and scores[0..n) when non-null, ascending) in place
  // to the rows passing every bound filter, block by block: groups the docs
  // that fall in one columnstore block (zonemap and the codec filter both work
  // per block), narrows with FilterWindow and maps the survivors back.
  // Returns the survivor count.
  duckdb::idx_t FilterDocs(irs::doc_id_t* docs, irs::score_t* scores,
                           duckdb::idx_t n);

  detail::PointRead PointReads() const noexcept { return _point_reads; }

  uint64_t CertainRows() const noexcept { return _certain_rows; }

  bool PicksRows() const noexcept { return Empty() || _picks_rows; }
  bool ReadsFields() const noexcept {
    return absl::c_any_of(
      _cols, [](const Col& c) { return static_cast<bool>(c.extract); });
  }
  duckdb::idx_t PickRows(irs::doc_id_t* docs, irs::score_t* scores,
                         duckdb::idx_t n);

  bool AdmitRow(uint64_t row);

  // The same over a set whose bit zero stands for document `base`; returns how
  // many survived. The selection is built from the set bits instead of from a
  // run of documents -- `FilterWindow` wants offsets either way.
  duckdb::idx_t FilterMask(irs::doc_id_t base, const uint64_t* in,
                           uint64_t* out, duckdb::idx_t words);

  // The same when only the answer is wanted: the survivors are not written
  // back and every word walked is left zeroed, so a whole segment's set is
  // counted and cleared in one pass.
  duckdb::idx_t CountMask(irs::doc_id_t base, uint64_t* mask,
                          duckdb::idx_t words);
  duckdb::idx_t CountWaiting();

  // The computed-score filter over a window. Unlike the run form it compacts
  // nothing -- a window's scores are indexed by offset, so the bit is the only
  // thing that moves.
  static duckdb::idx_t FilterMaskScores(duckdb::TableFilterState& state,
                                        const uint64_t* in, uint64_t* out,
                                        const irs::score_t* scores,
                                        duckdb::idx_t words);

  // Applies the computed-score filter on scores[0..n), compacting docs/scores
  // in place (survivor indices ascend, so writes never clobber unread input);
  // returns the survivor count.
  static duckdb::idx_t FilterDocsScores(duckdb::TableFilterState& state,
                                        irs::doc_id_t* docs,
                                        irs::score_t* scores, duckdb::idx_t n,
                                        bool missing_scores = false);
  // sel[0..survivors) hold the window's surviving span offsets (ascending):
  // compacts docs (and scores when non-null) so entry w corresponds to
  // anchor + sel[w]. In-place friendly: the write cursor never passes the
  // read cursor.
  static void CompactByOffsets(const duckdb::SelectionVector& sel,
                               duckdb::idx_t count, duckdb::idx_t survivors,
                               uint64_t anchor, const irs::doc_id_t* docs_in,
                               const irs::score_t* scores_in,
                               irs::doc_id_t* docs_out,
                               irs::score_t* scores_out);

 private:
  static constexpr duckdb::idx_t kVectorWords = STANDARD_VECTOR_SIZE / 64;
  static constexpr duckdb::idx_t kMostWindows = 16;

  duckdb::ClientContext* _context = nullptr;
  ColFilterStateCache* _states = nullptr;
  const irs::SegmentReader* _col_reader = nullptr;
  // The one walk behind `FilterMask` and `CountMask`: `Keep` writes the
  // survivors to `out`, otherwise the words are left zeroed.
  template<bool Keep>
  duckdb::idx_t WalkMask(
    uint32_t base, std::conditional_t<Keep, const uint64_t*, uint64_t*> mask,
    duckdb::idx_t words, utils::Need<Keep, uint64_t*> out);

  template<bool Keep>
  duckdb::idx_t DenseMask(
    irs::doc_id_t base,
    std::conditional_t<Keep, const uint64_t*, uint64_t*> mask,
    duckdb::idx_t words, utils::Need<Keep, uint64_t*> out);

  struct Row {
    duckdb::ExpressionExecutor* evaluator = nullptr;
    duckdb::DataChunk* chunk = nullptr;
    std::vector<const irs::ColumnReader*> readers;
    std::vector<irs::ColumnReader::ScanState> scans;
    std::vector<std::unique_ptr<irs::ColumnReader::PointReader>> points;
    std::vector<ColFilterLeaf> leaves;
    irs::ScanColumn column;
  };

  static void CheckZone(Col& f, uint64_t row);
  irs::ColumnReader::PointReader& PointsOf(Col& f);

  duckdb::idx_t RowsToPick(const irs::doc_id_t* docs,
                           duckdb::idx_t n) const noexcept;
  bool PicksWindow(duckdb::idx_t rows, duckdb::idx_t words) const noexcept;
  duckdb::idx_t CountLater(uint32_t base, const uint64_t* mask,
                           duckdb::idx_t words);
  duckdb::idx_t NarrowMask(uint32_t base, const uint64_t* in,
                           duckdb::idx_t words, uint64_t* out);
  duckdb::idx_t FilterRowsAt(Row& row, std::span<const irs::doc_id_t> docs);

  template<typename CountRows>
  const uint64_t* DoubtfulAmong(Col& f, irs::doc_id_t begin, irs::doc_id_t end,
                                CountRows&& rows_to_check);
  const uint64_t* DoubtfulWords(irs::doc_id_t base, const uint64_t* mask,
                                duckdb::idx_t words);
  template<bool Gathered, typename RowAt, typename Check>
  duckdb::idx_t CheckDoubtful(const uint64_t* doubtful, duckdb::idx_t count,
                              const RowAt& row_at, Check&& check);
  bool IsCheckedAhead(Col& f, const uint64_t* doubtful, uint64_t anchor,
                      duckdb::idx_t span, const duckdb::SelectionVector& sel,
                      duckdb::idx_t survivors);
  duckdb::idx_t DropFailedAhead(const Col& f, uint64_t anchor,
                                duckdb::idx_t span,
                                const duckdb::SelectionVector& sel,
                                duckdb::idx_t survivors);
  duckdb::Vector& ValuesToCheck(Col& f, uint64_t anchor, duckdb::idx_t span,
                                const duckdb::SelectionVector& rows,
                                duckdb::idx_t count);
  duckdb::idx_t ApplyToDoubtful(Col& f, const uint64_t* doubtful,
                                uint64_t anchor, duckdb::idx_t span,
                                duckdb::SelectionVector& sel,
                                duckdb::idx_t survivors,
                                duckdb::DataChunk* output);

  void OrderFilters();
  duckdb::idx_t Apply(Col& f, uint64_t anchor, duckdb::idx_t span,
                      duckdb::SelectionVector& sel, duckdb::idx_t survivors,
                      duckdb::DataChunk* output);
  duckdb::idx_t ApplyAgain(Col& f, duckdb::idx_t span,
                           duckdb::SelectionVector& sel,
                           duckdb::idx_t survivors, duckdb::DataChunk* output);
  duckdb::idx_t EvaluateRow(Row& row, duckdb::idx_t count, const auto& doc_of);
  duckdb::idx_t FilterRows(uint64_t anchor, duckdb::idx_t span,
                           duckdb::SelectionVector& sel,
                           duckdb::idx_t survivors);
  detail::PointRead ClassifyPointReads() const noexcept;

  const ExtractPath _whole;
  SharedColumns _shared;
  std::vector<Col> _cols;
  std::vector<Row> _rows;
  duckdb::FilterExecutor* _dense = nullptr;
  irs::doc_id_t _docs_count = 0;
  detail::PointRead _point_reads = detail::PointRead::None;
  bool _picks_rows = false;
  uint64_t _certain_rows = 0;
  ScratchVector<doc_id_t> _waiting;
  duckdb::idx_t _waiting_count = 0;
  duckdb::SelectionVector _doubtful{STANDARD_VECTOR_SIZE};
  duckdb::SelectionVector _checked{STANDARD_VECTOR_SIZE};
  duckdb::idx_t _point_density = ColumnReader::kPointDensity;
  duckdb::SelectionVector _row_sel{STANDARD_VECTOR_SIZE};
  // FilterDocs' block-run selection. FilterSelection repoints `_sel` to a
  // buffer sized to the entering survivor count, so every block rebinds it to
  // the full-capacity `_sel_data` store before refilling.
  std::shared_ptr<duckdb::SelectionData> _sel_data;
  duckdb::SelectionVector _sel;
  std::vector<uint32_t> _order;
  duckdb::idx_t _movable = 0;
  // Adaptive execution order over `_cols` (duckdb ScanFilterInfo): cheaper /
  // more selective filters drift to the front by measured runtime. Kept
  // across segments while the filter count is stable.
  std::unique_ptr<duckdb::AdaptiveFilter> _adaptive;
};

// Whole-segment classification of a scan's pushed `.col` filters (see
// ClassifySegmentColFilters): `segment_dead` when a filter is ALWAYS_FALSE
// against the segment's whole-file statistics; `active` holds the specs that
// still need work.
struct ColFilterClassification {
  bool segment_dead = false;
  std::vector<ColFilterSpec> active;
};

const ColumnReader* FilteredColumn(const ColumnReader& column,
                                   const ColFilterSpec& spec);

}  // namespace irs
