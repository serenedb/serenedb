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

#include "server/execution/index_scan/nearest.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <limits>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/filters/geo.hpp"
#include "iresearch/search/probe/node.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/index_scan/col_filter_verify.hpp"
#include "server/execution/index_scan/state.hpp"

namespace sdb::connector {
namespace {

class ListedDocs final : public irs::docs::Root {
 public:
  explicit ListedDocs(std::span<const irs::doc_id_t> docs) : _docs{docs} {
    SDB_ASSERT(absl::c_is_sorted(_docs));
  }

  uint32_t Run(irs::doc_id_t min, irs::doc_id_t max, irs::doc_id_t* out) final {
    const auto first = std::lower_bound(_docs.begin(), _docs.end(), min);
    const auto last = std::lower_bound(first, _docs.end(), max);
    std::copy(first, last, out);
    return static_cast<uint32_t>(last - first);
  }

 private:
  std::span<const irs::doc_id_t> _docs;
};

class NearestRows {
 public:
  NearestRows(const NearestSpec& spec, std::atomic<double>& shared)
    : _wanted{spec.rows}, _shared{shared}, _keeps_ties{spec.keeps_ties} {}

  bool IsFull() const noexcept { return _least.size() == _wanted; }

  double Farthest() const noexcept {
    const auto known = _shared.load(std::memory_order_relaxed);
    return IsFull() ? std::min(known, _least.front()) : known;
  }

  bool Wants(double distance) const noexcept {
    const auto farthest = Farthest();
    return _keeps_ties ? distance <= farthest : distance < farthest;
  }

  void Add(irs::doc_id_t doc, double distance) {
    if (!Wants(distance)) {
      return;
    }
    _rows.push_back({distance, doc});
    if (!IsFull()) {
      _least.push_back(distance);
      absl::c_push_heap(_least);
    } else if (distance < _least.front()) {
      absl::c_pop_heap(_least);
      _least.back() = distance;
      absl::c_push_heap(_least);
    }
  }

  void Share() const noexcept {
    if (!IsFull()) {
      return;
    }
    const auto own = _least.front();
    auto known = _shared.load(std::memory_order_relaxed);
    while (own < known && !_shared.compare_exchange_weak(
                            known, own, std::memory_order_relaxed)) {
    }
  }

  std::vector<irs::doc_id_t> Docs() const {
    std::vector<irs::doc_id_t> docs;
    const auto farthest = Farthest();
    for (const auto& row : _rows) {
      if (row.distance <= farthest) {
        docs.push_back(row.doc);
      }
    }
    absl::c_sort(docs);
    return docs;
  }

 private:
  struct Row {
    double distance;
    irs::doc_id_t doc;
  };

  uint64_t _wanted;
  std::atomic<double>& _shared;
  bool _keeps_ties;
  std::vector<double> _least;
  std::vector<Row> _rows;
};

constexpr size_t kLeastBatch = 64;

struct Costs {
  static constexpr double kStart = 20000;
  static constexpr double kFetched = 300;
  static constexpr double kLooked = 250;
  static constexpr double kLookedAndFiltered = 1000;
  static constexpr double kFiltered = 10;
  static constexpr double kUnpacked = 5;

  double OfScan(double passing) const noexcept {
    const auto fetched = std::min(kUnpacked / passing, kFetched);
    return (matches * (is_filtered ? kFiltered : 0) +
            docs * passing * (fetched + measured)) /
           threads;
  }

  double OfPicking(double looked) const noexcept {
    return looked * (is_filtered ? kLookedAndFiltered : kLooked);
  }

  double OfSearch(double passing) const noexcept {
    constexpr double kLeast = kLeastBatch;
    return kStart + OfPicking(std::max(rows / passing, kLeast)) +
           std::max(rows, kLeast) * (kFetched + measured);
  }

  double Passing() const noexcept { return matches / docs; }

  bool PrefersScan(double passing) const noexcept {
    return OfSearch(passing) > OfScan(passing);
  }

  double docs;
  double matches;
  double rows;
  double measured;
  double threads;
  bool is_filtered;
};

class NearestSearch {
 public:
  NearestSearch(ScanGlobalState& g, ScanLocalState& l, uint32_t seg,
                const NearestSpec& spec, const irs::QueryBuilder& where,
                const irs::ColumnReader& shapes)
    : _spec{spec},
      _segment{g.reader[seg]},
      _where{where},
      _table{BeginVerify(_verify, _segment, g, l)},
      _shapes{_segment.Base().Reader(), shapes, /*random_access=*/true},
      _executor{*g.client_context, *spec.distance},
      _distances{duckdb::LogicalType::DOUBLE},
      _nearest{spec, g.nearest_bound},
      _batch{std::clamp<size_t>(spec.rows, kLeastBatch, kMostBatch)},
      _costs{.docs = static_cast<double>(_segment.Docs()),
             .matches = static_cast<double>(where.EstimateMatches()),
             .rows = static_cast<double>(spec.rows),
             .measured = spec.cost,
             .threads = g.WorkersOf(seg),
             .is_filtered = _table != nullptr} {
    _chunk.Initialize(*g.client_context, std::span{&spec.stored_type, 1});
  }

  bool IsWorthIt() const noexcept {
    return !_costs.PrefersScan(_costs.Passing());
  }

  std::optional<std::vector<irs::doc_id_t>> Run(const irs::TermReader& reader) {
    const bool points_only = irs::HoldsOnlyPoints(_segment, _spec.stored);
    const auto add = [&](irs::doc_id_t doc) {
      if (points_only || _seen.insert(doc).second) {
        _docs.push_back(doc);
      }
      return true;
    };
    const auto take = [&](const irs::PostingMeta& posting) {
      _looked += posting.docs_count;
      reader.ReadDocs(posting, add);
    };
    irs::CellLists lists{reader};
    std::vector<irs::PostingMeta> marked;
    double marked_docs = 0;
    for (const auto mark : _spec.cells->Marks()) {
      lists.ReadMarked(mark, [&](const irs::PostingMeta& posting, bool) {
        marked.push_back(posting);
        marked_docs += posting.docs_count;
      });
    }
    if (_costs.OfPicking(marked_docs) > _costs.OfScan(_costs.Passing())) {
      return std::nullopt;
    }
    absl::c_for_each(marked, take);
    Measure();
    _looked = 0;
    _passed = 0;
    _gives_up = false;
    const auto region = _spec.cells->Open(points_only);
    const auto wants = [&](double distance) {
      return _nearest.Wants(distance * _spec.unit);
    };
    _spec.cells->WalkOutwards(
      *region, points_only,
      [&](const irs::geo::NumberRange& range) {
        return lists.EstimateRows(range);
      },
      [&](const irs::geo::NumberRange& range) {
        lists.Read(
          {range}, {},
          [&](S2CellId cell) {
            return !_nearest.IsFull() || wants(region->DistanceTo(cell));
          },
          [&](const irs::PostingMeta& posting, bool) { take(posting); });
      },
      [&](double distance) {
        if (_docs.size() >= _batch) {
          Measure();
        }
        return !_gives_up && wants(distance);
      });
    if (_gives_up) {
      return std::nullopt;
    }
    Measure();
    _nearest.Share();
    if (!std::isfinite(_nearest.Farthest())) {
      return std::nullopt;
    }
    return _nearest.Docs();
  }

 private:
  static constexpr size_t kMostBatch = STANDARD_VECTOR_SIZE;

  void Measure() {
    absl::c_sort(_docs);
    if (!_docs.empty()) {
      const auto probe = _where.PlanProbe({}, _docs.size());
      std::erase_if(_docs, [&](irs::doc_id_t doc) {
        return !probe || probe->Probe(doc) != doc;
      });
    }
    auto count = static_cast<uint32_t>(_docs.size());
    if (_table && count != 0) {
      const auto first = _docs.front();
      const auto last = _docs.back();
      if (first <= _narrowed_to) {
        _table->Rewind();
      }
      _narrowed_to = last;
      count = _table->Narrow(_docs.data(), nullptr, count);
    }
    auto docs = std::span<const irs::doc_id_t>{_docs}.first(count);
    while (!docs.empty()) {
      const auto some =
        docs.first(std::min<size_t>(docs.size(), STANDARD_VECTOR_SIZE));
      MeasureSome(some);
      docs = docs.subspan(some.size());
    }
    _docs.clear();
    _passed += count;
    _gives_up = _costs.PrefersScan((_passed + 1) / (_looked + 1));
  }

  void MeasureSome(std::span<const irs::doc_id_t> docs) {
    _chunk.Reset();
    _shapes.FetchRows(docs, _chunk.data[0], 0);
    _chunk.SetChildCardinality(docs.size());
    auto& distances = _distances.Reset();
    _executor.ExecuteExpression(_chunk, distances);
    const auto values = distances.Values<double>();
    for (size_t at = 0; at != docs.size(); ++at) {
      if (const auto distance = values[at]; distance.IsValid()) {
        _nearest.Add(docs[at], distance.GetValueUnsafe());
      }
    }
  }

  const NearestSpec& _spec;
  const irs::SegmentView& _segment;
  const irs::QueryBuilder& _where;
  ColFilterVerify _verify;
  irs::detail::TableFilter* _table;
  irs::ColumnReader::PointReader _shapes;
  duckdb::ExpressionExecutor _executor;
  duckdb::DataChunk _chunk;
  irs::ColumnReader::VectorScratch _distances;
  NearestRows _nearest;
  size_t _batch;
  Costs _costs;
  double _looked = 0;
  double _passed = 0;
  bool _gives_up = false;
  irs::doc_id_t _narrowed_to = irs::doc_limits::kInvalid;
  std::vector<irs::doc_id_t> _docs;
  irs::containers::FlatHashSet<irs::doc_id_t> _seen;
};

void Search(ScanGlobalState& g, ScanLocalState& l, uint32_t seg,
            const irs::QueryBuilder& where, NearestDocs& nearest) {
  const auto& spec = *g.nearest;
  const auto& segment = g.reader[seg];
  const auto* reader = segment.Field(spec.field, spec.dict);
  const auto* shapes = segment.Column(spec.stored);
  if (!reader || !shapes || UsesColumnForms(g, segment) ||
      (spec.cells->ReadsLonLat() &&
       !irs::HoldsOnlyLonLat(segment, spec.stored))) {
    return;
  }
  NearestSearch search{g, l, seg, spec, where, *shapes};
  if (search.IsWorthIt()) {
    nearest.found = search.Run(*reader);
  }
}

}  // namespace

void BeginNearest(ScanGlobalState& g) {
  const auto* spec = g.Bind().search.nearest.get();
  if (!spec) {
    return;
  }
  const auto live = static_cast<double>(g.view.version->LiveDocs());
  const Costs costs{.docs = live,
                    .matches = live,
                    .rows = static_cast<double>(spec->rows),
                    .measured = spec->cost,
                    .threads = 1,
                    .is_filtered = false};
  if (costs.PrefersScan(1)) {
    return;
  }
  g.nearest = spec;
  constexpr uint64_t kSurelyEnough = 16;
  const bool never_scans =
    !g.ClaimedWhere() && g.col_filters.empty() &&
    absl::c_all_of(g.reader, [&](const irs::SegmentView& segment) {
      const auto* reader = segment.Field(spec->field, spec->dict);
      return segment.Docs() <= g.rg_size ||
             (reader && kSurelyEnough * spec->rows <= reader->docs_count());
    });
  g.splittable = g.splittable && !never_scans;
}

irs::docs::Root::ptr MakeNearestRoot(ScanGlobalState& g, ScanLocalState& l,
                                     uint32_t seg,
                                     const irs::QueryBuilder& where) {
  auto& nearest = g.segments[seg].nearest;
  nearest.search.Call([&] { Search(g, l, seg, where, nearest); });
  return nearest.found ? std::make_unique<ListedDocs>(*nearest.found) : nullptr;
}

}  // namespace sdb::connector
