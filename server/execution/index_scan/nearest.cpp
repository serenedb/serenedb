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
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/docs/listed.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/filters/geo.hpp"
#include "iresearch/search/probe/node.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/sort/top_k.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/index_scan/col_filter_verify.hpp"
#include "server/execution/index_scan/state.hpp"

namespace sdb::connector {
namespace {

class NearestRows {
 public:
  NearestRows(const NearestSpec& spec, std::atomic<double>& shared)
    : _least{spec.rows}, _shared{shared}, _keeps_ties{spec.keeps_ties} {}

  double Farthest() const {
    const auto known = _shared.load(std::memory_order_relaxed);
    return _least.Full() ? std::min(known, _least.Worst()) : known;
  }

  bool Wants(double distance) const {
    const auto farthest = Farthest();
    return _keeps_ties ? distance <= farthest : distance < farthest;
  }

  void Add(irs::doc_id_t doc, double distance) {
    if (!Wants(distance)) {
      return;
    }
    _rows.push_back({distance, doc});
    _least.Push(distance);
  }

  void Share() const {
    if (!_least.Full()) {
      return;
    }
    const auto own = _least.Worst();
    auto known = _shared.load(std::memory_order_relaxed);
    while (own < known && !_shared.compare_exchange_weak(
                            known, own, std::memory_order_relaxed)) {
    }
  }

  FoundNearest Found() && {
    std::erase_if(_rows, [farthest = Farthest()](const Row& row) {
      return !(row.distance <= farthest);
    });
    irs::ordering::UnstableSort(
      std::span{_rows},
      [](const Row& left, const Row& right) { return left.doc < right.doc; });
    FoundNearest found;
    found.docs.reserve(_rows.size());
    found.distances.reserve(_rows.size());
    for (const auto& row : _rows) {
      found.docs.push_back(row.doc);
      found.distances.push_back(row.distance);
    }
    return found;
  }

 private:
  struct Row {
    double distance;
    irs::doc_id_t doc;
  };

  irs::ordering::TopValues<double, std::less<>> _least;
  std::atomic<double>& _shared;
  bool _keeps_ties;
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
      _points_only{irs::HoldsOnlyPoints(_segment, spec.stored)},
      _table{BeginVerify(_verify, _segment, g, l)},
      _shapes{_segment.Base().Reader(), shapes, /*random_access=*/true,
              irs::TakingShredded(irs::ScanColumn{spec.axes})},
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

  std::optional<FoundNearest> Run(const irs::TermReader& reader) {
    double least = 0;
    const auto add = [&](irs::doc_id_t doc) {
      if (_points_only || _seen.insert(doc).second) {
        _found.push_back({.distance = least, .doc = doc});
      }
      return true;
    };
    const auto take = [&](const irs::PostingMeta& posting) {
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
    _asked = 0;
    _passed = 0;
    _gives_up = false;
    const auto region = _spec.cells->Open(_points_only);
    _spec.cells->WalkOutwards(
      *region, _points_only,
      [&](const irs::geo::NumberRange& range) {
        return lists.EstimateRows(range);
      },
      [&](const irs::geo::NumberRange& range) {
        lists.ReadKeys(range, [&](std::span<const S2CellId> keys,
                                  std::span<const irs::PostingMeta> postings) {
          const bool takes_all =
            !_points_only && std::isinf(_nearest.Farthest());
          for (size_t at = 0; at != keys.size(); ++at) {
            const auto distance =
              takes_all ? 0 : region->DistanceTo(keys[at]) * _spec.unit;
            if (_nearest.Wants(distance)) {
              least = _points_only ? distance : 0;
              take(postings[at]);
            }
          }
        });
      },
      [&](double distance) {
        if (_found.size() >= _batch) {
          Measure();
        }
        return !_gives_up && _nearest.Wants(distance * _spec.unit);
      });
    if (_gives_up) {
      return std::nullopt;
    }
    Measure();
    if (!std::isfinite(_nearest.Farthest())) {
      return std::nullopt;
    }
    return std::move(_nearest).Found();
  }

 private:
  static constexpr size_t kMostBatch = STANDARD_VECTOR_SIZE;

  struct Found {
    double distance;
    irs::doc_id_t doc;
  };

  void Measure() {
    constexpr size_t kLeastTogether = 16;
    size_t together = kMostBatch;
    if (_points_only) {
      together = std::clamp<size_t>(_spec.rows, kLeastTogether, kMostBatch);
      irs::ordering::UnstableSort(std::span{_found},
                                  [](const Found& left, const Found& right) {
                                    return left.distance < right.distance;
                                  });
    }
    std::span<const Found> left{_found};
    while (!left.empty() && _nearest.Wants(left.front().distance)) {
      _docs.clear();
      for (const auto& row : left.first(std::min(together, left.size()))) {
        _docs.push_back(row.doc);
      }
      left = left.subspan(_docs.size());
      together = std::min(2 * together, kMostBatch);
      irs::ordering::UnstableSort(std::span{_docs});
      MeasureTogether();
    }
    _found.clear();
  }

  void MeasureTogether() {
    _asked += static_cast<double>(_docs.size());
    if (_where.Kind() != irs::QueryKind::All) {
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
    if (count != 0) {
      MeasureSome(std::span<const irs::doc_id_t>{_docs}.first(count));
    }
    _nearest.Share();
    _passed += count;
    _gives_up = _costs.PrefersScan((_passed + 1) / (_asked + 1));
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
  irs::doc_id_t _narrowed_to = irs::doc_limits::kInvalid;
  const bool _points_only;
  bool _gives_up = false;
  ColFilterVerify _verify;
  irs::detail::TableFilter* _table;
  irs::ColumnReader::PointReader _shapes;
  duckdb::ExpressionExecutor _executor;
  duckdb::DataChunk _chunk;
  irs::ColumnReader::VectorScratch _distances;
  NearestRows _nearest;
  size_t _batch;
  Costs _costs;
  double _asked = 0;
  double _passed = 0;
  std::vector<Found> _found;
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

void WriteDistances(const ScanGlobalState& g, uint32_t seg,
                    std::span<const irs::doc_id_t> docs,
                    duckdb::DataChunk& output) {
  if (!g.nearest ||
      g.distance_output_idx == duckdb::DConstants::INVALID_INDEX) {
    return;
  }
  const auto& found = g.segments[seg].nearest.found;
  if (!found) {
    return;
  }
  auto& out = output.data[g.distance_output_idx];
  out.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  duckdb::FlatVector::ValidityMutable(out).Reset();
  auto* const distances = duckdb::FlatVector::GetDataMutable<double>(out);
  auto at =
    absl::c_lower_bound(found->docs, docs.front()) - found->docs.begin();
  for (size_t row = 0; row != docs.size(); ++row) {
    while (found->docs[at] != docs[row]) {
      ++at;
    }
    distances[row] = found->distances[at];
  }
}

irs::docs::Root::ptr MakeNearestRoot(ScanGlobalState& g, ScanLocalState& l,
                                     uint32_t seg,
                                     const irs::QueryBuilder& where) {
  auto& nearest = g.segments[seg].nearest;
  nearest.search.Call([&] { Search(g, l, seg, where, nearest); });
  using Listed = irs::docs::Listed<std::span<const irs::doc_id_t>>;
  return nearest.found ? std::make_unique<Listed>(nearest.found->docs)
                       : nullptr;
}

}  // namespace sdb::connector
