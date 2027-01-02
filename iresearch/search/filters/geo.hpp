////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/functional/function_ref.h>
#include <s2/s2cell_id.h>

#include <algorithm>
#include <array>
#include <limits>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/search/bitset/fold_reach.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {

class GeoCheck {
 public:
  class Worker {
   public:
    virtual ~Worker() = default;
    virtual size_t Keep(std::span<doc_id_t> docs) = 0;
  };

  struct Source {
    const SegmentView& segment;
    const ColumnReader& shapes;
    const DoubtfulDocs& doubtful;
    detail::SegmentFolds* folds;
  };

  virtual ~GeoCheck() = default;
  virtual std::unique_ptr<Worker> Start(const Source& source) const = 0;
  virtual bool MatchesNull() const = 0;
  virtual bool Equals(const GeoCheck& other) const = 0;
};

bool HoldsOnlyPoints(const SegmentView& segment, field_id shapes);

bool HoldsOnlyLonLat(const SegmentView& segment, field_id shapes);

class CellLists {
 public:
  using Locate =
    absl::FunctionRef<void(std::span<const S2CellId>, geo::CellPlace*)>;
  using OnKeys = absl::FunctionRef<void(std::span<const S2CellId>,
                                        std::span<const PostingMeta>)>;
  using Take = absl::FunctionRef<void(const PostingMeta&, bool are_inside)>;

  explicit CellLists(const TermReader& numbers)
    : _numbers{numbers},
      _terms{numbers.Estimator()},
      _rows_per_term{
        std::max<uint64_t>(numbers.docs_count() / numbers.size(), 1)} {}

  uint64_t EstimateRows(const geo::NumberRange& range);

  void ReadMarked(geo::StoredCells::Mark mark, Take take) const;
  void ReadKeys(const geo::NumberRange& range, OnKeys on_keys);
  bool Read(const geo::FoundCells& cells, const geo::NumberRange& reach,
            const RangeEnds& ends, bool by_key, Locate locate, Take take);

 private:
  static constexpr size_t kKeysAtOnce = 64;

  struct Known {
    uint64_t number = 0;
    TermEstimator::Place place;
  };

  TermEstimator::Place PlaceOf(uint64_t number);
  void ReadKeys(bytes_view from, bytes_view to, OnKeys on_keys);

  const TermReader& _numbers;
  TermEstimator::ptr _terms;
  uint64_t _rows_per_term;
  uint64_t _next = std::numeric_limits<uint64_t>::max();
  uint64_t _joined_to = 0;
  uint64_t _certain_to = 0;
  SeekTermIterator::ptr _one_by_one;
  std::array<S2CellId, kKeysAtOnce> _keys;
  std::array<PostingMeta, kKeysAtOnce> _postings;
  std::array<Known, 128> _known;
};

class GeoFilter;

struct GeoFilterOptions {
  using FilterType = GeoFilter;

  bool operator==(const GeoFilterOptions& rhs) const {
    return marks == rhs.marks &&
           (cells == rhs.cells ||
            (cells && rhs.cells && *cells == *rhs.cells)) &&
           (check == rhs.check ||
            (check && rhs.check && check->Equals(*rhs.check)));
  }

  bool ChecksEveryRow() const noexcept { return !cells; }

  geo::CellSearch::ptr cells;
  std::vector<geo::StoredCells::Mark> marks;
  field_id store_field_id{irs::field_limits::invalid()};
  std::shared_ptr<const GeoCheck> check;
  bool match_inside = false;
  bool is_checked_later = false;
};

class GeoFilter final : public FilterWithField<GeoFilterOptions> {
 public:
  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t) const final {
    return std::make_unique<AllCollector>(scorer, stats);
  }
};

}  // namespace irs
