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

#include <memory>
#include <span>
#include <string_view>
#include <vector>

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
    virtual void Check(std::span<const bytes_view> shapes, bool* matches) = 0;
  };

  virtual ~GeoCheck() = default;
  virtual std::unique_ptr<Worker> Start() const = 0;
  virtual bool Equals(const GeoCheck& other) const = 0;
};

bool HoldsOnlyPoints(const SegmentView& segment, field_id shapes);

class GeoFilter;

struct GeoFilterOptions {
  using FilterType = GeoFilter;

  bool operator==(const GeoFilterOptions& rhs) const {
    return markers == rhs.markers &&
           (cells == rhs.cells ||
            (cells && rhs.cells && *cells == *rhs.cells)) &&
           (check == rhs.check ||
            (check && rhs.check && check->Equals(*rhs.check)));
  }

  bool ChecksEveryRow() const noexcept { return !cells; }

  geo::CellSearch::ptr cells;
  std::vector<std::string_view> markers;
  field_id store_field_id{irs::field_limits::invalid()};
  std::shared_ptr<const GeoCheck> check;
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
