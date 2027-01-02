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

#include <cstdint>
#include <memory>
#include <optional>
#include <span>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/utils/geo/box_tree.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/globe_distance.hpp"
#include "iresearch/utils/geo/point_column.hpp"
#include "iresearch/utils/geo/relate.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::geo {

enum class EmptyShapes : uint8_t {
  MatchNothing,
  MatchEachOther,
  MatchAnything,
};

struct ShapeRule {
  std::optional<Globe> globe;
  std::optional<Relation> relation;
  double distance = 0;
  uint32_t nearest = 0;
  bool wants_all_ties = false;
  bool use_spheroid = false;
  bool decides = true;
  EmptyShapes empty_shapes = EmptyShapes::MatchNothing;
};

class ShapeJoin {
 public:
  using Row = duckdb::data_ptr_t;

  class Collector {
   public:
    virtual ~Collector() = default;

    virtual std::span<const uint32_t> Read(const duckdb::Vector& shapes,
                                           duckdb::idx_t count,
                                           const double* distances) = 0;
    virtual bool KnowsShapes() const noexcept = 0;
    virtual void Add(const Row* rows_read, bool with_shapes) = 0;
  };

  struct Probed {
    Probed(const duckdb::Vector& vector, duckdb::idx_t count,
           const double* distances)
      : shapes{vector}, points{shapes, count}, distances{distances} {}

    GeometryRows shapes;
    PointColumn points;
    const double* distances;
    const S2Point* on_globe = nullptr;
    uint64_t batch = 0;
  };

  class Probe {
   public:
    virtual ~Probe() = default;

    virtual const Probed& Begin(const duckdb::Vector& shapes,
                                duckdb::idx_t count,
                                const double* distances) = 0;
    virtual size_t Next(std::span<ShapePair> pairs, const bool* skipped) = 0;
    virtual void Confirm(std::span<const ShapePair>) {}
  };

  class Checker {
   public:
    virtual ~Checker() = default;

    virtual size_t Keep(const Probed& probed, std::span<ShapePair> pairs,
                        bool one_per_row) = 0;
  };

  static std::unique_ptr<ShapeJoin> Of(const ShapeRule& rule,
                                       size_t shape_offset);

  virtual ~ShapeJoin() = default;

  virtual std::unique_ptr<Collector> StartCollecting(
    duckdb::Allocator& allocator) const = 0;
  virtual void Finish(std::span<const std::unique_ptr<Collector>> collectors,
                      duckdb::Allocator& allocator, Parallel parallel) = 0;
  virtual std::unique_ptr<Probe> StartProbing() const = 0;
  virtual std::unique_ptr<Checker> StartChecking() const = 0;

  virtual Row RowOf(uint32_t entry) const noexcept = 0;
  virtual std::optional<FloatBox<2>> Bounds() const noexcept = 0;
};

}  // namespace irs::geo
