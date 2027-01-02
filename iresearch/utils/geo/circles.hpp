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

#include <optional>
#include <vector>

#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/hull.hpp"
#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/nearest_edge.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/sites.hpp"
#include "iresearch/utils/geo/voronoi.hpp"

namespace irs::geo {

struct Circle {
  Point center;
  Point nearest;
  double radius;
};

struct ClimbBound {
  double slack;
  double weight;
  Point away;
};

class Circles {
 public:
  std::optional<Circle> Around(const PlaneShape& shape);

  std::optional<Circle> Inside(const PlaneShape& areas);

  std::optional<Circle> Between(const PlaneShape& obstacles,
                                const PlaneShape& region, double tolerance);

  std::optional<Circle> FarthestWithin(const PlaneShape& shape,
                                       const PlaneShape& region, double enough);

 private:
  struct Cell {
    Point center;
    double half;
    double most;
  };

  void Start(const PlaneShape& obstacles, const PlaneShape& region);
  void Search(double tolerance, double enough);
  void Push(const Point& center, double half);
  void Try(const Point& center);
  void TryInside(const Point& center);
  void Keep(const Point& center, const Point& nearest, double radius);
  void Refine(double step);
  void CollectBounds(double step, double margin);
  void SearchBetweenPoints();
  void TryCrossings(const Point& site, const Point& from, const Point& to);
  std::optional<Circle> Best() const;

  const PlaneShape* _obstacles = nullptr;
  const PlaneShape* _region = nullptr;
  NearestEdge _edges;
  ConvexHull _hull;
  std::vector<Cell> _cells;
  std::vector<ClimbBound> _bounds;
  std::vector<EdgeTree::Node> _open;
  Sites _sites;
  Voronoi _voronoi;
  LineSet _walls;
  Circle _best{};
  double _farthest = -1;
  double _finest = 0;
};

struct Clearance {
  double distance;
  Point from;
  Point to;
};

std::optional<Clearance> ClearanceOf(const PlaneShape& shape);

std::vector<Point> OrientedEnvelope(const PlaneShape& shape);

std::optional<double> HausdorffDistance(const PlaneShape& left,
                                        const PlaneShape& right,
                                        double fraction,
                                        duckdb::ClientContext& context);

std::optional<double> FrechetDistance(const PlaneShape& left,
                                      const PlaneShape& right, double fraction);

}  // namespace irs::geo
