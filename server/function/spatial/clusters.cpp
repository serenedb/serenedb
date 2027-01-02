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

#include "iresearch/utils/geo/clusters.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/plane_distance.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/list_aggregate.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/spatial/window.hpp"
#include "server/function/window/partition.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::ShapeWriter;

double RequireDistance(double distance) {
  if (!(distance >= 0)) {
    irs::geo::ThrowNegativeDistance();
  }
  return distance;
}

void SetNumbers(std::span<const int32_t> numbers, int32_t* values,
                ValidityMask& valid, idx_t first) {
  for (size_t at = 0; at != numbers.size(); ++at) {
    if (numbers[at] == irs::geo::kNoCluster) {
      valid.SetInvalid(first + at);
    } else {
      values[at] = numbers[at];
    }
  }
}

enum class Nearness : uint8_t {
  Density,
  Distance,
  Intersection,
};

template<Nearness By>
class NearPartition {
 public:
  using Value = int32_t;

  NearPartition(ClientContext& context, Vector&) : _context{context} {}

  void Read(const DataChunk& chunk) { _rows.emplace(chunk.data[0]); }

  void Start(const DataChunk& chunk, idx_t row) {
    _shapes.Clear();
    _distance = 0;
    _fewest = 1;
    if constexpr (By != Nearness::Intersection) {
      _distance = ArgumentAt<double>(chunk, 1, row);
    }
    if constexpr (By == Nearness::Density) {
      _fewest = ArgumentAt<int32_t>(chunk, 2, row);
      if (_fewest && *_fewest < 0) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG(kName, " takes no negative number of geometries, not ",
                  *_fewest));
      }
    }
    if (_distance) {
      RequireDistance(*_distance);
    }
  }

  void Add(const DataChunk&, idx_t row) {
    if (_distance && _fewest && _rows->IsValid(row)) {
      _shapes.Add({*_rows, row});
    } else {
      _shapes.AddNothing();
    }
  }

  void Finish(int32_t* values, ValidityMask& valid, idx_t first) {
    SetNumbers(
      _shapes.Cluster(_context, _distance.value_or(0), _fewest.value_or(1)),
      values, valid, first);
  }

 private:
  static constexpr std::string_view kName =
    By == Nearness::Density ? "ST_ClusterDBSCAN" : "ST_ClusterWithinWin";

  ClientContext& _context;
  std::optional<GeometryRows> _rows;
  irs::geo::NearShapes _shapes;
  std::optional<double> _distance;
  std::optional<int32_t> _fewest;
};

class CenterPartition {
 public:
  using Value = int32_t;

  CenterPartition(ClientContext& context, Vector&) : _context{context} {}

  void Read(const DataChunk& chunk) { _rows.emplace(chunk.data[0]); }

  void Start(const DataChunk& chunk, idx_t row) {
    _centers.Clear();
    _count = ArgumentAt<int32_t>(chunk, 1, row).value_or(0);
    _max_radius = ArgumentAt<double>(chunk, 2, row).value_or(0);
  }

  void Add(const DataChunk&, idx_t row) {
    if (_count < 1 || !_rows->IsValid(row)) {
      _centers.AddNothing();
      return;
    }
    const GeometryRow shape{*_rows, row};
    if (shape.IsPoint()) {
      AddPoint(PointOf(shape));
    } else if (HasZ(shape.Shape().vertex)) {
      if (const auto box = irs::geo::BoxOf(irs::geo::RangesOf<3>(shape))) {
        _centers.Add(
          {(box->low[0] + box->high[0]) / 2, (box->low[1] + box->high[1]) / 2,
           (box->low[2] + box->high[2]) / 2},
          1);
      } else {
        _centers.AddNothing();
      }
    } else if (const auto center = irs::geo::CentroidOnPlane(shape)) {
      _centers.Add({center->x, center->y, 0}, 1);
    } else {
      _centers.AddNothing();
    }
  }

  void Finish(int32_t* values, ValidityMask& valid, idx_t first) {
    if (_count > 0 && static_cast<size_t>(_count) > _centers.Rows()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_ClusterKMeans cannot make ", _count,
                              " clusters of ", _centers.Rows(), " rows"));
    }
    SetNumbers(_centers.Cluster(_context, std::max(_count, 1), _max_radius),
               values, valid, first);
  }

 private:
  void AddPoint(const irs::geo::Vertex& vertex) {
    const bool is_finite = std::isfinite(vertex.at[0]) &&
                           std::isfinite(vertex.at[1]) &&
                           std::isfinite(vertex.at[2]);
    if (vertex.empty || !is_finite) {
      _centers.AddNothing();
      return;
    }
    const auto weight = HasM(vertex.axes) ? vertex.at[3] : 1;
    if (!(weight > 0)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_ClusterKMeans takes only weights above 0, not ", weight));
    }
    _centers.Add({vertex.at[0], vertex.at[1], vertex.at[2]}, weight);
  }

  ClientContext& _context;
  std::optional<GeometryRows> _rows;
  irs::geo::CenterClusters _centers;
  int32_t _count = 0;
  double _max_radius = 0;
};

struct AxesSink {
  void Begin(GeometryShape shape, uint32_t parts) {
    writer.Begin({shape.type, axes}, parts);
  }
  void Part(const irs::geo::Vertices& vertices) { writer.Part(vertices); }
  void End() noexcept {}

  ShapeWriter& writer;
  VertexType axes;
};

class ClusterLister {
 public:
  ClusterLister(ClientContext& context, const Vector& lists, Vector& result)
    : _context{context},
      _rows{ListVector::GetChild(lists)},
      _result{result},
      _shapes{ListVector::GetChildMutable(result)},
      _writer{StringVector::GetStringHeap(_shapes)} {}

  std::optional<list_entry_t> List(const list_entry_t& list, double distance) {
    _near.Clear();
    _members.clear();
    for (auto at = list.offset; at != list.offset + list.length; ++at) {
      if (_rows.IsValid(at)) {
        _near.Add({_rows, at});
        _members.push_back(at);
      }
    }
    if (_members.empty()) {
      return std::nullopt;
    }
    SortByCluster(_near.Cluster(_context, distance, 1));
    const auto clusters = ListVector::Extend(_result, _ends.size());
    auto* to =
      FlatVector::GetDataMutableUnsafe<string_t>(_shapes) + clusters.offset;
    const std::span sorted{_sorted};
    size_t first = 0;
    for (const auto end : _ends) {
      *to++ = Collect(sorted.subspan(first, end - first));
      first = end;
    }
    return clusters;
  }

 private:
  void SortByCluster(std::span<const int32_t> numbers) {
    _ends.assign(*absl::c_max_element(numbers) + 1, 0);
    for (const auto number : numbers) {
      ++_ends[number];
    }
    size_t first = 0;
    for (auto& end : _ends) {
      first += std::exchange(end, first);
    }
    _sorted.resize(numbers.size());
    for (size_t at = 0; at != numbers.size(); ++at) {
      _sorted[_ends[numbers[at]]++] = _members[at];
    }
  }

  string_t Collect(std::span<const idx_t> members) {
    auto axes = std::to_underlying(VertexType::XY);
    for (const auto member : members) {
      axes |= std::to_underlying(GeometryRow{_rows, member}.Shape().vertex);
    }
    const VertexType own{axes};
    _writer.Begin({GeometryType::GEOMETRYCOLLECTION, own},
                  static_cast<uint32_t>(members.size()));
    for (const auto member : members) {
      const GeometryRow row{_rows, member};
      if (const auto blob = row.Blob(); blob && row.Shape().vertex == own) {
        _writer.Append(*blob);
      } else {
        row.Read(AxesSink{_writer, own});
      }
    }
    return _writer.Finish();
  }

  ClientContext& _context;
  GeometryRows _rows;
  Vector& _result;
  Vector& _shapes;
  ShapeWriter _writer;
  irs::geo::NearShapes _near;
  std::vector<idx_t> _members;
  std::vector<size_t> _ends;
  std::vector<idx_t> _sorted;
};

void ListIntersecting(DataChunk& args, ExpressionState& state, Vector& result) {
  ClusterLister lister{state.GetContext(), args.data[0], result};
  Evaluate<list_entry_t, list_entry_t>(
    ArgumentsOf(args), args.size(), result,
    [&](const list_entry_t& list) { return lister.List(list, 0); });
}

void ListWithin(DataChunk& args, ExpressionState& state, Vector& result) {
  ClusterLister lister{state.GetContext(), args.data[0], result};
  Evaluate<list_entry_t, list_entry_t, double>(
    ArgumentsOf(args), args.size(), result,
    [&](const list_entry_t& list, double distance) {
      return lister.List(list, RequireDistance(distance));
    });
}

struct ClusterData final : FunctionData {
  ClusterData(ClientContext& context, double distance)
    : context{context}, distance{distance} {}

  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<ClusterData>(context, distance);
  }

  bool Equals(const FunctionData& other) const final {
    return distance == downCast<ClusterData>(other).distance;
  }

  ClientContext& context;
  double distance;
};

void AggregateClusters(const Vector& lists, idx_t count, Vector& result,
                       const FunctionData* data) {
  const auto& own = downCast<ClusterData>(*data);
  ClusterLister lister{own.context, lists, result};
  Evaluate<list_entry_t, list_entry_t>(
    {&lists, 1}, count, result,
    [&](const list_entry_t& list) { return lister.List(list, own.distance); });
}

std::unique_ptr<FunctionData> BindIntersecting(
  BindAggregateFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  return std::make_unique<ClusterData>(input.GetClientContext(), 0);
}

std::unique_ptr<FunctionData> BindWithin(BindAggregateFunctionInput& input) {
  GeoTypes::PropagateCRS(input);
  return std::make_unique<ClusterData>(
    input.GetClientContext(),
    RequireDistance(input.GetNonNullConstant(1).GetValue<double>()));
}

}  // namespace

WindowFunction StClusterdbscanFun::GetFunction() {
  return GeoWindow<NearPartition<Nearness::Density>>(
    LogicalType::INTEGER, {Geom(), Number("eps"), Integer("minpoints")});
}

WindowFunction StClusterwithinwinFun::GetFunction() {
  return GeoWindow<NearPartition<Nearness::Distance>>(
    LogicalType::INTEGER, {Geom(), Number("distance")});
}

WindowFunction StClusterintersectingwinFun::GetFunction() {
  return GeoWindow<NearPartition<Nearness::Intersection>>(LogicalType::INTEGER,
                                                          {Geom()});
}

WindowFunction StClusterkmeansFun::GetFunction() {
  return GeoWindow<CenterPartition>(
    LogicalType::INTEGER, {Geom(), Integer("k"),
                           GeoParameter{"max_radius", LogicalType::DOUBLE,
                                        Value{LogicalType::DOUBLE}}});
}

ScalarFunction StClusterintersectingFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geoms()}, Geoms().type, ListIntersecting);
}

AggregateFunction ClusterIntersectingAggregateFun::GetFunction() {
  return GeoListAggregate<AggregateClusters>(
    kAllAxes, {.bind = BindIntersecting, .result = Geoms().type});
}

ScalarFunction StClusterwithinFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geoms(), Number("distance")}, Geoms().type,
                         ListWithin);
}

AggregateFunction ClusterWithinAggregateFun::GetFunction() {
  return GeoListAggregate<AggregateClusters>(kAllAxes,
                                             {.bind = BindWithin,
                                              .result = Geoms().type,
                                              .others = {Number("distance")}});
}

}  // namespace duckdb
