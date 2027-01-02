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

#include <algorithm>
#include <array>
#include <optional>
#include <string_view>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/box_rows.hpp"
#include "iresearch/utils/geo/centroid.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/list_aggregate.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/window/partition.hpp"

namespace duckdb {
namespace {

using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::ShapeWriter;

double RequireDistance(double distance, std::string_view function) {
  if (!(distance >= 0)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function, " takes no negative distance, not ", distance));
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
      RequireDistance(*_distance, kName);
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

class AxesSink {
 public:
  AxesSink(ShapeWriter& writer, VertexType axes) noexcept
    : _writer{writer}, _axes{axes} {}

  void Begin(GeometryShape shape, uint32_t parts) {
    _writer.Begin({shape.type, _axes}, parts);
  }
  void Part(const irs::geo::Vertices& vertices) { _writer.Part(vertices); }
  void End() noexcept {}

 private:
  ShapeWriter& _writer;
  VertexType _axes;
};

class ClusterLister {
 public:
  ClusterLister(ClientContext& context, const Vector& lists, Vector& result)
    : _context{context},
      _rows{ListVector::GetChild(lists)},
      _lists{lists},
      _result{result} {}

  void List(idx_t row, const std::optional<double>& distance) {
    _shapes.Clear();
    _members.clear();
    const auto lists = _lists.Values<list_entry_t>();
    const auto entry = lists[row];
    if (entry.IsValid() && distance) {
      const auto [offset, length] = entry.GetValue();
      for (auto at = offset; at != offset + length; ++at) {
        if (_rows.IsValid(at)) {
          _shapes.Add({_rows, at});
          _members.push_back(at);
        }
      }
    }
    const auto listed = ListVector::GetListSize(_result);
    auto& own = FlatVector::GetDataMutableUnsafe<list_entry_t>(_result)[row];
    own = {listed, 0};
    if (_members.empty()) {
      FlatVector::SetNull(_result, row, true);
      return;
    }
    const auto parts = Write(_shapes.Cluster(_context, *distance, 1), listed);
    own.length = parts;
    ListVector::SetListSize(_result, listed + parts);
  }

 private:
  idx_t Write(std::span<const int32_t> numbers, idx_t listed) {
    std::vector<std::vector<idx_t>> clusters;
    for (size_t at = 0; at != numbers.size(); ++at) {
      const auto number = numbers[at];
      if (static_cast<size_t>(number) == clusters.size()) {
        clusters.emplace_back();
      }
      clusters[number].push_back(_members[at]);
    }
    ListVector::Reserve(_result, listed + clusters.size());
    auto& shapes = ListVector::GetChildMutable(_result);
    ShapeWriter writer{StringVector::GetStringHeap(shapes)};
    auto* out = FlatVector::GetDataMutableUnsafe<string_t>(shapes) + listed;
    for (const auto& cluster : clusters) {
      bool has_z = false;
      bool has_m = false;
      for (const auto member : cluster) {
        const auto axes = GeometryRow{_rows, member}.Shape().vertex;
        has_z = has_z || HasZ(axes);
        has_m = has_m || HasM(axes);
      }
      const auto axes = has_z && has_m ? VertexType::XYZM
                        : has_z        ? VertexType::XYZ
                        : has_m        ? VertexType::XYM
                                       : VertexType::XY;
      writer.Begin({GeometryType::GEOMETRYCOLLECTION, axes},
                   static_cast<uint32_t>(cluster.size()));
      for (const auto member : cluster) {
        GeometryRow{_rows, member}.Read(AxesSink{writer, axes});
      }
      writer.End();
      *out++ = writer.Finish();
    }
    return clusters.size();
  }

  ClientContext& _context;
  GeometryRows _rows;
  const Vector& _lists;
  Vector& _result;
  irs::geo::NearShapes _shapes;
  std::vector<idx_t> _members;
};

void ListIntersecting(DataChunk& args, ExpressionState& state, Vector& result) {
  ClusterLister lister{state.GetContext(), args.data[0], result};
  for (idx_t row = 0; row != args.size(); ++row) {
    lister.List(row, 0);
  }
  FlatVector::SetSize(result, args.size());
}

void ListWithin(DataChunk& args, ExpressionState& state, Vector& result) {
  ClusterLister lister{state.GetContext(), args.data[0], result};
  for (idx_t row = 0; row != args.size(); ++row) {
    auto distance = ArgumentAt<double>(args, 1, row);
    if (distance) {
      RequireDistance(*distance, "ST_ClusterWithin");
    }
    lister.List(row, distance);
  }
  FlatVector::SetSize(result, args.size());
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
  for (idx_t row = 0; row != count; ++row) {
    lister.List(row, own.distance);
  }
  FlatVector::SetSize(result, count);
}

LogicalType ShapeList() { return LogicalType::LIST(LogicalType::GEOMETRY()); }

template<typename Partition>
WindowFunction OverShapes(const std::vector<GeoParameter>& others) {
  auto function = PartitionWindow<Partition>::Function(LogicalType::INTEGER);
  auto& signature = function.GetSignature();
  signature.AddParameter("geom", LogicalType::GEOMETRY());
  for (const auto& [name, type, value] : others) {
    signature.AddParameter(name, type, value);
  }
  return function;
}

}  // namespace

WindowFunction StClusterdbscanFun::GetFunction() {
  return OverShapes<NearPartition<Nearness::Density>>(
    {{"eps", LogicalType::DOUBLE}, {"minpoints", LogicalType::INTEGER}});
}

WindowFunction StClusterwithinwinFun::GetFunction() {
  return OverShapes<NearPartition<Nearness::Distance>>(
    {{"distance", LogicalType::DOUBLE}});
}

WindowFunction StClusterintersectingwinFun::GetFunction() {
  return OverShapes<NearPartition<Nearness::Intersection>>({});
}

WindowFunction StClusterkmeansFun::GetFunction() {
  return OverShapes<CenterPartition>(
    {{"k", LogicalType::INTEGER},
     {"max_radius", LogicalType::DOUBLE, Value{LogicalType::DOUBLE}}});
}

ScalarFunction StClusterintersectingFun::GetFunction() {
  return MakeGeoFunction(std::array{GeoParameter{"geoms", ShapeList()}},
                         ShapeList(), ListIntersecting, GeoTypes::PropagateCRS);
}

AggregateFunction ClusterIntersectingAggregateFun::GetFunction() {
  return GeoListAggregate<AggregateClusters>(
    [](BindAggregateFunctionInput& input) -> std::unique_ptr<FunctionData> {
      GeoTypes::PropagateCRS(input);
      return std::make_unique<ClusterData>(input.GetClientContext(), 0);
    },
    ShapeList());
}

ScalarFunction StClusterwithinFun::GetFunction() {
  return MakeGeoFunction(
    std::array{GeoParameter{"geoms", ShapeList()},
               GeoParameter{"distance", LogicalType::DOUBLE}},
    ShapeList(), ListWithin, GeoTypes::PropagateCRS);
}

AggregateFunction ClusterWithinAggregateFun::GetFunction() {
  auto function = GeoListAggregate<AggregateClusters>(
    [](BindAggregateFunctionInput& input) -> std::unique_ptr<FunctionData> {
      GeoTypes::PropagateCRS(input);
      return std::make_unique<ClusterData>(
        input.GetClientContext(),
        RequireDistance(input.GetNonNullConstant(1).GetValue<double>(),
                        "ST_ClusterWithin"));
    },
    ShapeList());
  function.GetSignature().AddParameter("distance", LogicalType::DOUBLE);
  return function;
}

}  // namespace duckdb
