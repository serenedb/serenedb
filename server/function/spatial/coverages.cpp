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

#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/coverage.hpp"
#include "iresearch/utils/geo/coverage_checker.hpp"
#include "iresearch/utils/geo/coverage_cleaner.hpp"
#include "iresearch/utils/geo/coverage_simplifier.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/overlay.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/list_aggregate.hpp"
#include "server/function/spatial/options.hpp"
#include "server/function/spatial/types.hpp"
#include "server/function/spatial/window.hpp"
#include "server/function/window/partition.hpp"

namespace duckdb {
namespace {

using irs::geo::Coverage;
using irs::geo::GeometryRow;
using irs::geo::GeometryRows;
using irs::geo::Grouping;
using irs::geo::OverlapMerge;
using irs::geo::PlaneResult;
using irs::geo::ShapeWriter;

template<typename Work>
class CoveragePartition {
 public:
  using Value = string_t;

  CoveragePartition(ClientContext&, Vector& results)
    : _writer{StringVector::GetStringHeap(results)} {}

  void Read(const DataChunk& chunk) { _rows.emplace(chunk.data[0]); }

  void Start(const DataChunk& chunk, idx_t row) {
    _coverage.Clear();
    _has_arguments = _work.Start(chunk, row);
  }

  void Add(const DataChunk&, idx_t row) {
    if (_has_arguments && _rows->IsValid(row)) {
      _coverage.Add({*_rows, row});
    } else {
      _coverage.AddNothing();
    }
  }

  void Finish(string_t* values, ValidityMask& valid, idx_t first) {
    _coverage.Shape().CheckCoordinates(Work::kName);
    _coverage.Finish();
    _work.Compute(_coverage);
    for (uint32_t row = 0; row != _coverage.Rows(); ++row) {
      if (_work.Write(_coverage, row, _writer)) {
        values[row] = _writer.Finish();
      } else {
        valid.SetInvalid(first + row);
      }
    }
  }

 private:
  std::optional<GeometryRows> _rows;
  Coverage _coverage;
  Work _work;
  ShapeWriter _writer;
  bool _has_arguments = true;
};

class InvalidEdges {
 public:
  static constexpr std::string_view kName = "ST_CoverageInvalidEdges";

  bool Start(const DataChunk& chunk, idx_t row) {
    const auto gap = ArgumentAt<double>(chunk, 1, row);
    _gap = gap.value_or(0);
    return gap.has_value();
  }

  void Compute(const Coverage& coverage) { _checker.Check(coverage, _gap); }

  bool Write(const Coverage& coverage, uint32_t row, ShapeWriter& writer) {
    _result.Clear(coverage.Shape().HasZ());
    _checker.AddInvalid(row, _result.Lines());
    if (_result.IsEmpty()) {
      return false;
    }
    _result.WriteLines(writer, Grouping::Many);
    return true;
  }

 private:
  irs::geo::CoverageChecker _checker;
  PlaneResult _result;
  double _gap = 0;
};

class SimplifiedCoverage {
 public:
  static constexpr std::string_view kName = "ST_CoverageSimplify";

  bool Start(const DataChunk& chunk, idx_t row) {
    const auto tolerance = ArgumentAt<double>(chunk, 1, row);
    const auto with_borders = ArgumentAt<bool>(chunk, 2, row);
    if (!tolerance || !with_borders) {
      return false;
    }
    _inner = *tolerance;
    _outer = *with_borders ? *tolerance : 0;
    return true;
  }

  void Compute(const Coverage& coverage) {
    _simplifier.Simplify(coverage, _inner, _outer);
  }

  bool Write(const Coverage& coverage, uint32_t row, ShapeWriter& writer) {
    if (!coverage.HasAreas(row)) {
      return false;
    }
    _result.Clear(coverage.Shape().HasZ());
    _simplifier.AddRow(row, _result);
    _result.WritePolygons(writer, Grouping::Many);
    return true;
  }

 private:
  irs::geo::CoverageSimplifier _simplifier;
  PlaneResult _result;
  double _inner = 0;
  double _outer = 0;
};

OverlapMerge MergeOf(std::string_view name) {
  return OneOf<OverlapMerge>(
    "ST_CoverageClean", "overlapmergestrategy", name,
    {{"MERGE_LONGEST_BORDER", OverlapMerge::LongestBorder},
     {"MERGE_MAX_AREA", OverlapMerge::MaxArea},
     {"MERGE_MIN_AREA", OverlapMerge::MinArea},
     {"MERGE_MIN_INDEX", OverlapMerge::MinIndex}});
}

class CleanCoverage {
 public:
  static constexpr std::string_view kName = "ST_CoverageClean";

  bool Start(const DataChunk& chunk, idx_t row) {
    const auto max_gap = ArgumentAt<double>(chunk, 1, row);
    const auto snapping = ArgumentAt<double>(chunk, 2, row);
    const auto merge = ArgumentAt<string_t>(chunk, 3, row);
    if (!max_gap || !snapping || !merge) {
      return false;
    }
    _max_gap = *max_gap;
    _snapping = *snapping;
    _merge = MergeOf(merge->AsView());
    return true;
  }

  void Compute(const Coverage& coverage) {
    _cleaner.Clean(coverage, _max_gap, _snapping, _merge);
  }

  bool Write(const Coverage& coverage, uint32_t row, ShapeWriter& writer) {
    if (!coverage.IsArea(row)) {
      return false;
    }
    _result.Clear(coverage.Shape().HasZ());
    _cleaner.AddRow(row, _result);
    if (_result.IsEmpty()) {
      writer.Empty({GeometryType::POLYGON, _result.Axes()});
    } else {
      _result.WritePolygons(writer, Grouping::Many);
    }
    return true;
  }

 private:
  irs::geo::CoverageCleaner _cleaner;
  PlaneResult _result;
  double _max_gap = 0;
  double _snapping = -1;
  OverlapMerge _merge = OverlapMerge::LongestBorder;
};

void UniteCoverages(const Vector& lists, idx_t count, Vector& result,
                    const FunctionData*) {
  static constexpr std::string_view kName = "ST_CoverageUnion";
  const GeometryRows rows{ListVector::GetChild(lists)};
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  irs::geo::Overlay overlay{kName};
  irs::geo::ShapeLayers shapes;
  Coverage coverage;
  PlaneResult united;
  irs::geo::Evaluate<string_t, list_entry_t>(
    {&lists, 1}, count, result,
    [&](const list_entry_t& list) -> std::optional<string_t> {
      coverage.Clear();
      bool found = false;
      bool are_areas = true;
      ForEachShape(rows, list, [&](const GeometryRow& shape) {
        found = true;
        const auto type = shape.Shape().type;
        are_areas = are_areas && (type == GeometryType::POLYGON ||
                                  type == GeometryType::MULTIPOLYGON);
        if (are_areas) {
          coverage.Add(shape);
        }
      });
      if (!found) {
        return std::nullopt;
      }
      if (are_areas) {
        coverage.Shape().CheckCoordinates(kName);
        coverage.Finish();
        if (coverage.Unite(united)) {
          if (united.IsEmpty()) {
            return std::nullopt;
          }
          united.WritePolygons(writer, Grouping::Many);
          return writer.Finish();
        }
      }
      shapes.Clear();
      ForEachShape(rows, list,
                   [&](const GeometryRow& shape) { shape.Read(shapes); });
      return overlay.Unite(shapes, -1, writer);
    });
}

template<typename Work>
WindowFunction OverCoverage(std::vector<GeoParameter> parameters) {
  return GeoWindow<CoveragePartition<Work>>(
    LogicalType::GEOMETRY(), std::move(parameters), GeoTypes::PropagateCRS);
}

}  // namespace

ScalarFunction StCoverageunionFun::GetFunction() {
  return MakeGeoFunction(kSpaceAxes, {Geoms()}, LogicalType::GEOMETRY(),
                         ExecuteGeoLists<UniteCoverages>);
}

AggregateFunction CoverageUnionAggregateFun::GetFunction() {
  return GeoListAggregate<UniteCoverages>(kSpaceAxes);
}

WindowFunction StCoverageinvalidedgesFun::GetFunction() {
  return OverCoverage<InvalidEdges>({Geom(), Number("tolerance", 0)});
}

WindowFunction StCoveragesimplifyFun::GetFunction() {
  return OverCoverage<SimplifiedCoverage>(
    {Geom(), Number("tolerance"), Flag("simplifyboundary", true)});
}

WindowFunction StCoveragecleanFun::GetFunction() {
  return OverCoverage<CleanCoverage>(
    {Geom(), Number("gapmaximumwidth", 0), Number("snappingdistance", -1),
     Text("overlapmergestrategy", "MERGE_LONGEST_BORDER")});
}

}  // namespace duckdb
