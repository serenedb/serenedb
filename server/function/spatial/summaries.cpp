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

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <string>
#include <string_view>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/row_writer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/string.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::Vertices;
using enum GeometryType;

class Summary {
 public:
  explicit Summary(std::string_view flags) noexcept : _flags{flags} {}

  void Clear() noexcept {
    _text.clear();
    _depth = 0;
  }

  void Begin(GeometryShape shape, uint32_t parts) {
    _shape = shape;
    _ring = 0;
    switch (shape.type) {
      case POINT:
        Line(shape.type);
        break;
      case LINESTRING:
        break;
      case POLYGON:
        Line(shape.type);
        Count(parts, "ring");
        break;
      default:
        Line(shape.type);
        Count(parts, "element");
    }
    ++_depth;
  }

  void Part(const Vertices& vertices) {
    const auto count = vertices.size();
    switch (_shape.type) {
      case MULTIPOINT:
        for (idx_t at = 0; at != count; ++at) {
          Line(POINT);
        }
        break;
      case POLYGON:
        absl::StrAppend(&_text, "\n   ring ", _ring++, " has ", count,
                        " points");
        break;
      case LINESTRING:
        --_depth;
        [[fallthrough]];
      case MULTILINESTRING:
        Line(LINESTRING);
        absl::StrAppend(&_text, " with ", count, " points");
        _depth += _shape.type == LINESTRING;
        break;
      default:
        break;
    }
  }

  void End() noexcept { --_depth; }

  std::string_view Text() const noexcept { return _text; }

 private:
  void Line(GeometryType type) {
    if (!_text.empty()) {
      _text += '\n';
    }
    _text.append(2 * _depth, ' ');
    absl::StrAppend(&_text, CamelNameOf(type), "[",
                    HasZ(_shape.vertex) ? "Z" : "",
                    HasM(_shape.vertex) ? "M" : "", _flags, "]");
  }

  void Count(uint32_t parts, std::string_view name) {
    absl::StrAppend(&_text, " with ", parts, " ", name, parts == 1 ? "" : "s",
                    parts == 0 ? "" : ":");
  }

  std::string_view _flags;
  std::string _text;
  GeometryShape _shape{};
  uint32_t _ring = 0;
  uint32_t _depth = 0;
};

void Summarize(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto& type = downCast<BoundFunctionExpression>(state.expr)
                       .GetChildren()[0]
                       ->GetReturnType();
  const auto flags =
    absl::StrCat(type.id() == LogicalTypeId::GEOGRAPHY ? "G" : "",
                 GeoType::GetCRS(type) ? "S" : "");
  auto& heap = StringVector::GetStringHeap(result);
  Summary summary{flags};
  Evaluate<string_t, GeometryRow>(ArgumentsOf(args), args.size(), result,
                                  [&](const GeometryRow& row) {
                                    summary.Clear();
                                    row.Read(summary);
                                    return heap.AddString(summary.Text());
                                  });
}

struct SizeSink {
  void Begin(GeometryShape own, uint32_t) noexcept {
    shape = own;
    size += WKBTypeCode::HEADER_SIZE;
    size += shape.type == POINT || shape.type == LINESTRING ? 0 : kCount;
  }
  void Part(const Vertices& vertices) noexcept {
    const auto count = vertices.size();
    size += count * GetDimensions(shape.vertex) * sizeof(double);
    if (shape.type == MULTIPOINT) {
      size += count * WKBTypeCode::HEADER_SIZE;
    } else if (shape.type == MULTILINESTRING) {
      size += WKBTypeCode::HEADER_SIZE + kCount;
    } else if (shape.type != POINT) {
      size += kCount;
    }
  }
  void End() noexcept {}

  static constexpr size_t kCount = sizeof(uint32_t);

  size_t size = 0;
  GeometryShape shape;
};

void MeasureMemory(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<int32_t, GeometryRow>(
    ArgumentsOf(args), args.size(), result, [](const GeometryRow& row) {
      if (const auto blob = row.Blob()) {
        return static_cast<int32_t>(blob->GetSize());
      }
      SizeSink sink;
      row.Read(sink);
      return static_cast<int32_t>(sink.size);
    });
}

template<typename... Others>
void ReturnShapes(DataChunk& args, ExpressionState&, Vector& result) {
  const auto own = ArgumentsOf(args);
  if (absl::c_all_of(own.subspan(1), [](const Vector& other) {
        return other.GetVectorType() == VectorType::CONSTANT_VECTOR &&
               !ConstantVector::IsNull(other);
      })) {
    result.Reference(own.front());
    return;
  }
  irs::geo::RowWriter writer{own, result};
  Evaluate<string_t, GeometryRow, Others...>(
    own, args.size(), result,
    [&](const GeometryRow& row, const Others&...) { return writer.Same(row); });
}

void HaveArcs(DataChunk& args, ExpressionState&, Vector& result) {
  Evaluate<bool, GeometryRow>(ArgumentsOf(args), args.size(), result,
                              [](const GeometryRow&) { return false; });
}

}  // namespace

ScalarFunctionSet StSummaryFun::GetFunctions() {
  return ForEachGeoType([](const LogicalType& type) {
    return MakeGeoFunction(kNoAxes, {{"geom", type}}, LogicalType::VARCHAR,
                           Summarize);
  });
}

ScalarFunction StMemsizeFun::GetFunction() {
  return MakeGeoFunction(kNoAxes, {Geom()}, LogicalType::INTEGER, MeasureMemory,
                         {.never_fails = true});
}

ScalarFunction StHasarcFun::GetFunction() {
  return MakeGeoFunction(kNoAxes, {Geom()}, LogicalType::BOOLEAN, HaveArcs,
                         {.never_fails = true});
}

ScalarFunction StCurvetolineFun::GetFunction() {
  return MakeGeoFunction(
    kAllAxes,
    {Geom(), Number("tol", 32), Integer("toltype", 0), Integer("flags", 0)},
    LogicalType::GEOMETRY(), ReturnShapes<double, int32_t, int32_t>);
}

ScalarFunction StForcesfsFun::GetFunction() {
  return MakeGeoFunction(kAllAxes, {Geom(), Text("version", "1.1")},
                         LogicalType::GEOMETRY(), ReturnShapes<string_t>);
}

}  // namespace duckdb
