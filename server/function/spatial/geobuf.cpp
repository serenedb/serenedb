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

#include <array>
#include <cmath>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/string.hpp"
#include "server/formats/protobuf.hpp"
#include "server/function/aggregate_function.hpp"
#include "server/function/spatial/features.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/owned_state.hpp"

namespace duckdb {
namespace {

using irs::geo::GeometryTree;
using irs::geo::Vertices;
using enum GeometryType;

using Message = ProtobufWriter<std::string>;

enum class DataField : uint32_t {
  Keys = 1,
  Dimensions = 2,
  Precision = 3,
  Features = 4,
};

enum class CollectionField : uint32_t {
  Features = 1,
};

enum class FeatureField : uint32_t {
  Geometry = 1,
  Values = 13,
  Properties = 14,
};

enum class GeometryField : uint32_t {
  Type = 1,
  Lengths = 2,
  Coordinates = 3,
  Members = 4,
};

enum class ValueField : uint32_t {
  String = 1,
  Double = 2,
  Positive = 3,
  Negative = 4,
  Boolean = 5,
  Json = 6,
};

template<typename Field>
constexpr uint32_t Tag(Field field) noexcept {
  return static_cast<uint32_t>(std::to_underlying(field));
}

struct Pieces {
  void Add(std::string_view piece) {
    bytes.append(piece);
    ends.push_back(bytes.size());
  }

  void Append(const Pieces& other) {
    ends.reserve(ends.size() + other.ends.size());
    for (const auto end : other.ends) {
      ends.push_back(bytes.size() + end);
    }
    bytes.append(other.bytes);
  }

  size_t size() const noexcept { return ends.size(); }

  std::string_view operator[](size_t at) const noexcept {
    const auto first = at == 0 ? 0 : ends[at - 1];
    return std::string_view{bytes}.substr(first, ends[at] - first);
  }

  std::string bytes;
  std::vector<size_t> ends;
};

struct Features {
  void Append(const Features& other) {
    shapes.Append(other.shapes);
    properties.Append(other.properties);
    all_have_height &= other.all_have_height;
  }

  Pieces shapes;
  Pieces properties;
  bool all_have_height = true;
};

using State = OwnedState<Features>;

struct GeobufData final : FunctionData {
  std::unique_ptr<FunctionData> Copy() const final {
    return std::make_unique<GeobufData>(*this);
  }

  bool Equals(const FunctionData& other) const final {
    return columns == downCast<GeobufData>(other).columns;
  }

  FeatureColumns columns;
};

std::unique_ptr<FunctionData> BindGeobuf(BindAggregateFunctionInput& input) {
  auto data = std::make_unique<GeobufData>();
  const auto name =
    input.GetArguments().size() > 1 ? input.GetConstant(1) : Value{};
  data->columns = BindFeatures(input, "ST_AsGeobuf", name);
  return data;
}

class PropertiesWriter {
 public:
  std::string_view Write(const FeatureRows& rows,
                         std::span<const uint32_t> keys, idx_t at) {
    _bytes.clear();
    _places.clear();
    Message feature{_bytes};
    uint32_t value_count = 0;
    for (const auto& property : rows.Properties()) {
      property.Visit(at, [&](const auto& value) {
        _places.push_back(keys[property.Field()]);
        _places.push_back(value_count++);
        Message out{feature, Tag(FeatureField::Values)};
        Write(out, property.Kind(), value);
      });
    }
    feature.AddPackedUint32(Tag(FeatureField::Properties), _places.begin(),
                            _places.end());
    return _bytes;
  }

 private:
  template<typename T>
  static void Write(Message& out, PropertyKind kind, const T& value) {
    if constexpr (std::is_same_v<T, bool>) {
      out.AddBool(Tag(ValueField::Boolean), value);
    } else if constexpr (std::is_same_v<T, int64_t>) {
      if (value >= 0) {
        out.AddUint64(Tag(ValueField::Positive), static_cast<uint64_t>(value));
      } else {
        out.AddUint64(Tag(ValueField::Negative),
                      ~static_cast<uint64_t>(value) + 1);
      }
    } else if constexpr (std::is_floating_point_v<T>) {
      out.AddDouble(Tag(ValueField::Double), value);
    } else {
      out.AddString(
        Tag(kind == PropertyKind::Json ? ValueField::Json : ValueField::String),
        value);
    }
  }

  std::string _bytes;
  std::vector<uint32_t> _places;
};

std::vector<uint32_t> KeysOf(const FeatureColumns& columns) {
  std::vector<uint32_t> keys;
  uint32_t key = 0;
  for (const auto kind : columns.kinds) {
    keys.push_back(key);
    key += kind != PropertyKind::Geometry;
  }
  return keys;
}

void AddFeatures(Vector inputs[], AggregateInputData& input, idx_t,
                 Vector& states_vector, idx_t count) {
  const auto& columns = downCast<GeobufData>(*input.bind_data).columns;
  const auto keys = KeysOf(columns);
  const FeatureRows rows{inputs[0], columns};
  const auto states = states_vector.Values<State*>();
  StringHeap heap;
  irs::geo::ShapeWriter shape{heap};
  PropertiesWriter properties;
  for (idx_t row = 0; row != count; ++row) {
    auto& features = states[row].GetValue()->Get();
    const auto at = rows.Find(row);
    if (!at) {
      continue;
    }
    const auto geometry = rows.Geometry(*at);
    geometry.Read(shape);
    features.all_have_height &= HasZ(geometry.Shape().vertex);
    features.shapes.Add(shape.View());
    features.properties.Add(properties.Write(rows, keys, *at));
    shape.Clear();
  }
}

struct PrecisionSink {
  static constexpr int kMost = 6;
  static constexpr double kFarthest = 0x1p62 / 1e6;

  void Begin(GeometryShape shape, uint32_t) noexcept {
    points = IsPointLike(shape.type);
  }

  void Part(const Vertices& vertices) {
    for (idx_t at = 0; at != vertices.size(); ++at) {
      if (points && vertices.IsEmpty(at)) {
        continue;
      }
      for (size_t axis = 0; axis != axes; ++axis) {
        const auto value = vertices.At(axis, at);
        if (!(std::abs(value) < kFarthest)) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG("ST_AsGeobuf can't write the coordinate ", value));
        }
        while (precision != kMost &&
               std::round(value * scale) / scale != value) {
          ++precision;
          scale *= 10;
        }
      }
    }
  }

  void End() noexcept {}

  size_t axes;
  int precision = 0;
  double scale = 1;
  bool points = false;
};

class GeobufWriter {
 public:
  GeobufWriter(size_t axes, double scale) noexcept
    : _scale{scale}, _axes{axes} {}

  void Write(Message& feature, const irs::geo::GeometryRow& shape) {
    _tree.Read(shape);
    Message geometry{feature, Tag(FeatureField::Geometry)};
    Shape(geometry, _tree.Root());
  }

 private:
  void Shape(Message& out, const GeometryTree::Node& node) {
    constexpr std::array<uint32_t, 8> kTypes{0, 0, 2, 4, 1, 3, 5, 6};
    out.AddUint32(Tag(GeometryField::Type),
                  kTypes[static_cast<size_t>(node.Type())]);
    const auto runs = _tree.RunsOf(node);
    switch (node.Type()) {
      case POINT:
      case LINESTRING:
      case MULTIPOINT:
        Lines(out, runs, /*open=*/0);
        break;
      case POLYGON:
        _lengths.clear();
        if (runs.size() != 1) {
          Lengths(runs, 1);
        }
        AddLengths(out);
        Lines(out, runs, /*open=*/1);
        break;
      case MULTILINESTRING:
        _lengths.clear();
        if (runs.size() != 1) {
          Lengths(runs, 0);
        }
        AddLengths(out);
        Lines(out, runs, /*open=*/0);
        break;
      case MULTIPOLYGON:
        Polygons(out, node);
        break;
      default:
        _tree.ForEachChild(node, [&](const GeometryTree::Node& child) {
          Message member{out, Tag(GeometryField::Members)};
          Shape(member, child);
        });
    }
  }

  void Polygons(Message& out, const GeometryTree::Node& node) {
    _rings.clear();
    _lengths.clear();
    _lengths.push_back(node.parts);
    _tree.ForEachChild(node, [&](const GeometryTree::Node& polygon) {
      const auto rings = _tree.RunsOf(polygon);
      _lengths.push_back(static_cast<uint32_t>(rings.size()));
      Lengths(rings, 1);
      _rings.append_range(rings);
    });
    AddLengths(out);
    Lines(out, _rings, /*open=*/1);
  }

  void Lengths(std::span<const Vertices> runs, idx_t open) {
    for (const auto& run : runs) {
      _lengths.push_back(static_cast<uint32_t>(run.size() - open));
    }
  }

  void AddLengths(Message& out) {
    out.AddPackedUint32(Tag(GeometryField::Lengths), _lengths.begin(),
                        _lengths.end());
  }

  void Lines(Message& out, std::span<const Vertices> runs, idx_t open) {
    Message coordinates{out, Tag(GeometryField::Coordinates)};
    for (const auto& run : runs) {
      std::array<int64_t, 3> last{};
      for (idx_t at = 0; at + open < run.size(); ++at) {
        if (run.IsEmpty(at)) {
          continue;
        }
        for (size_t axis = 0; axis != _axes; ++axis) {
          const auto next =
            static_cast<int64_t>(std::round(run.At(axis, at) * _scale));
          coordinates.AddElement(EncodingUtil::ZigZagEncode(next - last[axis]));
          last[axis] = next;
        }
      }
    }
  }

  GeometryTree _tree;
  std::vector<Vertices> _rings;
  std::vector<uint32_t> _lengths;
  double _scale;
  size_t _axes;
};

void WriteGeobuf(const Features& features, const FeatureColumns& columns,
                 std::string& bytes) {
  const auto shape = [&](size_t at) {
    const auto blob = features.shapes[at];
    return irs::geo::GeometryRow{string_t{blob}};
  };
  const auto count = features.shapes.size();
  const size_t axes = count != 0 && features.all_have_height ? 3 : 2;
  PrecisionSink precision{.axes = axes};
  for (size_t at = 0; at != count; ++at) {
    shape(at).Read(precision);
  }
  Message data{bytes};
  for (size_t at = 0; at != columns.kinds.size(); ++at) {
    if (columns.kinds[at] != PropertyKind::Geometry) {
      data.AddString(Tag(DataField::Keys), columns.names[at]);
    }
  }
  if (axes != 2) {
    data.AddUint32(Tag(DataField::Dimensions), static_cast<uint32_t>(axes));
  }
  data.AddUint32(Tag(DataField::Precision),
                 static_cast<uint32_t>(precision.precision));
  if (count == 0) {
    data.AddString(Tag(DataField::Features), "");
    return;
  }
  GeobufWriter writer{axes, precision.scale};
  Message collection{data, Tag(DataField::Features)};
  for (size_t at = 0; at != count; ++at) {
    Message feature{collection, Tag(CollectionField::Features)};
    writer.Write(feature, shape(at));
    bytes.append(features.properties[at]);
  }
}

void FinishGeobuf(Vector& states, AggregateFinalizeInputData& input,
                  Vector& result, idx_t count, idx_t offset) {
  const auto& columns = downCast<GeobufData>(*input.bind_data).columns;
  std::string bytes;
  State::Finish(
    states, result, count, offset,
    [&](const Features* features, StringHeap& heap) -> std::optional<string_t> {
      if (!features) {
        return std::nullopt;
      }
      bytes.clear();
      WriteGeobuf(*features, columns, bytes);
      return heap.AddBlob(bytes);
    });
}

}  // namespace

AggregateFunctionSet StAsgeobufFun::GetFunctions() {
  return State::OfRows(AddFeatures, FinishGeobuf, BindGeobuf,
                       {Text("geom_name")});
}

}  // namespace duckdb
