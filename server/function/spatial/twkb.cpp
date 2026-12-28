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

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/geometry_tree.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/string.hpp"
#include "server/formats/byte_cursor.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/function/spatial/functions.hpp"
#include "server/function/spatial/types.hpp"

namespace duckdb {
namespace {

using irs::geo::Argument;
using irs::geo::Columns;
using irs::geo::Evaluate;
using irs::geo::GeometryRow;
using irs::geo::GeometryTree;
using irs::geo::kAxes;
using irs::geo::ShapeWriter;
using irs::geo::ValueOr;
using irs::geo::Vertices;
using enum GeometryType;

constexpr size_t kFewestInLine = 2;
constexpr size_t kFewestInRing = 4;

enum TwkbFlag : uint8_t {
  kWithBox = 1,
  kWithSize = 2,
  kWithIds = 4,
  kWithMoreAxes = 8,
  kIsEmpty = 16,
};

struct TwkbStyle {
  bool operator==(const TwkbStyle&) const = default;

  std::array<int32_t, 3> decimals{};
  bool sizes = false;
  bool boxes = false;
};

struct TwkbItem {
  const GeometryTree* tree;
  int64_t id;
};

class TwkbWriter {
 public:
  void SetStyle(const TwkbStyle& style) {
    constexpr int32_t kMost = 7;
    if (std::abs(int64_t{style.decimals[0]}) > kMost) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("ST_AsTWKB keeps between -7 and 7 decimals of x and y, not ",
                style.decimals[0]));
    }
    _style = style;
    for (size_t axis = 0; axis != kAxes; ++axis) {
      _scale[axis] = std::pow(10.0, style.decimals[axis < 2 ? 0 : axis - 1]);
    }
  }

  std::string_view Write(const GeometryTree& tree) {
    _out.clear();
    Shape(tree, tree.Root());
    return _out;
  }

  std::string_view Write(std::span<const TwkbItem> items) {
    _out.clear();
    const auto first = items[0].tree->Root().shape;
    const bool same =
      first.type <= POLYGON && absl::c_all_of(items, [&](const TwkbItem& item) {
        return item.tree->Root().Type() == first.type;
      });
    for (const auto& item : items) {
      if (item.tree->Root().shape.vertex != first.vertex) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("ST_AsTWKB takes shapes with the same axes"));
      }
    }
    const auto is_empty = [](const TwkbItem& item) {
      return item.tree->IsEmpty(item.tree->Root());
    };
    constexpr uint8_t kToMulti = 3;
    const GeometryShape shape{
      same
        ? static_cast<GeometryType>(static_cast<uint8_t>(first.type) + kToMulti)
        : GEOMETRYCOLLECTION,
      first.vertex};
    const auto start = Begin(shape, absl::c_all_of(items, is_empty), kWithIds);
    if (!start) {
      return _out;
    }
    const bool points = shape.type == MULTIPOINT;
    Count(points ? items.size() - absl::c_count_if(items, is_empty)
                 : items.size());
    for (const auto& item : items) {
      if (!points || !is_empty(item)) {
        Number(item.id);
      }
    }
    if (shape.type == GEOMETRYCOLLECTION) {
      Members([&](auto&& write) {
        for (const auto& item : items) {
          write(*item.tree, item.tree->Root());
        }
      });
      End(*start);
      return _out;
    }
    for (const auto& item : items) {
      const auto runs = item.tree->RunsOf(item.tree->Root());
      if (shape.type == MULTIPOLYGON) {
        Rings(runs);
      } else if (!points) {
        Line(runs.front(), kFewestInLine);
      } else if (!is_empty(item)) {
        Point(runs.front(), 0);
      }
    }
    End(*start);
    return _out;
  }

 private:
  using Position = std::array<int64_t, kAxes>;

  struct Box {
    void Add(const Position& at) noexcept {
      for (size_t axis = 0; axis != kAxes; ++axis) {
        low[axis] = std::min(low[axis], at[axis]);
        high[axis] = std::max(high[axis], at[axis]);
      }
    }

    void Add(const Box& other) noexcept {
      Add(other.low);
      Add(other.high);
    }

    Position low = Filled(std::numeric_limits<int64_t>::max());
    Position high = Filled(std::numeric_limits<int64_t>::min());
  };

  static Position Filled(int64_t value) noexcept {
    Position position;
    position.fill(value);
    return position;
  }

  void Byte(uint8_t value) { _out.push_back(static_cast<char>(value)); }

  void Count(uint64_t count) {
    irs::WriteVarint(count, [&](uint8_t byte) { Byte(byte); });
  }

  void Number(int64_t value) { Count(EncodingUtil::ZigZagEncode(value)); }

  std::optional<size_t> Begin(GeometryShape shape, bool is_empty,
                              uint8_t flags) {
    _axes = {true, true, HasZ(shape.vertex), HasM(shape.vertex)};
    _last = {};
    _box = {};
    const bool more = _axes[2] || _axes[3];
    Byte(static_cast<uint8_t>(static_cast<uint8_t>(shape.type) |
                              EncodingUtil::ZigZagEncode(_style.decimals[0])
                                << 4));
    Byte(static_cast<uint8_t>(
      (more ? kWithMoreAxes : 0) | (_style.sizes ? kWithSize : 0) |
      (is_empty ? kIsEmpty : flags | (_style.boxes ? kWithBox : 0))));
    if (more) {
      MoreAxes();
    }
    if (!is_empty) {
      return _out.size();
    }
    if (_style.sizes) {
      Count(0);
    }
    return std::nullopt;
  }

  void MoreAxes() {
    constexpr int32_t kMost = 7;
    for (size_t axis = 2; axis != kAxes; ++axis) {
      const auto decimals = _style.decimals[axis - 1];
      if (_axes[axis] && (decimals < 0 || decimals > kMost)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("ST_AsTWKB keeps between 0 and 7 decimals of z and m, not ",
                  decimals));
      }
    }
    Byte(static_cast<uint8_t>(_axes[2] | _axes[3] << 1 |
                              (_style.decimals[1] & kMost) << 2 |
                              (_style.decimals[2] & kMost) << 5));
  }

  void End(size_t start) {
    if (!_style.sizes && !_style.boxes) {
      return;
    }
    auto body = _out.substr(start);
    _out.resize(start);
    std::string box;
    if (_style.boxes) {
      std::swap(_out, box);
      for (size_t axis = 0; axis != kAxes; ++axis) {
        if (_axes[axis]) {
          Number(_box.low[axis]);
          Number(_box.high[axis] - _box.low[axis]);
        }
      }
      std::swap(_out, box);
    }
    if (_style.sizes) {
      Count(box.size() + body.size());
    }
    _out.append(box);
    _out.append(body);
  }

  void Shape(const GeometryTree& tree, const GeometryTree::Node& node) {
    StackDepth::Check();
    const auto start = Begin(node.shape, tree.IsEmpty(node), 0);
    if (!start) {
      return;
    }
    const auto runs = tree.RunsOf(node);
    switch (node.Type()) {
      case POINT:
        Point(runs.front(), 0);
        break;
      case LINESTRING:
        Line(runs.front(), kFewestInLine);
        break;
      case POLYGON:
        Rings(runs);
        break;
      case MULTIPOINT:
        Points(runs);
        break;
      case MULTILINESTRING:
        Count(runs.size());
        for (const auto& run : runs) {
          Line(run, kFewestInLine);
        }
        break;
      case MULTIPOLYGON:
        Count(node.parts);
        tree.ForEachChild(node, [&](const GeometryTree::Node& polygon) {
          Rings(tree.RunsOf(polygon));
        });
        break;
      default:
        Count(node.parts);
        Members([&](auto&& write) {
          tree.ForEachChild(
            node, [&](const GeometryTree::Node& child) { write(tree, child); });
        });
    }
    End(*start);
  }

  template<typename ForEach>
  void Members(ForEach&& for_each) {
    const auto axes = _axes;
    Box box;
    for_each([&](const GeometryTree& tree, const GeometryTree::Node& node) {
      Shape(tree, node);
      if (!tree.IsEmpty(node)) {
        box.Add(_box);
      }
    });
    _axes = axes;
    _box = box;
  }

  Position Rounded(const Vertices& vertices, idx_t vertex) const {
    constexpr double kMost = int64_t{1} << 62;
    Position position{};
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (!_axes[axis]) {
        continue;
      }
      const auto value = std::round(vertices.At(axis, vertex) * _scale[axis]);
      if (!(std::abs(value) < kMost)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                        ERR_MSG("ST_AsTWKB can't write the coordinate ",
                                vertices.At(axis, vertex)));
      }
      position[axis] = static_cast<int64_t>(value);
    }
    return position;
  }

  void Move(const Position& to) {
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (_axes[axis]) {
        Number(to[axis] - _last[axis]);
      }
    }
    _last = to;
    _box.Add(to);
  }

  void Point(const Vertices& vertices, idx_t vertex) {
    Move(Rounded(vertices, vertex));
  }

  void Points(std::span<const Vertices> runs) {
    uint64_t count = 0;
    for (const auto& run : runs) {
      for (idx_t at = 0; at != run.size(); ++at) {
        count += !run.IsEmpty(at);
      }
    }
    Count(count);
    for (const auto& run : runs) {
      for (idx_t at = 0; at != run.size(); ++at) {
        if (!run.IsEmpty(at)) {
          Point(run, at);
        }
      }
    }
  }

  void Line(const Vertices& vertices, size_t fewest) {
    _line.clear();
    auto last = _last;
    for (idx_t at = 0; at != vertices.size(); ++at) {
      const auto position = Rounded(vertices, at);
      const auto rest = vertices.size() - at - 1;
      if (position == last && at != 0 && _line.size() + rest >= fewest) {
        continue;
      }
      _line.push_back(position);
      last = position;
    }
    Count(_line.size());
    for (const auto& position : _line) {
      Move(position);
    }
  }

  void Rings(std::span<const Vertices> rings) {
    Count(rings.size());
    for (const auto& ring : rings) {
      Line(ring, kFewestInRing);
    }
  }

  std::string _out;
  std::vector<Position> _line;
  TwkbStyle _style;
  std::array<double, kAxes> _scale{};
  std::array<bool, kAxes> _axes{};
  Position _last{};
  Box _box;
};

class TwkbStyles {
 public:
  explicit TwkbStyles(std::span<const Vector> args, const LogicalType& shape)
    : _plane{args[0]},
      _z{args[1]},
      _m{args[2]},
      _sizes{args[3]},
      _boxes{args[4]} {
    const auto* crs = GeoType::GetCRS(shape);
    constexpr int32_t kForDegrees = 5;
    _of_plane =
      crs && crs->GetSrid() != 0 && !crs->IsProjected() ? kForDegrees : 0;
  }

  TwkbStyle operator[](idx_t row) const {
    return {.decimals = {ValueOr(_plane, row, _of_plane), ValueOr(_z, row, 0),
                         ValueOr(_m, row, 0)},
            .sizes = ValueOr(_sizes, row, false),
            .boxes = ValueOr(_boxes, row, false)};
  }

 private:
  Argument<int32_t> _plane;
  Argument<int32_t> _z;
  Argument<int32_t> _m;
  Argument<bool> _sizes;
  Argument<bool> _boxes;
  int32_t _of_plane;
};

template<typename OnRow>
void WriteRows(DataChunk& args, Vector& result, OnRow&& on_row) {
  const bool constant = irs::geo::AreConstant(ArgumentsOf(args));
  result.SetVectorType(constant ? VectorType::CONSTANT_VECTOR
                                : VectorType::FLAT_VECTOR);
  irs::geo::ResultColumn<string_t> out{result};
  auto& heap = StringVector::GetStringHeap(result);
  const auto rows = constant ? idx_t{1} : args.size();
  for (idx_t row = 0; row != rows; ++row) {
    const std::optional<std::string_view> bytes = on_row(row);
    if (bytes) {
      out.Set(row, heap.AddBlob({bytes->data(), bytes->size()}));
    } else {
      out.SetNull(row);
    }
  }
  FlatVector::SetSize(result, args.size());
}

void AsTwkb(DataChunk& args, ExpressionState&, Vector& result) {
  const auto arguments = ArgumentsOf(args);
  const Argument<GeometryRow> shapes{arguments[0]};
  const TwkbStyles styles{arguments.subspan(1), arguments[0].GetType()};
  TwkbWriter writer;
  GeometryTree tree;
  WriteRows(args, result, [&](idx_t row) -> std::optional<std::string_view> {
    if (!shapes.IsValid(row)) {
      return std::nullopt;
    }
    writer.SetStyle(styles[row]);
    tree.Read(shapes[row]);
    return writer.Write(tree);
  });
}

void ListAsTwkb(DataChunk& args, ExpressionState&, Vector& result) {
  const auto arguments = ArgumentsOf(args);
  const Argument<list_entry_t> shape_lists{arguments[0]};
  const Argument<list_entry_t> id_lists{arguments[1]};
  const auto& children = ListVector::GetChild(arguments[0]);
  const Argument<GeometryRow> shapes{children};
  const Argument<int64_t> ids{ListVector::GetChild(arguments[1])};
  const TwkbStyles styles{arguments.subspan(2), children.GetType()};
  TwkbWriter writer;
  std::vector<GeometryTree> trees;
  std::vector<TwkbItem> items;
  WriteRows(args, result, [&](idx_t row) -> std::optional<std::string_view> {
    if (!shape_lists.IsValid(row) || !id_lists.IsValid(row)) {
      return std::nullopt;
    }
    const auto shape_list = shape_lists[row];
    const auto id_list = id_lists[row];
    if (shape_list.length != id_list.length) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("ST_AsTWKB has ", shape_list.length,
                              " shapes and ", id_list.length, " ids"));
    }
    if (trees.size() < shape_list.length) {
      trees.resize(shape_list.length);
    }
    items.clear();
    for (idx_t at = 0; at != shape_list.length; ++at) {
      const auto shape = shape_list.offset + at;
      const auto id = id_list.offset + at;
      if (shapes.IsValid(shape) && ids.IsValid(id)) {
        auto& tree = trees[at];
        tree.Read(shapes[shape]);
        items.push_back({.tree = &tree, .id = ids[id]});
      }
    }
    if (items.empty()) {
      return std::nullopt;
    }
    writer.SetStyle(styles[row]);
    return writer.Write(items);
  });
}

struct TwkbErrors {
  [[noreturn]] IRS_NO_INLINE static void Throw(std::string_view what) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("invalid TWKB: ", what));
  }
};

class TwkbReader {
 public:
  explicit TwkbReader(ShapeWriter& writer) noexcept : _writer{writer} {}

  void Read(std::string_view bytes) {
    _cursor = {const_data_ptr_cast(bytes.data()), bytes.size()};
    Shape(std::nullopt);
  }

 private:
  void Shape(std::optional<VertexType> wanted) {
    StackDepth::Check();
    const auto header = _cursor.ReadByte();
    const auto type = static_cast<GeometryType>(header & 0xf);
    if (type == INVALID || type > GEOMETRYCOLLECTION) {
      TwkbErrors::Throw("a shape has an unknown type");
    }
    const auto flags = _cursor.ReadByte();
    const auto axes = Axes(flags, header >> 4);
    if (wanted && axes != *wanted) {
      TwkbErrors::Throw("a member has other axes than its collection");
    }
    if ((flags & kWithSize) != 0) {
      _cursor.CheckCount(_cursor.ReadVarint());
    }
    const GeometryShape shape{type, axes};
    if ((flags & kIsEmpty) != 0) {
      _writer.Empty(shape);
      return;
    }
    if ((flags & kWithBox) != 0) {
      for (size_t number = 0; number != 2 * _width; ++number) {
        _cursor.SkipVarint();
      }
    }
    _last = {};
    Body(shape, (flags & kWithIds) != 0);
    _writer.End();
  }

  VertexType Axes(uint8_t flags, uint8_t decimals) {
    _divide = {};
    _multiply = Ones();
    const auto plane =
      EncodingUtil::ZigZagDecode(static_cast<uint32_t>(decimals));
    for (size_t axis = 0; axis != 2; ++axis) {
      _divide[axis] = std::pow(10.0, std::max(plane, 0));
      _multiply[axis] = std::pow(10.0, std::max(-plane, 0));
    }
    const auto more = (flags & kWithMoreAxes) != 0 ? _cursor.ReadByte() : 0;
    const bool has_z = (more & 1) != 0;
    const bool has_m = (more & 2) != 0;
    _divide[2] = std::pow(10.0, (more >> 2) & 7);
    _divide[3] = std::pow(10.0, (more >> 5) & 7);
    _axes = {true, true, has_z, has_m};
    _width = 2 + has_z + has_m;
    return has_z ? (has_m ? VertexType::XYZM : VertexType::XYZ)
                 : (has_m ? VertexType::XYM : VertexType::XY);
  }

  static std::array<double, kAxes> Ones() noexcept { return {1, 1, 1, 1}; }

  uint32_t Count() {
    return static_cast<uint32_t>(_cursor.CheckCount(_cursor.ReadVarint()));
  }

  uint32_t Begin(GeometryShape shape, bool with_ids) {
    const auto count = Count();
    _writer.Begin(shape, count);
    if (with_ids) {
      for (uint32_t id = 0; id != count; ++id) {
        _cursor.SkipVarint();
      }
    }
    return count;
  }

  void Body(GeometryShape shape, bool with_ids) {
    switch (shape.type) {
      case POINT:
        _writer.Begin(shape, 1);
        Run(1);
        _writer.Part(_vertices.View());
        break;
      case LINESTRING:
        _writer.Begin(shape, 1);
        Line();
        break;
      case POLYGON:
        Rings(shape);
        break;
      case MULTIPOINT:
        Run(Begin(shape, with_ids));
        _writer.Part(_vertices.View());
        break;
      case MULTILINESTRING:
        for (auto rest = Begin(shape, with_ids); rest != 0; --rest) {
          Line();
        }
        break;
      case MULTIPOLYGON:
        for (auto rest = Begin(shape, with_ids); rest != 0; --rest) {
          Rings({POLYGON, shape.vertex});
          _writer.End();
        }
        break;
      default:
        for (auto rest = Begin(shape, with_ids); rest != 0; --rest) {
          Shape(shape.vertex);
        }
    }
  }

  void Run(uint32_t count) {
    if (count > _cursor.Remaining() / _width) {
      TwkbErrors::Throw("a list claims more elements than its bytes hold");
    }
    _vertices.Clear();
    _vertices.Resize(count);
    for (uint32_t at = 0; at != count; ++at) {
      for (size_t axis = 0; axis != kAxes; ++axis) {
        if (!_axes[axis]) {
          _vertices.Axis(axis)[at] = 0;
          continue;
        }
        _last[axis] += static_cast<uint64_t>(
          EncodingUtil::ZigZagDecode(_cursor.ReadVarint()));
        _vertices.Axis(axis)[at] =
          static_cast<double>(static_cast<int64_t>(_last[axis])) *
          _multiply[axis] / _divide[axis];
      }
    }
  }

  void Line() {
    const auto count = Count();
    if (count == 1) {
      TwkbErrors::Throw("a line has only one position");
    }
    Run(count);
    _writer.Part(_vertices.View());
  }

  void Rings(GeometryShape shape) {
    const auto rings = Count();
    _writer.Begin(shape, rings);
    for (uint32_t ring = 0; ring != rings; ++ring) {
      Run(Count());
      const auto size = _vertices.size();
      if (size != 0 && !IsClosed()) {
        _vertices.Add(Columns::At(_vertices.View(), 0));
      }
      if (_vertices.size() < kFewestInRing) {
        TwkbErrors::Throw("a ring has fewer than 4 positions");
      }
      _writer.Part(_vertices.View());
    }
  }

  bool IsClosed() noexcept {
    const auto last = _vertices.size() - 1;
    for (size_t axis = 0; axis != 3; ++axis) {
      const auto* values = _vertices.Axis(axis);
      if (values[0] != values[last]) {
        return false;
      }
    }
    return true;
  }

  ShapeWriter& _writer;
  ByteCursor<TwkbErrors> _cursor;
  Columns _vertices;
  std::array<uint64_t, kAxes> _last{};
  std::array<double, kAxes> _multiply{};
  std::array<double, kAxes> _divide{};
  std::array<bool, kAxes> _axes{};
  size_t _width = 2;
};

void FromTwkb(DataChunk& args, ExpressionState&, Vector& result) {
  ShapeWriter writer{StringVector::GetStringHeap(result)};
  TwkbReader reader{writer};
  Evaluate<string_t, string_t>(ArgumentsOf(args), args.size(), result,
                               [&](const string_t& bytes) {
                                 reader.Read(bytes.AsView());
                                 return writer.Finish();
                               });
}

ScalarFunction WriterOf(std::vector<GeoParameter> parameters,
                        scalar_function_t execute) {
  for (const auto* name : {"prec", "prec_z", "prec_m"}) {
    parameters.push_back(
      {name, LogicalType::INTEGER, Value{LogicalType::INTEGER}});
  }
  for (const auto* name : {"with_sizes", "with_boxes"}) {
    parameters.push_back(
      {name, LogicalType::BOOLEAN, Value{LogicalType::BOOLEAN}});
  }
  auto function = MakeGeoFunction(parameters, LogicalType::BLOB, execute,
                                  GeoTypes::PropagateCRS);
  function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return function;
}

}  // namespace

ScalarFunctionSet StAstwkbFun::GetFunctions() {
  ScalarFunctionSet set;
  set.AddFunction(WriterOf({{"geom", LogicalType::GEOMETRY()}}, AsTwkb));
  set.AddFunction(
    WriterOf({{"geoms", LogicalType::LIST(LogicalType::GEOMETRY())},
              {"ids", LogicalType::LIST(LogicalType::BIGINT)}},
             ListAsTwkb));
  return set;
}

ScalarFunction StGeomfromtwkbFun::GetFunction() {
  return MakeGeoFunction(
    std::array<GeoParameter, 1>{{{"twkb", LogicalType::BLOB}}},
    LogicalType::GEOMETRY(), FromTwkb);
}

}  // namespace duckdb
