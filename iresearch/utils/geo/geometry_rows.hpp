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

#include <absl/container/inlined_vector.h>
#include <absl/functional/function_ref.h>

#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <optional>
#include <vector>

#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/shredding.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::geo {

class Vertices {
 public:
  Vertices(const std::array<duckdb::const_data_ptr_t, kAxes>& axes,
           uint32_t stride, duckdb::idx_t size, bool whole = true) noexcept
    : _axes{axes}, _stride{stride}, _whole{whole}, _size{size} {}
  Vertices(const double* xs, const double* ys, duckdb::idx_t size) noexcept
    : Vertices{{reinterpret_cast<duckdb::const_data_ptr_t>(xs),
                reinterpret_cast<duckdb::const_data_ptr_t>(ys)},
               sizeof(double),
               size} {}

  duckdb::idx_t size() const noexcept { return _size; }
  uint32_t Stride() const noexcept { return _stride; }

  bool Has(size_t axis) const noexcept { return _axes[axis] != nullptr; }

  duckdb::const_data_ptr_t DataAt(size_t axis,
                                  duckdb::idx_t vertex) const noexcept {
    return _axes[axis] + vertex * _stride;
  }
  double At(size_t axis, duckdb::idx_t vertex) const noexcept {
    return duckdb::Load<double>(DataAt(axis, vertex));
  }
  const double* Column(size_t axis) const noexcept {
    SDB_ASSERT(_stride == sizeof(double));
    return reinterpret_cast<const double*>(_axes[axis]);
  }
  double X(duckdb::idx_t vertex) const noexcept { return At(0, vertex); }
  double Y(duckdb::idx_t vertex) const noexcept { return At(1, vertex); }

  bool IsEmpty(duckdb::idx_t vertex) const noexcept {
    if (!_whole) {
      return false;
    }
    bool nan = std::isnan(X(vertex)) && std::isnan(Y(vertex));
    for (size_t axis = 2; axis != kAxes; ++axis) {
      nan = nan && (!Has(axis) || std::isnan(At(axis, vertex)));
    }
    return nan;
  }

 private:
  std::array<duckdb::const_data_ptr_t, kAxes> _axes;
  uint32_t _stride;
  bool _whole;
  duckdb::idx_t _size;
};

template<typename Sink>
class BlobStream {
 public:
  BlobStream(const duckdb::string_t& blob, Sink& sink) noexcept
    : _reader{blob.GetData(), static_cast<uint32_t>(blob.GetSize())},
      _sink{&sink} {}

  void Read() {
    if (!ReadShape()) {
      return;
    }
    constexpr size_t kFewLevels = 8;
    absl::InlinedVector<uint32_t, kFewLevels> left{_parts};
    while (!left.empty()) {
      if (left.back() == 0) {
        left.pop_back();
        _sink->End();
        continue;
      }
      --left.back();
      if (ReadShape()) {
        left.push_back(_parts);
      }
    }
  }

 private:
  bool ReadShape() {
    const auto [type, vertex] = _reader.ReadHeader();
    const duckdb::GeometryShape shape{type, vertex};
    const auto width = duckdb::GetDimensions(vertex) * sizeof(double);
    switch (type) {
      case duckdb::GeometryType::POINT:
        _sink->Begin(shape, 1);
        Part(vertex, 1, width);
        break;
      case duckdb::GeometryType::LINESTRING:
        _sink->Begin(shape, 1);
        Line(vertex, width);
        break;
      case duckdb::GeometryType::POLYGON:
        Lines(shape, width, /*headers=*/false);
        break;
      case duckdb::GeometryType::MULTIPOINT: {
        constexpr auto kHeader = duckdb::WKBTypeCode::HEADER_SIZE;
        const auto points = _reader.Read<uint32_t>();
        _sink->Begin(shape, points);
        if (points != 0) {
          _reader.Skip(kHeader);
          Part(vertex, points, kHeader + width, width);
        }
        break;
      }
      case duckdb::GeometryType::MULTILINESTRING:
        Lines(shape, width, /*headers=*/true);
        break;
      default:
        _parts = _reader.Read<uint32_t>();
        _sink->Begin(shape, _parts);
        return true;
    }
    _sink->End();
    return false;
  }

  void Part(duckdb::VertexType vertex, duckdb::idx_t count, size_t stride,
            size_t last) {
    const auto bytes = count == 0 ? 0 : (count - 1) * stride + last;
    const auto* data = duckdb::const_data_ptr_cast(_reader.Reserve(bytes));
    std::array<duckdb::const_data_ptr_t, kAxes> axes{};
    size_t n = 0;
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (HasAxis(vertex, axis)) {
        axes[axis] = data + n++ * sizeof(double);
      }
    }
    _sink->Part(Vertices{axes, static_cast<uint32_t>(stride), count});
  }

  void Part(duckdb::VertexType vertex, duckdb::idx_t count, size_t width) {
    Part(vertex, count, width, width);
  }

  void Line(duckdb::VertexType vertex, size_t width) {
    Part(vertex, _reader.Read<uint32_t>(), width);
  }

  void Lines(duckdb::GeometryShape shape, size_t width, bool headers) {
    const auto lines = _reader.Read<uint32_t>();
    _sink->Begin(shape, lines);
    for (uint32_t line = 0; line != lines; ++line) {
      if (headers) {
        _reader.ReadHeader();
      }
      Line(shape.vertex, width);
    }
  }

  duckdb::WKBReader _reader;
  Sink* _sink;
  uint32_t _parts = 0;
};

struct VertexColumns {
  Vertices View() const noexcept {
    std::array<duckdb::const_data_ptr_t, kAxes> bytes;
    for (size_t axis = 0; axis != kAxes; ++axis) {
      bytes[axis] = duckdb::const_data_ptr_cast(axes[axis]);
    }
    return {bytes, sizeof(double), size};
  }

  std::array<const double*, kAxes> axes;
  duckdb::idx_t size;
};

using AxisValues = std::array<double*, kAxes>;

struct VertexMap {
  duckdb::VertexType axes;
  duckdb::GeometryAxes changed = duckdb::GeometryAxes::None();
  std::array<size_t, kAxes> order{0, 1, 2, 3};
};

struct LineColumns {
  const duckdb::UnifiedVectorFormat& rows;
  duckdb::GeometryType type;
  const duckdb::list_entry_t* parts;
  const duckdb::list_entry_t* lines;
  const double* xs;
  const double* ys;
  bool has_heights;
};

inline duckdb::GeometryShape ShapeOf(const duckdb::string_t& blob) {
  const auto [type, vertex] =
    duckdb::WKBReader{blob.GetData(), static_cast<uint32_t>(blob.GetSize())}
      .ReadHeader();
  return {type, vertex};
}

class GeometryRows {
 public:
  explicit GeometryRows(const duckdb::Vector& rows)
    : _rows{rows.GetVectorType() == duckdb::VectorType::SHREDDED_VECTOR
              ? std::optional<Shapes>{std::in_place, rows}
              : std::nullopt},
      _blobs{_rows ? _rows->parts.others : rows},
      _on_globe{rows.GetType().id() == duckdb::LogicalTypeId::GEOGRAPHY},
      _is_constant{rows.GetVectorType() ==
                   duckdb::VectorType::CONSTANT_VECTOR} {}

  bool IsConstant() const noexcept { return _is_constant; }

  bool IsValid(duckdb::idx_t row) const {
    return (_rows && _rows->HasShape(row)) || _blobs[row].IsValid();
  }

  template<typename Sink>
  void Read(duckdb::idx_t row, Sink& sink) const {
    if (_rows && _rows->HasShape(row)) {
      _rows->Read(row, sink);
    } else {
      BlobStream<Sink>{_blobs[row].GetValueUnsafe(), sink}.Read();
    }
  }

  duckdb::GeometryShape ShapeAt(duckdb::idx_t row) const {
    if (_rows && _rows->HasShape(row)) {
      return _rows->ShapeAt(row);
    }
    return ShapeOf(_blobs[row].GetValueUnsafe());
  }

  std::optional<duckdb::string_t> BlobAt(duckdb::idx_t row) const {
    return _rows && _rows->HasShape(row)
             ? std::nullopt
             : std::optional{_blobs[row].GetValueUnsafe()};
  }

  std::optional<uint32_t> LineVertices(duckdb::idx_t row) const {
    return _rows && _rows->HasShape(row) ? _rows->LineVertices(row)
                                         : std::nullopt;
  }

  uint64_t PlaceOf(duckdb::idx_t row) const {
    if (_rows && _rows->HasShape(row)) {
      return _rows->PlaceOf(row) << 1 | 1;
    }
    const auto blob = _blobs[row].GetValueUnsafe();
    return blob.IsInlined() ? 0
                            : std::bit_cast<uint64_t>(blob.GetPointer()) << 1;
  }

  uint64_t CountVertices(duckdb::idx_t count) const;

  std::optional<duckdb::GeometryShape> OnlyShape() const;

  std::optional<duckdb::GeometryShape> ShapeOfAll() const {
    return _rows && !_rows->arrays.rows.validity.CanHaveNull() ? OnlyShape()
                                                               : std::nullopt;
  }

  const ShapeArrays* Points() const;

  const duckdb::Vector* PointAxis(size_t axis) const;

  std::optional<VertexColumns> AllVertices(
    duckdb::idx_t count, ScratchVector<uint32_t>* ends = nullptr) const;

  bool MapVertices(
    duckdb::idx_t count, duckdb::Vector& result,
    absl::FunctionRef<std::optional<VertexMap>(duckdb::GeometryShape)> plan,
    absl::FunctionRef<void(const VertexColumns&, const AxisValues&)> change)
    const;

  std::optional<LineColumns> Lines() const;

 private:
  struct Span {
    duckdb::idx_t first;
    duckdb::idx_t last;
  };

  using Spans = std::array<Span, kMostLists + 1>;

  struct Shapes {
    explicit Shapes(const duckdb::Vector& rows);

    bool HaveSameAxes() const;

    std::optional<duckdb::Vector> UnwrapPoints(
      const duckdb::LogicalType& type) const;

    std::optional<Spans> SpansOf(duckdb::idx_t count) const;

    duckdb::Vector KindsWith(duckdb::VertexType axes,
                             duckdb::idx_t count) const;

    duckdb::idx_t PlaceOf(duckdb::idx_t row) const {
      return arrays.rows.sel->get_index(row);
    }

    bool HasShape(duckdb::idx_t row) const {
      return arrays.rows.validity.RowIsValid(PlaceOf(row));
    }

    duckdb::GeometryShape ShapeAt(duckdb::idx_t row) const {
      return duckdb::GeometryShape::Of(codes[kinds.sel->get_index(row)]);
    }

    std::optional<uint32_t> LineVertices(duckdb::idx_t row) const {
      const auto type = ShapeAt(row).type;
      if (type == duckdb::GeometryType::POINT ||
          type == duckdb::GeometryType::MULTIPOINT) {
        return std::nullopt;
      }
      const auto parts = arrays.lists[0][arrays.rows.sel->get_index(row)];
      const auto levels = arrays.layout.lists;
      if (levels == 1) {
        return static_cast<uint32_t>(parts.length);
      }
      duckdb::idx_t vertices = 0;
      for (auto part = parts.offset; part != parts.offset + parts.length;
           ++part) {
        const auto lines = arrays.lists[1][part];
        if (levels == 2) {
          vertices += lines.length;
          continue;
        }
        for (auto line = lines.offset; line != lines.offset + lines.length;
             ++line) {
          vertices += arrays.lists[2][line].length;
        }
      }
      return static_cast<uint32_t>(vertices);
    }

    template<typename Sink>
    void Read(duckdb::idx_t row, Sink& sink) const {
      const auto shape = ShapeAt(row);
      const auto own = ListsOf(shape.type);
      const auto* const* lists =
        arrays.lists.data() + (arrays.layout.lists - own);
      const auto at = arrays.Unwrap(arrays.rows.sel->get_index(row), own);
      if (own == 0) {
        sink.Begin(shape, 1);
        Part(shape.vertex, {at, 1}, sink);
        sink.End();
        return;
      }
      const auto parts = lists[0][at];
      switch (shape.type) {
        case duckdb::GeometryType::LINESTRING:
          sink.Begin(shape, 1);
          Part(shape.vertex, parts, sink);
          break;
        case duckdb::GeometryType::MULTIPOINT:
          sink.Begin(shape, static_cast<uint32_t>(parts.length));
          if (parts.length != 0) {
            Part(shape.vertex, parts, sink);
          }
          break;
        case duckdb::GeometryType::MULTIPOLYGON:
          sink.Begin(shape, static_cast<uint32_t>(parts.length));
          for (duckdb::idx_t part = 0; part != parts.length; ++part) {
            Lines({duckdb::GeometryType::POLYGON, shape.vertex},
                  lists[1][parts.offset + part], lists[2], sink);
            sink.End();
          }
          break;
        default:
          Lines(shape, parts, lists[1], sink);
      }
      sink.End();
    }

    template<typename Sink>
    void Lines(duckdb::GeometryShape shape, const duckdb::list_entry_t& of,
               const duckdb::list_entry_t* lines, Sink& sink) const {
      sink.Begin(shape, static_cast<uint32_t>(of.length));
      for (duckdb::idx_t line = 0; line != of.length; ++line) {
        Part(shape.vertex, lines[of.offset + line], sink);
      }
    }

    template<typename Sink>
    void Part(duckdb::VertexType vertex, const duckdb::list_entry_t& vertices,
              Sink& sink) const {
      std::array<duckdb::const_data_ptr_t, kAxes> axes{};
      bool whole = true;
      for (size_t axis = 0; axis != kAxes; ++axis) {
        if (!HasAxis(vertex, axis)) {
          continue;
        }
        if (const auto* const values = arrays.axes[axis]) {
          axes[axis] = duckdb::const_data_ptr_cast(values + vertices.offset);
        } else {
          whole = false;
        }
      }
      sink.Part(Vertices{axes, sizeof(double), vertices.length, whole});
    }

    ShreddedRows parts;
    ShapeArrays arrays;
    duckdb::UnifiedVectorFormat kinds;
    const uint8_t* codes;
  };

  const Shapes* OnlyPoints() const;

  std::optional<Shapes> _rows;
  duckdb::VectorIterator<duckdb::string_t> _blobs;
  mutable std::optional<Shapes> _points;
  mutable bool _looked_for_points = false;
  bool _on_globe;
  bool _is_constant;
};

class RowsByShape {
 public:
  RowsByShape() = default;
  RowsByShape(const GeometryRows& left, const GeometryRows& right,
              duckdb::idx_t count);

  duckdb::idx_t operator[](duckdb::idx_t at) const noexcept {
    return _places.empty() ? at : _places[at] & kRow;
  }

 private:
  static constexpr int kRowBits = 12;
  static constexpr uint64_t kRow = (uint64_t{1} << kRowBits) - 1;

  std::vector<uint64_t> _places;
};

}  // namespace irs::geo
