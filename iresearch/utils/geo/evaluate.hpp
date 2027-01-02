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

#include <absl/algorithm/container.h>

#include <array>
#include <cstdint>
#include <optional>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::geo {

class GeometryRow {
 public:
  GeometryRow(const GeometryRows& rows, duckdb::idx_t row) noexcept
    : _rows{&rows}, _row{row} {}
  explicit GeometryRow(const duckdb::string_t& blob) noexcept : _blob{blob} {}

  template<typename Sink>
  void Read(Sink&& sink) const {
    if (_rows) [[likely]] {
      _rows->Read(_row, sink);
    } else {
      BlobStream{_blob, sink}.Read();
    }
  }

  duckdb::GeometryShape Shape() const {
    return _rows ? _rows->ShapeAt(_row) : ShapeOf(_blob);
  }

  bool IsPoint() const { return Shape().type == duckdb::GeometryType::POINT; }

  bool IsSame(const GeometryRow& other) const {
    SDB_ASSERT(_rows && _rows == other._rows);
    const auto place = _rows->PlaceOf(_row);
    return place != 0 && place == _rows->PlaceOf(other._row);
  }

  std::optional<uint32_t> LineVertices() const {
    return _rows ? _rows->LineVertices(_row) : std::nullopt;
  }

 private:
  const GeometryRows* _rows = nullptr;
  duckdb::idx_t _row = 0;
  duckdb::string_t _blob;
};

struct Vertex {
  std::array<double, kAxes> at{};
  duckdb::VertexType axes = duckdb::VertexType::XY;
  bool empty = true;
};

struct VertexSink {
  void Begin(duckdb::GeometryShape shape, uint32_t) noexcept {
    vertex.axes = shape.vertex;
  }

  void Part(const Vertices& vertices) noexcept {
    vertex.empty = vertices.IsEmpty(0);
    for (size_t axis = 0; axis != kAxes; ++axis) {
      vertex.at[axis] = vertices.Has(axis) ? vertices.At(axis, 0) : 0;
    }
  }

  void End() noexcept {}

  Vertex vertex;
};

inline Vertex PointOf(const GeometryRow& row) {
  SDB_ASSERT(row.IsPoint());
  VertexSink sink;
  row.Read(sink);
  return sink.vertex;
}

template<typename T>
class Argument {
 public:
  explicit Argument(const duckdb::Vector& vector) : _values{vector} {}

  bool IsValid(duckdb::idx_t row) const { return _values[row].IsValid(); }
  T operator[](duckdb::idx_t row) const {
    return _values[row].GetValueUnsafe();
  }

 private:
  duckdb::VectorIterator<T> _values;
};

template<>
class Argument<GeometryRow> {
 public:
  explicit Argument(const duckdb::Vector& vector) : _rows{vector} {}

  const GeometryRows& Rows() const noexcept { return _rows; }

  bool IsValid(duckdb::idx_t row) const { return _rows.IsValid(row); }
  GeometryRow operator[](duckdb::idx_t row) const { return {_rows, row}; }

 private:
  GeometryRows _rows;
};

template<typename T>
T ValueOr(const Argument<T>& argument, duckdb::idx_t row, T otherwise) {
  return argument.IsValid(row) ? argument[row] : otherwise;
}

template<typename T>
class ResultColumn {
 public:
  explicit ResultColumn(duckdb::Vector& result)
    : _values{duckdb::FlatVector::GetDataMutableUnsafe<T>(result)},
      _valid{result.BufferMutable().GetValidityMask()} {}

  void Set(duckdb::idx_t row, const T& value) noexcept { _values[row] = value; }
  void SetNull(duckdb::idx_t row) { _valid.SetInvalid(row); }

 private:
  T* _values;
  duckdb::ValidityMask& _valid;
};

inline bool AreConstant(std::span<const duckdb::Vector> args) {
  return absl::c_all_of(args, [](const duckdb::Vector& arg) {
    return arg.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  });
}

struct InOrder {
  duckdb::idx_t operator[](duckdb::idx_t at) const noexcept { return at; }
};

constexpr auto kInOrder = [](std::span<const duckdb::Vector>, duckdb::idx_t,
                             const auto&...) { return InOrder{}; };

constexpr auto kByShape =
  [](std::span<const duckdb::Vector> args, duckdb::idx_t count,
     const Argument<GeometryRow>& left, const Argument<GeometryRow>& right,
     const auto&...) {
    return AreConstant(args.first(1)) || AreConstant(args.subspan(1, 1))
             ? RowsByShape{}
             : RowsByShape{left.Rows(), right.Rows(), count};
  };

template<typename Result, typename... Arguments, typename Function,
         typename Order = decltype(kInOrder)>
void Evaluate(std::span<const duckdb::Vector> args, duckdb::idx_t count,
              duckdb::Vector& result, Function&& function,
              const Order& order = kInOrder) {
  SDB_ASSERT(args.size() >= sizeof...(Arguments));
  args = args.first(sizeof...(Arguments));
  const bool constant = AreConstant(args);
  result.SetVectorType(constant ? duckdb::VectorType::CONSTANT_VECTOR
                                : duckdb::VectorType::FLAT_VECTOR);
  ResultColumn<Result> out{result};
  const auto rows = constant ? duckdb::idx_t{1} : count;
  [&]<size_t... I>(std::index_sequence<I...>) {
    const std::tuple<Argument<Arguments>...> arguments{args[I]...};
    const auto ordered = order(args, rows, std::get<I>(arguments)...);
    for (duckdb::idx_t at = 0; at != rows; ++at) {
      const auto row = ordered[at];
      if (!(std::get<I>(arguments).IsValid(row) && ...)) {
        out.SetNull(row);
        continue;
      }
      const auto value = function(std::get<I>(arguments)[row]...);
      if constexpr (std::is_same_v<decltype(value), const Result>) {
        out.Set(row, value);
      } else if (value) {
        out.Set(row, *value);
      } else {
        out.SetNull(row);
      }
    }
  }(std::index_sequence_for<Arguments...>{});
  duckdb::FlatVector::SetSize(result, count);
}

}  // namespace irs::geo
