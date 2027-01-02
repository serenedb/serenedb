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
#include <limits>
#include <optional>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/geo/vertex.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"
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

  std::optional<duckdb::string_t> Blob() const {
    return _rows ? _rows->BlobAt(_row) : std::optional{_blob};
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
class Argument<std::optional<T>> {
 public:
  explicit Argument(const duckdb::Vector& vector) : _values{vector} {}

  static constexpr bool IsValid(duckdb::idx_t) noexcept { return true; }
  std::optional<T> operator[](duckdb::idx_t row) const {
    return _values.IsValid(row) ? std::optional<T>{_values[row]} : std::nullopt;
  }

 private:
  Argument<T> _values;
};

inline duckdb::Vector& OfType(duckdb::VectorType type, duckdb::Vector& result) {
  result.SetVectorType(type);
  return result;
}

template<typename T>
class ResultColumn {
 public:
  ResultColumn(duckdb::Vector& result, duckdb::VectorType type, duckdb::idx_t)
    : _result{OfType(type, result)},
      _values{duckdb::FlatVector::GetDataMutableUnsafe<T>(result)},
      _valid{result.BufferMutable().GetValidityMask()} {}

  void Set(duckdb::idx_t row, const T& value) noexcept { _values[row] = value; }
  void SetNull(duckdb::idx_t row) {
    _valid.SetInvalid(row);
    if constexpr (std::is_same_v<T, duckdb::list_entry_t>) {
      _values[row] = {};
    }
  }
  void Finish(duckdb::idx_t count) {
    duckdb::FlatVector::SetSize(_result, count);
  }

 private:
  duckdb::Vector& _result;
  T* _values;
  duckdb::ValidityMask& _valid;
};

template<>
class ResultColumn<Vertex> {
 public:
  ResultColumn(duckdb::Vector& result, duckdb::VectorType type,
               duckdb::idx_t rows);

  void Set(duckdb::idx_t row, const Vertex& vertex) {
    const duckdb::GeometryShape shape{duckdb::GeometryType::POINT, vertex.axes};
    if (const auto code = shape.Code(); code != _code) [[unlikely]] {
      AddKind(code);
    }
    if (_codes) {
      _codes[row] = _code;
    }
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (_values[axis]) {
        const bool is_empty = vertex.empty && HasAxis(vertex.axes, axis);
        _values[axis][row] =
          is_empty ? std::numeric_limits<double>::quiet_NaN() : vertex.at[axis];
      }
    }
  }
  void SetNull(duckdb::idx_t row) {
    _valid.SetInvalid(row);
    _values[0][row] = 0;
    _values[1][row] = 0;
  }
  void Finish(duckdb::idx_t count);

 private:
  void AddKind(uint8_t code);
  void AddAxis(size_t axis);

  duckdb::Vector& _result;
  duckdb::idx_t _rows;
  duckdb::VectorType _type;
  uint8_t _code = 0;
  uint8_t* _codes = nullptr;
  std::array<double*, kAxes> _values{};
  duckdb::ValidityMask _valid;
  std::array<std::optional<duckdb::Vector>, kAxes> _axes;
  std::optional<duckdb::Vector> _kinds;
};

template<typename... Ts>
struct Fields {
  std::tuple<std::optional<Ts>...> values;
};

template<typename... Ts>
class ResultColumn<Fields<Ts...>> {
 public:
  ResultColumn(duckdb::Vector& result, duckdb::VectorType type,
               duckdb::idx_t rows)
    : ResultColumn{result, type, rows, std::index_sequence_for<Ts...>{}} {}

  void Set(duckdb::idx_t row, const Fields<Ts...>& fields) {
    [&]<size_t... I>(std::index_sequence<I...>) {
      (SetField(std::get<I>(_columns), row, std::get<I>(fields.values)), ...);
    }(std::index_sequence_for<Ts...>{});
  }
  void SetNull(duckdb::idx_t row) {
    _valid.SetInvalid(row);
    Set(row, {});
  }
  void Finish(duckdb::idx_t count) {
    duckdb::FlatVector::SetSize(_result, count);
  }

 private:
  template<size_t... I>
  ResultColumn(duckdb::Vector& result, duckdb::VectorType type,
               duckdb::idx_t rows, std::index_sequence<I...>)
    : _result{OfType(type, result)},
      _valid{result.BufferMutable().GetValidityMask()},
      _columns{ResultColumn<Ts>{duckdb::StructVector::GetEntries(result)[I],
                                type, rows}...} {}

  template<typename T>
  static void SetField(ResultColumn<T>& column, duckdb::idx_t row,
                       const std::optional<T>& value) {
    if (value) {
      column.Set(row, *value);
    } else {
      column.SetNull(row);
    }
  }

  duckdb::Vector& _result;
  duckdb::ValidityMask& _valid;
  std::tuple<ResultColumn<Ts>...> _columns;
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

constexpr auto kAnewEachRow = [](std::span<const duckdb::Vector>, duckdb::idx_t,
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
  constexpr bool kIsAnew =
    std::is_same_v<std::remove_cvref_t<Order>,
                   std::remove_cvref_t<decltype(kAnewEachRow)>>;
  const bool constant = !kIsAnew && AreConstant(args);
  const auto rows = constant ? duckdb::idx_t{1} : count;
  ResultColumn<Result> out{result,
                           constant ? duckdb::VectorType::CONSTANT_VECTOR
                                    : duckdb::VectorType::FLAT_VECTOR,
                           rows};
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
  out.Finish(count);
}

}  // namespace irs::geo
