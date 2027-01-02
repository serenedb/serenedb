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

#include "iresearch/utils/geo/shredding.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/shredded.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"

namespace irs::geo {
namespace {

using duckdb::GeometryLayout;
using duckdb::GeometryShape;
using duckdb::GeometryType;
using duckdb::idx_t;
using duckdb::list_entry_t;
using duckdb::VertexType;

constexpr std::array<std::string_view, kAxes> kAxisNames = {"x", "y", "z", "m"};
constexpr uint8_t kAxisSets = 1 << kAxes;
constexpr auto kHeaderSize = duckdb::WKBTypeCode::HEADER_SIZE;
constexpr idx_t kPartSize = kHeaderSize + sizeof(uint32_t);
constexpr idx_t kVertexStep = 4;
constexpr idx_t kMostWrittenAhead = kVertexStep * kAxes * sizeof(double);

constexpr auto kShapeCodes = [] {
  using enum GeometryType;
  using enum VertexType;
  std::array<uint8_t, 24> codes{};
  size_t n = 0;
  for (const auto vertex : {XY, XYZ, XYM, XYZM}) {
    for (const auto type : {POINT, POLYGON, MULTIPOLYGON, LINESTRING,
                            MULTILINESTRING, MULTIPOINT}) {
      codes[n++] = GeometryShape{type, vertex}.Code();
    }
  }
  return codes;
}();

template<typename CodeAt, typename OnShape, typename OnNone>
void ForEachShape(idx_t count, CodeAt&& code_at, OnShape&& on_shape,
                  OnNone&& on_none) {
  for (idx_t row = 0; row != count;) {
    const uint8_t code = code_at(row);
    if (code == 0) {
      on_none(row++);
      continue;
    }
    Resolve<ArrayAxis<kShapeCodes>>(code, [&]<uint8_t CODE> {
      do {
        on_shape.template operator()<GeometryShape::Of(CODE)>(row++);
        for (; row != count && code_at(row) == 0; ++row) {
          on_none(row);
        }
      } while (row != count && code_at(row) == CODE);
    });
  }
}

template<VertexType VERTEX, typename T>
auto AxesOf(const std::array<T*, kAxes>& axes, idx_t first) noexcept {
  std::array<T*, duckdb::GetDimensions(VERTEX)> own;
  size_t n = 0;
  for (size_t axis = 0; axis != kAxes; ++axis) {
    if (HasAxis(VERTEX, axis)) {
      own[n++] = axes[axis] + first;
    }
  }
  return own;
}

class ShapeWriter {
 public:
  struct Level {
    idx_t lists = 0;
    idx_t elements = 0;
  };

  struct Place {
    std::array<Level, kMostLists + 1> levels;
    idx_t vertices = 0;
  };

  ShapeWriter(duckdb::Vector& shapes, GeometryLayout layout, idx_t rows)
    : _shapes{&shapes}, _layout{layout} {
    _at.levels[0].lists = rows;
    _at.vertices = rows;
    auto* vector = &shapes;
    for (uint8_t level = 0; level != _layout.lists; ++level) {
      _vectors[level] = vector;
      _at.vertices = duckdb::ListVector::GetListSize(*vector);
      _at.levels[level].elements = _at.vertices;
      _at.levels[level + 1].lists = _at.vertices;
      vector = &duckdb::ListVector::GetChildMutable(*vector);
    }
    FindMemory();
  }

  uint8_t Lists() const noexcept { return _layout.lists; }
  const Place& At() const noexcept { return _at; }
  void GoBack(const Place& place) noexcept { _at = place; }

  void Reserve(idx_t vertices) {
    if (_layout.lists != 0) {
      MakeRoom(_layout.lists - 1, _at.vertices + vertices);
    }
  }

  void Push(size_t level, idx_t count) {
    auto& at = _at.levels[level];
    const auto end = at.elements + count;
    if (end > _room[level]) [[unlikely]] {
      MakeRoom(level, end);
    }
    _entries[level][at.lists++] = {at.elements, count};
    at.elements = end;
  }

  void AddNull() {
    if (_layout.lists != 0) {
      duckdb::FlatVector::SetNull(*_shapes, _at.levels[0].lists, true);
      Push(0, 0);
    } else {
      duckdb::FlatVector::SetNull(*_shapes, _at.vertices++, true);
    }
  }

  template<VertexType VERTEX>
  void Vertices(duckdb::const_data_ptr_t from, idx_t count) {
    constexpr size_t kWidth = duckdb::GetDimensions(VERTEX);
    const auto to = AxesOf<VERTEX>(_axes, _at.vertices);
    for (idx_t i = 0; i != count; ++i) {
      for (size_t axis = 0; axis != kWidth; ++axis) {
        to[axis][i] =
          duckdb::Load<double>(from + (i * kWidth + axis) * sizeof(double));
      }
    }
    FillOthers<VERTEX>(count);
  }

  template<VertexType VERTEX>
  void Vertices(const std::array<const double*, kAxes>& from, idx_t first,
                idx_t count) {
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (HasAxis(VERTEX, axis)) {
        std::copy_n(from[axis] + first, count, _axes[axis] + _at.vertices);
      }
    }
    FillOthers<VERTEX>(count);
  }

  void Finish(idx_t rows) {
    for (uint8_t level = 0; level != _layout.lists; ++level) {
      duckdb::ListVector::SetListSize(*_vectors[level],
                                      _at.levels[level].elements);
    }
    duckdb::FlatVector::SetSize(*_shapes, rows);
  }

 private:
  void FindMemory() {
    auto* vector = _shapes;
    for (uint8_t level = 0; level != _layout.lists; ++level) {
      _entries[level] =
        duckdb::FlatVector::GetDataMutable<list_entry_t>(*vector);
      vector = &duckdb::ListVector::GetChildMutable(*vector);
      _room[level] = duckdb::FlatVector::GetCapacity(*vector);
    }
    auto entry = duckdb::StructVector::GetEntries(*vector).begin();
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (HasAxis(_layout.vertex, axis)) {
        _axes[axis] = duckdb::FlatVector::GetDataMutable<double>(*entry++);
      }
    }
  }

  IRS_NO_INLINE void MakeRoom(size_t level, idx_t elements) {
    duckdb::ListVector::Reserve(*_vectors[level], elements);
    FindMemory();
  }

  template<VertexType VERTEX>
  void FillOthers(idx_t count) {
    for (size_t axis = 2; axis != kAxes; ++axis) {
      if (_axes[axis] && !HasAxis(VERTEX, axis)) {
        std::fill_n(_axes[axis] + _at.vertices, count, 0.0);
      }
    }
    _at.vertices += count;
  }

  duckdb::Vector* _shapes;
  GeometryLayout _layout;
  Place _at;
  std::array<list_entry_t*, kMostLists> _entries{};
  std::array<idx_t, kMostLists> _room{};
  std::array<double*, kAxes> _axes{};
  std::array<duckdb::Vector*, kMostLists> _vectors{};
};

duckdb::GeometryAxes AxesOf(const duckdb::LogicalType& vertex) {
  auto axes = duckdb::GeometryAxes::None();
  for (const auto& [name, _] : duckdb::StructType::GetChildTypes(vertex)) {
    const auto axis = absl::c_find(kAxisNames, name.GetIdentifierName());
    if (axis != kAxisNames.end()) {
      axes |= duckdb::GeometryAxes::Of(
        static_cast<size_t>(axis - kAxisNames.begin()));
    }
  }
  return axes;
}

uint8_t CodeOf(const duckdb::string_t& blob) noexcept {
  const auto prefix =
    duckdb::Load<uint32_t>(duckdb::const_data_ptr_cast(blob.GetPrefix()));
  const auto type = (prefix >> 8) % 1000;
  const auto vertex = (prefix >> 8) / 1000;
  if ((prefix & 0xFF) != 1 ||
      type - 1 >= std::to_underlying(GeometryType::MULTIPOLYGON) ||
      vertex > std::to_underlying(VertexType::XYZM)) {
    return 0;
  }
  return GeometryShape{GeometryType{static_cast<uint8_t>(type)},
                       VertexType{static_cast<uint8_t>(vertex)}}
    .Code();
}

template<GeometryShape SHAPE>
class BlobReader {
 public:
  BlobReader(const duckdb::string_t& blob, ShapeWriter& out) noexcept
    : _pos{duckdb::const_data_ptr_cast(blob.GetData())},
      _end{_pos + blob.GetSize()},
      _out{&out} {}

  bool Read(size_t level) { return Shape<SHAPE.type>(level) && _pos == _end; }

 private:
  static constexpr idx_t kVertexSize =
    duckdb::GetDimensions(SHAPE.vertex) * sizeof(double);

  template<GeometryType TYPE>
  bool Shape(size_t level) {
    if (!Fits(1, kHeaderSize) || duckdb::Load<uint8_t>(_pos) != 1 ||
        duckdb::Load<uint32_t>(_pos + sizeof(uint8_t)) !=
          duckdb::WKBTypeCode::Encode(TYPE, SHAPE.vertex)) {
      return false;
    }
    _pos += kHeaderSize;
    if constexpr (TYPE == GeometryType::POINT) {
      return Vertices(1);
    } else if constexpr (TYPE == GeometryType::LINESTRING) {
      return Line(level);
    } else {
      uint32_t parts;
      if (!Count(parts) || !Fits(parts, sizeof(uint32_t))) {
        return false;
      }
      _out->Push(level, parts);
      for (uint32_t part = 0; part != parts; ++part) {
        if constexpr (TYPE == GeometryType::POLYGON) {
          if (!Line(level + 1)) {
            return false;
          }
        } else if (!Shape<PartOf(TYPE)>(level + 1)) {
          return false;
        }
      }
      return true;
    }
  }

  bool Line(size_t level) {
    uint32_t count;
    if (!Count(count) || !Fits(count, kVertexSize)) {
      return false;
    }
    _out->Push(level, count);
    return Vertices(count);
  }

  bool Vertices(uint32_t count) {
    if (!Fits(count, kVertexSize)) {
      return false;
    }
    _out->template Vertices<SHAPE.vertex>(_pos, count);
    _pos += count * kVertexSize;
    return true;
  }

  bool Count(uint32_t& count) {
    if (!Fits(1, sizeof(uint32_t))) {
      return false;
    }
    count = duckdb::Load<uint32_t>(_pos);
    _pos += sizeof(uint32_t);
    return true;
  }

  bool Fits(idx_t count, idx_t size) const noexcept {
    return count <= static_cast<idx_t>(_end - _pos) / size;
  }

  duckdb::const_data_ptr_t _pos;
  duckdb::const_data_ptr_t _end;
  ShapeWriter* _out;
};

using Lists = const list_entry_t* const*;

template<GeometryShape SHAPE>
class ArrayReader {
 public:
  ArrayReader(const ShapeArrays& arrays, ShapeWriter& out) noexcept
    : _axes{&arrays.axes}, _out{&out} {}

  template<GeometryType TYPE = SHAPE.type>
  void Read(Lists lists, idx_t at, size_t level) {
    if constexpr (TYPE == GeometryType::POINT) {
      Vertices(at, 1);
    } else {
      const auto parts = lists[0][at];
      _out->Push(level, parts.length);
      if constexpr (ListsOf(TYPE) == 1) {
        Vertices(parts.offset, parts.length);
      } else {
        constexpr auto kPart =
          ListsOf(TYPE) == 2 ? GeometryType::LINESTRING : PartOf(TYPE);
        for (idx_t part = parts.offset; part != parts.offset + parts.length;
             ++part) {
          Read<kPart>(lists + 1, part, level + 1);
        }
      }
    }
  }

 private:
  void Vertices(idx_t first, idx_t count) {
    _out->template Vertices<SHAPE.vertex>(*_axes, first, count);
  }

  const std::array<const double*, kAxes>* _axes;
  ShapeWriter* _out;
};

struct PartPrefix {
  uint32_t type = 0;
  uint8_t header_size = 0;
  uint8_t count_size = 0;
};

using PartPrefixes = std::array<PartPrefix, kMostLists + 1>;

consteval PartPrefixes PrefixesOf(GeometryShape shape, uint8_t lists) noexcept {
  PartPrefixes prefixes{};
  const auto add_header = [&](size_t level, GeometryType type) {
    prefixes[level].type = duckdb::WKBTypeCode::Encode(type, shape.vertex);
    prefixes[level].header_size = kHeaderSize;
  };
  add_header(0, shape.type);
  auto type = shape.type;
  for (size_t level = lists - ListsOf(type); level != lists; ++level) {
    prefixes[level].count_size = sizeof(uint32_t);
    type = PartOf(type);
    if (type != GeometryType::INVALID) {
      add_header(level + 1, type);
    }
  }
  return prefixes;
}

constexpr size_t kCodes = std::ranges::max(kShapeCodes) + 1;

constexpr auto kPrefixes = [] {
  std::array<std::array<PartPrefixes, kCodes>, kMostLists + 1> prefixes{};
  for (uint8_t lists = 0; lists <= kMostLists; ++lists) {
    for (const auto code : kShapeCodes) {
      const auto shape = GeometryShape::Of(code);
      if (ListsOf(shape.type) <= lists) {
        prefixes[lists][code] = PrefixesOf(shape, lists);
      }
    }
  }
  return prefixes;
}();

template<VertexType VERTEX, uint32_t LISTS>
class BlobWriter {
 public:
  BlobWriter(const ShapeArrays& arrays, std::vector<double>& zeros)
    : _lists{arrays.lists},
      _axes{AxesOf<VERTEX>(arrays.axes, 0)},
      _vertices{arrays.vertices} {
    for (auto& axis : _axes) {
      if (!axis) {
        zeros.resize(_vertices);
        axis = zeros.data();
      }
    }
  }

  IRS_FORCE_INLINE duckdb::data_ptr_t Write(const PartPrefixes& prefixes,
                                            idx_t at,
                                            duckdb::data_ptr_t out) const {
    return Part<0>(prefixes, at, out);
  }

 private:
  static constexpr size_t kWidth = duckdb::GetDimensions(VERTEX);
  static constexpr idx_t kVertexSize = kWidth * sizeof(double);

  template<uint32_t LEVEL>
  IRS_FORCE_INLINE duckdb::data_ptr_t Part(const PartPrefixes& prefixes,
                                           idx_t at,
                                           duckdb::data_ptr_t out) const {
    const auto& prefix = prefixes[LEVEL];
    duckdb::Store<uint8_t>(1, out);
    duckdb::Store<uint32_t>(prefix.type, out + sizeof(uint8_t));
    out += prefix.header_size;
    if constexpr (LEVEL == LISTS) {
      return Vertex(at, out);
    } else {
      const auto parts = _lists[LEVEL][at];
      duckdb::Store<uint32_t>(static_cast<uint32_t>(parts.length), out);
      out += prefix.count_size;
      if (LEVEL + 1 == LISTS && prefixes[LISTS].header_size == 0) {
        return Vertices(parts, out);
      }
      for (idx_t part = 0; part != parts.length; ++part) {
        out = Part<LEVEL + 1>(prefixes, parts.offset + part, out);
      }
      return out;
    }
  }

  IRS_FORCE_INLINE duckdb::data_ptr_t Vertices(const list_entry_t& line,
                                               duckdb::data_ptr_t out) const {
    auto* const end = out + line.length * kVertexSize;
    auto at = line.offset;
    const auto last = at + line.length;
    if (last + kVertexStep <= _vertices) {
      for (; at < last; at += kVertexStep) {
        for (idx_t i = 0; i != kVertexStep; ++i) {
          out = Vertex(at + i, out);
        }
      }
    } else {
      for (; at != last; ++at) {
        out = Vertex(at, out);
      }
    }
    return end;
  }

  IRS_FORCE_INLINE duckdb::data_ptr_t Vertex(idx_t at,
                                             duckdb::data_ptr_t out) const {
    for (size_t axis = 0; axis != kWidth; ++axis) {
      duckdb::Store<double>(_axes[axis][at], out + axis * sizeof(double));
    }
    return out + kVertexSize;
  }

  std::array<const list_entry_t*, kMostLists> _lists;
  std::array<const double*, kWidth> _axes;
  idx_t _vertices;
};

duckdb::string_t BlobOf(duckdb::const_data_ptr_t begin,
                        duckdb::const_data_ptr_t end) noexcept {
  return {duckdb::const_char_ptr_cast(begin),
          static_cast<uint32_t>(end - begin)};
}

template<VertexType VERTEX, uint32_t LISTS>
void WriteAlike(const ShapeArrays& arrays, uint8_t code, idx_t count,
                std::vector<double>& zeros, duckdb::string_t* to,
                duckdb::data_ptr_t out) {
  const BlobWriter<VERTEX, LISTS> shapes{arrays, zeros};
  const auto prefixes = kPrefixes[LISTS][code];
  const auto* const sel = arrays.rows.sel->data();
  for (idx_t row = 0; row != count; ++row) {
    auto* const end = shapes.Write(prefixes, sel ? idx_t{sel[row]} : row, out);
    to[row] = BlobOf(out, end);
    out = end;
  }
}

class BlobRows {
 public:
  explicit BlobRows(const duckdb::Vector& blobs)
    : _source{&blobs}, _blobs{blobs} {}

  uint8_t CodeAt(idx_t row) const {
    const auto blob = _blobs[row];
    return blob.IsValid() ? CodeOf(blob.GetValueUnsafe()) : uint8_t{0};
  }

  const duckdb::string_t* Other(idx_t row) const {
    const auto blob = _blobs[row];
    return blob.IsValid() ? &blob.GetValueUnsafe() : nullptr;
  }

  template<GeometryShape SHAPE>
  bool Read(idx_t row, ShapeWriter& out, size_t level) const {
    return BlobReader<SHAPE>{_blobs[row].GetValueUnsafe(), out}.Read(level);
  }

  void ShareHeap(duckdb::Vector& others) const {
    duckdb::StringVector::AddHeapReference(others, *_source);
  }

 private:
  const duckdb::Vector* _source;
  duckdb::VectorIterator<duckdb::string_t> _blobs;
};

class ArrayRows {
 public:
  explicit ArrayRows(const ShreddedRows& rows)
    : _arrays{rows.shapes},
      _others{rows.others},
      _one_kind{rows.kinds.GetVectorType() ==
                duckdb::VectorType::CONSTANT_VECTOR} {
    rows.kinds.ToUnifiedFormat(_kinds);
    _codes = duckdb::UnifiedVectorFormat::GetData<uint8_t>(_kinds);
  }

  idx_t IndexOf(idx_t row) const { return _arrays.rows.sel->get_index(row); }

  bool IsValid(idx_t row) const {
    return _arrays.rows.validity.RowIsValid(IndexOf(row));
  }

  uint8_t CodeAt(idx_t row) const {
    return IsValid(row) ? _codes[_kinds.sel->get_index(row)] : uint8_t{0};
  }

  bool HaveOneKind() const noexcept { return _one_kind; }

  VertexType VertexOf(idx_t count) const {
    uint8_t vertex = 0;
    for (idx_t row = 0; row != (_one_kind ? 1 : count); ++row) {
      vertex |= std::to_underlying(
        GeometryShape::Of(_codes[_kinds.sel->get_index(row)]).vertex);
    }
    return VertexType{vertex};
  }

  const duckdb::string_t* Other(idx_t row) const { return _others.Other(row); }

  const list_entry_t& ListAt(idx_t row) const {
    return _arrays.lists[0][IndexOf(row)];
  }

  template<GeometryShape SHAPE>
  idx_t At(idx_t row) const {
    return _arrays.Unwrap(IndexOf(row), ListsOf(SHAPE.type));
  }

  template<GeometryShape SHAPE>
  bool Read(idx_t row, ShapeWriter& out, size_t level) const {
    const auto* lists =
      _arrays.lists.data() + (_arrays.layout.lists - ListsOf(SHAPE.type));
    ArrayReader<SHAPE>{_arrays, out}.Read(lists, At<SHAPE>(row), level);
    return true;
  }

  void ShareHeap(duckdb::Vector& others) const { _others.ShareHeap(others); }

  const ShapeArrays& Arrays() const noexcept { return _arrays; }

 private:
  ShapeArrays _arrays;
  BlobRows _others;
  duckdb::UnifiedVectorFormat _kinds;
  const uint8_t* _codes;
  bool _one_kind;
};

class ChosenRows {
 public:
  ChosenRows(std::span<const duckdb::Vector> choices, const uint8_t* choice_of,
             const duckdb::ValidityMask& valid, idx_t count)
    : _choice_of{choice_of}, _valid{&valid} {
    std::array<bool, std::numeric_limits<uint8_t>::max() + 1> is_chosen{};
    for (idx_t row = 0; row != count; ++row) {
      is_chosen[choice_of[row]] |= valid.RowIsValid(row);
    }
    _shredded.reserve(choices.size());
    _choices.reserve(choices.size());
    for (size_t choice = 0; choice != choices.size(); ++choice) {
      const auto& rows = choices[choice];
      if (!is_chosen[choice]) {
        _choices.emplace_back(std::monostate{});
      } else if (rows.GetVectorType() == duckdb::VectorType::SHREDDED_VECTOR) {
        _choices.emplace_back(ArrayRows{
          _shredded.emplace_back(duckdb::ShreddedVector::GetData(rows))});
      } else {
        _choices.emplace_back(BlobRows{rows});
      }
    }
  }

  uint8_t CodeAt(idx_t row) const {
    return Ask(row, uint8_t{0},
               [&](const auto& rows) { return rows.CodeAt(row); });
  }

  const duckdb::string_t* Other(idx_t row) const {
    return Ask(row, static_cast<const duckdb::string_t*>(nullptr),
               [&](const auto& rows) { return rows.Other(row); });
  }

  template<GeometryShape SHAPE>
  bool Read(idx_t row, ShapeWriter& out, size_t level) const {
    return Ask(row, false, [&](const auto& rows) {
      return rows.template Read<SHAPE>(row, out, level);
    });
  }

  void ShareHeap(duckdb::Vector& others) const {
    for (const auto& choice : _choices) {
      std::visit(
        [&]<typename Rows>(const Rows& rows) {
          if constexpr (!std::is_same_v<Rows, std::monostate>) {
            rows.ShareHeap(others);
          }
        },
        choice);
    }
  }

 private:
  template<typename Result, typename F>
  Result Ask(idx_t row, Result none, F&& ask) const {
    if (!_valid->RowIsValid(row)) {
      return none;
    }
    return std::visit(
      [&]<typename Rows>(const Rows& rows) {
        if constexpr (std::is_same_v<Rows, std::monostate>) {
          return none;
        } else {
          return ask(rows);
        }
      },
      _choices[_choice_of[row]]);
  }

  std::vector<ShreddedRows> _shredded;
  std::vector<std::variant<std::monostate, BlobRows, ArrayRows>> _choices;
  const uint8_t* _choice_of;
  const duckdb::ValidityMask* _valid;
};

template<uint32_t LISTS>
idx_t MostBytesOf(Lists lists, const list_entry_t& list, idx_t vertex) {
  if constexpr (LISTS == 1) {
    return list.length * vertex;
  } else {
    auto bytes = list.length * kPartSize;
    for (auto part = list.offset; part != list.offset + list.length; ++part) {
      bytes += MostBytesOf<LISTS - 1>(lists + 1, lists[1][part], vertex);
    }
    return bytes;
  }
}

struct BlobsAhead {
  idx_t most_bytes = 0;
  bool one_kind = false;
};

BlobsAhead LookAhead(const ArrayRows& rows, idx_t count) {
  const auto& arrays = rows.Arrays();
  const auto vertex =
    kHeaderSize + duckdb::GetDimensions(rows.VertexOf(count)) * sizeof(double);
  idx_t bytes = 0;
  idx_t shapes = 0;
  Resolve<ByteAxis<kMostLists + 1>>(arrays.layout.lists, [&]<uint32_t LISTS> {
    if constexpr (LISTS == 0) {
      bytes = count * vertex;
      shapes = arrays.rows.validity.CountValid(count);
    } else {
      for (idx_t row = 0; row != count; ++row) {
        if (rows.IsValid(row)) {
          bytes += kPartSize + MostBytesOf<LISTS>(arrays.lists.data(),
                                                  rows.ListAt(row), vertex);
          ++shapes;
        }
      }
    }
  });
  return {bytes, shapes != 0 && shapes == count && rows.HaveOneKind()};
}

template<GeometryShape SHAPE, typename Rows>
bool ReadWrapped(const Rows& rows, idx_t row, ShapeWriter& out) {
  size_t level = 0;
  for (auto wraps = out.Lists() - ListsOf(SHAPE.type); wraps != 0; --wraps) {
    out.Push(level++, 1);
  }
  return rows.template Read<SHAPE>(row, out, level);
}

template<typename Rows, typename OnOther>
uint32_t WriteShapes(const Rows& rows, idx_t first, std::span<uint8_t> kinds,
                     ShapeWriter& out, OnOther&& on_other) {
  uint32_t codes = 0;
  const auto add_null = [&](idx_t row) {
    kinds[row] = 0;
    out.AddNull();
    if (const auto* other = rows.Other(first + row)) {
      on_other(row, *other);
    }
  };
  ForEachShape(
    kinds.size(), [&](idx_t row) { return kinds[row]; },
    [&]<GeometryShape SHAPE>(idx_t row) {
      const auto before = out.At();
      if (ReadWrapped<SHAPE>(rows, first + row, out)) {
        codes |= uint32_t{1} << SHAPE.Code();
      } else {
        out.GoBack(before);
        add_null(row);
      }
    },
    add_null);
  return codes;
}

idx_t MostVerticesIn(const duckdb::Vector& blobs, idx_t count) {
  constexpr auto kLeastSize = 2 * sizeof(double);
  const auto rows = blobs.Values<duckdb::string_t>();
  uint64_t bytes = 0;
  for (idx_t row = 0; row != count; ++row) {
    const auto blob = rows[row];
    bytes += blob.IsValid() ? blob.GetValueUnsafe().GetSize() : 0;
  }
  return bytes / kLeastSize;
}

duckdb::Vector NoOthers(const duckdb::LogicalType& type, idx_t count) {
  return duckdb::Vector{duckdb::Value{type}, duckdb::count_t{count}};
}

template<typename Rows>
ShreddedRows ShredRows(const Rows& rows, const duckdb::LogicalType& of,
                       idx_t count, GeometryLayout layout, idx_t vertices = 0) {
  const duckdb::LogicalType type{of.id()};
  duckdb::Vector kinds{duckdb::LogicalType::UTINYINT, count};
  duckdb::FlatVector::SetSize(kinds, count);
  const std::span kind{duckdb::FlatVector::GetDataMutable<uint8_t>(kinds),
                       count};
  for (idx_t row = 0; row != count; ++row) {
    kind[row] = rows.CodeAt(row);
  }
  duckdb::Vector shapes{ShapeType(layout), count};
  ShapeWriter out{shapes, layout, 0};
  out.Reserve(vertices);
  std::optional<duckdb::Vector> others;
  const auto codes = WriteShapes(
    rows, 0, kind, out, [&](idx_t row, const duckdb::string_t& other) {
      if (!others) {
        others.emplace(type, count);
        duckdb::FlatVector::SetSize(*others, count);
        duckdb::FlatVector::ValidityMutable(*others).SetAllInvalid(count);
        rows.ShareHeap(*others);
      }
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(*others)[row] =
        other;
      duckdb::FlatVector::ValidityMutable(*others).SetValid(row);
    });
  out.Finish(count);
  const auto only = static_cast<uint8_t>(std::countr_zero(codes | 1U << 31));
  return {std::move(shapes),
          std::popcount(codes) > 1
            ? std::move(kinds)
            : duckdb::Vector{duckdb::Value::UTINYINT(codes == 0 ? 0 : only),
                             duckdb::count_t{count}},
          others ? std::move(*others) : NoOthers(type, count)};
}

const duckdb::Vector* NumbersOf(const duckdb::Vector& shapes) {
  return shapes.GetVectorType() == duckdb::VectorType::SHREDDED_VECTOR
           ? &duckdb::ShreddedVector::GetData(shapes)
         : IsShredded(shapes.GetType()) ? &shapes
                                        : nullptr;
}

}  // namespace

const duckdb::LogicalType& ShapeType(uint8_t lists, duckdb::GeometryAxes axes) {
  static const auto kTypes = [] {
    std::array<std::array<duckdb::LogicalType, kAxisSets>, kMostLists + 1>
      types;
    for (uint8_t bits = 0; bits != kAxisSets; ++bits) {
      duckdb::child_list_t<duckdb::LogicalType> columns;
      for (size_t axis = 0; axis != kAxes; ++axis) {
        if ((bits >> axis & 1) != 0) {
          columns.emplace_back(std::string{kAxisNames[axis]},
                               duckdb::LogicalType::DOUBLE);
        }
      }
      types[0][bits] = duckdb::LogicalType::STRUCT(std::move(columns));
      for (uint8_t level = 1; level <= kMostLists; ++level) {
        types[level][bits] = duckdb::LogicalType::LIST(types[level - 1][bits]);
      }
    }
    return types;
  }();
  return kTypes[lists][axes.Bits()];
}

GeometryLayout LayoutOf(const duckdb::LogicalType& shape_type) {
  GeometryLayout layout;
  const auto* type = &shape_type;
  for (; type->id() == duckdb::LogicalTypeId::LIST; ++layout.lists) {
    type = &duckdb::ListType::GetChildType(*type);
  }
  const auto axes = AxesOf(*type);
  layout.vertex = VertexType{
    static_cast<uint8_t>(uint8_t{axes.Has(2)} | uint8_t{axes.Has(3)} << 1)};
  return layout;
}

std::string NamesOf(duckdb::GeometryAxes axes) {
  std::string names;
  for (size_t axis = 0; axis != kAxes; ++axis) {
    if (axes.Has(axis)) {
      absl::StrAppend(&names, names.empty() ? "" : ", ", kAxisNames[axis]);
    }
  }
  return names.empty() ? "no coordinates" : names;
}

bool IsLayoutOf(GeometryLayout layout, uint8_t shape_code) noexcept {
  const auto shape = GeometryShape::Of(shape_code);
  return absl::c_linear_search(kShapeCodes, shape_code) &&
         layout == GeometryLayout{ListsOf(shape.type), shape.vertex};
}

const duckdb::LogicalType& ShreddedType(const duckdb::LogicalType& type,
                                        uint8_t lists,
                                        duckdb::GeometryAxes axes) {
  using Types =
    std::array<std::array<duckdb::LogicalType, kAxisSets>, kMostLists + 1>;
  constexpr auto kTypesOf = [](duckdb::LogicalTypeId id) {
    Types types;
    for (uint8_t lists = 0; lists <= kMostLists; ++lists) {
      for (uint8_t bits = 0; bits != kAxisSets; ++bits) {
        types[lists][bits] = duckdb::LogicalType::STRUCT(
          {{"unshredded", duckdb::LogicalType{id}},
           {"shredded",
            duckdb::LogicalType::STRUCT(
              {{"kind", duckdb::LogicalType::UTINYINT},
               {"shape",
                ShapeType(lists, duckdb::GeometryAxes::OfBits(bits))}})}});
      }
    }
    return types;
  };
  static const auto kOnPlane = kTypesOf(duckdb::LogicalTypeId::GEOMETRY);
  static const auto kOnGlobe = kTypesOf(duckdb::LogicalTypeId::GEOGRAPHY);
  const auto& types =
    type.id() == duckdb::LogicalTypeId::GEOGRAPHY ? kOnGlobe : kOnPlane;
  return types[lists][axes.Bits()];
}

const duckdb::LogicalType& ShreddedType(const duckdb::LogicalType& type,
                                        const duckdb::LogicalType& shape_type) {
  uint8_t lists = 0;
  const auto* vertex = &shape_type;
  for (; vertex->id() == duckdb::LogicalTypeId::LIST; ++lists) {
    vertex = &duckdb::ListType::GetChildType(*vertex);
  }
  return ShreddedType(type, lists, AxesOf(*vertex));
}

bool IsShapeType(const duckdb::LogicalType& type) {
  const auto* vertex = &type;
  size_t lists = 0;
  for (; vertex->id() == duckdb::LogicalTypeId::LIST; ++lists) {
    vertex = &duckdb::ListType::GetChildType(*vertex);
  }
  return lists <= kMostLists && vertex->id() == duckdb::LogicalTypeId::STRUCT &&
         *vertex == ShapeType(0, AxesOf(*vertex));
}

bool IsShredded(const duckdb::LogicalType& type) {
  const auto pair = [](const duckdb::LogicalType& of) {
    return of.id() == duckdb::LogicalTypeId::STRUCT &&
           duckdb::StructType::GetChildCount(of) == 2;
  };
  if (!pair(type)) {
    return false;
  }
  const auto& shredded = duckdb::StructType::GetChildType(type, 1);
  if (!pair(shredded) || duckdb::StructType::GetChildType(shredded, 0) !=
                           duckdb::LogicalType::UTINYINT) {
    return false;
  }
  return IsShapeType(duckdb::StructType::GetChildType(shredded, 1));
}

ShreddedRows::ShreddedRows(const duckdb::Vector& data)
  : shapes{[&] {
      const auto& of = duckdb::StructVector::GetEntries(
        duckdb::StructVector::GetEntries(data)[1])[1];
      if (of.GetType().id() == duckdb::LogicalTypeId::STRUCT) {
        of.Flatten();
      }
      return duckdb::Vector::Ref(of);
    }()},
    kinds{duckdb::Vector::Ref(duckdb::StructVector::GetEntries(
      duckdb::StructVector::GetEntries(data)[1])[0])},
    others{duckdb::Vector::Ref(duckdb::StructVector::GetEntries(data)[0])} {}

bool ShreddedRows::HasOthers() const {
  return duckdb::VectorOperations::HasNotNull(others);
}

void ShreddedRows::Validity(idx_t count,
                            duckdb::UnifiedVectorFormat& format) const {
  shapes.ToUnifiedFormat(format);
  if (!HasOthers()) {
    return;
  }
  duckdb::UnifiedVectorFormat rest;
  others.ToUnifiedFormat(rest);
  duckdb::ValidityMask valid{count};
  for (idx_t row = 0; row != count; ++row) {
    if (!format.validity.RowIsValid(format.sel->get_index(row)) &&
        !rest.validity.RowIsValid(rest.sel->get_index(row))) {
      valid.SetInvalid(row);
    }
  }
  format.validity = std::move(valid);
  format.sel = duckdb::FlatVector::IncrementalSelectionVector();
}

duckdb::Vector ShreddedRows::Assemble(const duckdb::LogicalType& shredded_type,
                                      idx_t count) && {
  const duckdb::capacity_t capacity{
    std::max<idx_t>(count, STANDARD_VECTOR_SIZE)};
  std::vector<duckdb::Vector> shredded;
  shredded.reserve(2);
  shredded.push_back(std::move(kinds));
  shredded.push_back(std::move(shapes));
  std::vector<duckdb::Vector> parts;
  parts.reserve(2);
  parts.emplace_back(duckdb::StructType::GetChildType(shredded_type, 0),
                     others.GetBufferRef());
  parts.emplace_back(duckdb::StructType::GetChildType(shredded_type, 1),
                     std::make_shared<duckdb::VectorStructBuffer>(
                       std::move(shredded), capacity));
  duckdb::Vector data{
    shredded_type,
    std::make_shared<duckdb::VectorStructBuffer>(std::move(parts), capacity)};
  duckdb::FlatVector::SetSize(data, count);
  return data;
}

GeometryLayout ShapeCensus::Layout() const noexcept {
  GeometryLayout layout;
  for (auto left = codes; left != 0; left &= left - 1) {
    const auto shape =
      GeometryShape::Of(static_cast<uint8_t>(std::countr_zero(left)));
    layout = WidestLayout(layout, {ListsOf(shape.type), shape.vertex});
  }
  return layout;
}

void ShapeCensus::Add(const duckdb::Vector& blobs, idx_t count) {
  const auto rows = blobs.Values<duckdb::string_t>();
  uint32_t seen = 0;
  for (idx_t row = 0; row != count; ++row) {
    if (const auto blob = rows[row]; blob.IsValid()) {
      seen |= uint32_t{1} << CodeOf(blob.GetValueUnsafe());
    }
  }
  others |= (seen & 1) != 0;
  codes |= seen & ~uint32_t{1};
}

uint64_t VerticesIn(const duckdb::string_t& wkb) {
  const auto axes = GetDimensions(duckdb::Geometry::GetType(wkb).second);
  return (wkb.GetSize() - kHeaderSize) / (axes * sizeof(double));
}

void HashShapes(const duckdb::Vector& shapes, idx_t count,
                std::vector<uint64_t>& hashes) {
  const auto hash_blobs = [&](const duckdb::Vector& blobs) {
    const auto rows = blobs.Values<duckdb::string_t>();
    for (idx_t row = 0; row != count; ++row) {
      if (const auto blob = rows[row]; blob.IsValid()) {
        hashes.push_back(absl::HashOf(blob.GetValueUnsafe().AsView()));
      }
    }
  };
  const auto* const numbers = NumbersOf(shapes);
  if (!numbers) {
    hash_blobs(shapes);
    return;
  }
  const ShreddedRows data{*numbers};
  hash_blobs(data.others);
  const ShapeArrays arrays{data.shapes};
  for (idx_t row = 0; row != count; ++row) {
    idx_t begin = arrays.rows.sel->get_index(row);
    if (!arrays.rows.validity.RowIsValid(begin)) {
      continue;
    }
    auto end = begin + 1;
    for (uint8_t level = 0; level != arrays.layout.lists && begin != end;
         ++level) {
      const auto& last = arrays.lists[level][end - 1];
      begin = arrays.lists[level][begin].offset;
      end = last.offset + last.length;
    }
    std::array<std::string_view, kAxes> values;
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (arrays.axes[axis]) {
        values[axis] = {
          reinterpret_cast<const char*>(arrays.axes[axis] + begin),
          (end - begin) * sizeof(double)};
      }
    }
    hashes.push_back(absl::HashOf(values));
  }
}

ShapeBatch::ShapeBatch(const duckdb::Vector& shapes, idx_t count)
  : _shapes{&shapes} {
  SDB_ASSERT(count <= _codes.size());
  const auto add = [&](const auto& rows) {
    uint32_t seen = 0;
    for (idx_t row = 0; row != count; ++row) {
      const auto code = rows.CodeAt(row);
      _codes[row] = code;
      seen |= uint32_t{1} << code;
    }
    _census.codes = seen & ~uint32_t{1};
  };
  if (const auto* const numbers = NumbersOf(shapes)) {
    const ShreddedRows rows{*numbers};
    add(ArrayRows{rows});
    _vertices = CountVertices(rows);
  } else {
    add(BlobRows{shapes});
    _vertices = MostVerticesIn(shapes, count);
  }
}

void ShapeBatch::AppendTo(duckdb::Vector& data, idx_t at, idx_t first,
                          idx_t count) const {
  auto& fields = duckdb::StructVector::GetEntries(data);
  auto& others = fields[0];
  auto& shredded = duckdb::StructVector::GetEntries(fields[1]);
  auto& shapes = shredded[1];
  const std::span kinds{
    duckdb::FlatVector::GetDataMutable<uint8_t>(shredded[0]) + at, count};
  std::copy_n(_codes.begin() + first, count, kinds.begin());
  auto& are_others = duckdb::FlatVector::ValidityMutable(others);
  are_others.SetInvalidRange(at, at + count);
  ShapeWriter out{shapes, LayoutOf(shapes.GetType()), at};
  const auto write = [&](const auto& rows) {
    WriteShapes(
      rows, first, kinds, out, [&](idx_t row, const duckdb::string_t& other) {
        duckdb::FlatVector::GetDataMutable<duckdb::string_t>(others)[at + row] =
          duckdb::StringVector::AddStringOrBlob(others, other.AsView());
        are_others.SetValid(at + row);
      });
  };
  if (const auto* const numbers = NumbersOf(*_shapes)) {
    const ShreddedRows rows{*numbers};
    write(ArrayRows{rows});
  } else {
    out.Reserve(_vertices);
    write(BlobRows{*_shapes});
  }
  out.Finish(at + count);
}

uint64_t CountVertices(const duckdb::Vector& blobs) {
  uint64_t vertices = 0;
  for (const auto blob : blobs.Values<duckdb::string_t>()) {
    vertices += blob.IsValid() ? VerticesIn(blob.GetValueUnsafe()) : 0;
  }
  return vertices;
}

uint64_t CountVertices(const ShreddedRows& rows) {
  const auto* vertices = &rows.shapes;
  while (vertices->GetType().id() == duckdb::LogicalTypeId::LIST) {
    vertices = &duckdb::ListVector::GetChild(*vertices);
  }
  return vertices->size();
}

void ShapeCensus::Add(const ShreddedRows& rows, idx_t count) {
  uint32_t seen = 0;
  duckdb::UnifiedVectorFormat kinds;
  rows.kinds.ToUnifiedFormat(kinds);
  const auto* data = duckdb::UnifiedVectorFormat::GetData<uint8_t>(kinds);
  const auto distinct =
    rows.kinds.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR ? idx_t{1}
                                                                      : count;
  for (idx_t row = 0; row != distinct; ++row) {
    seen |= uint32_t{1} << data[kinds.sel->get_index(row)];
  }
  codes |= seen & ~uint32_t{1};
  others |= rows.HasOthers();
}

ShreddedRows Shred(const duckdb::Vector& blobs, idx_t count,
                   GeometryLayout layout) {
  return ShredRows(BlobRows{blobs}, blobs.GetType(), count, layout,
                   MostVerticesIn(blobs, count));
}

ShreddedRows Shred(const ShreddedRows& rows, idx_t count,
                   GeometryLayout layout) {
  return ShredRows(ArrayRows{rows}, rows.others.GetType(), count, layout);
}

void ShredVector(duckdb::Vector& rows, idx_t count) {
  ShapeCensus census;
  census.Add(rows, count);
  if (census.codes == 0) {
    return;
  }
  auto shredded = Shred(rows, count, census.Layout());
  const auto type = ShreddedType(rows.GetType(), shredded.shapes.GetType());
  auto data = std::move(shredded).Assemble(type, count);
  rows.Shred(data, count);
}

duckdb::Vector StructOfAxes(duckdb::GeometryAxes axes,
                            std::vector<duckdb::Vector> values,
                            duckdb::ValidityMask valid, idx_t count) {
  duckdb::Vector vertices{ShapeType(0, axes),
                          std::make_shared<duckdb::VectorStructBuffer>(
                            std::move(values), duckdb::capacity_t{count})};
  duckdb::FlatVector::ValidityMutable(vertices) = std::move(valid);
  duckdb::FlatVector::SetSize(vertices, count);
  return vertices;
}

duckdb::Vector ListsOver(const duckdb::Vector& lists,
                         const duckdb::Vector& elements) {
  auto entries = duckdb::Vector::Ref(lists);
  auto buffer = std::make_shared<duckdb::VectorListBuffer>(
    duckdb::FlatVector::GetDataMutable(entries), duckdb::count_t{lists.size()},
    elements);
  buffer->GetValidityMask().Initialize(duckdb::FlatVector::Validity(lists));
  buffer->AddAuxiliaryData(
    std::make_unique<duckdb::VectorBufferHolder>(lists.GetBufferRef()));
  return {duckdb::LogicalType::LIST(elements.GetType()), std::move(buffer)};
}

void MakePoints(duckdb::VertexType vertex, std::span<const duckdb::Vector> axes,
                idx_t count, duckdb::Vector& result) {
  std::vector<duckdb::Vector> values;
  values.reserve(axes.size());
  duckdb::ValidityMask valid{count};
  for (const auto& axis : axes) {
    values.push_back(duckdb::Vector::Ref(axis));
    values.back().Flatten();
    valid.Combine(duckdb::FlatVector::Validity(values.back()), count);
  }
  const GeometryShape shape{GeometryType::POINT, vertex};
  MakeShapes(duckdb::Vector{duckdb::Value::UTINYINT(shape.Code()),
                            duckdb::count_t{count}},
             StructOfAxes(duckdb::GeometryAxes::Of(vertex), std::move(values),
                          std::move(valid), count),
             count, result);
}

void MakeShapes(GeometryType type, duckdb::Vector shapes, idx_t count,
                duckdb::Vector& result) {
  const GeometryShape shape{type, LayoutOf(shapes.GetType()).vertex};
  duckdb::Vector kinds{duckdb::Value::UTINYINT(shape.Code()),
                       duckdb::count_t{count}};
  MakeShapes(std::move(kinds), std::move(shapes), count, result);
}

void MakeShapes(duckdb::Vector kinds, duckdb::Vector shapes, idx_t count,
                duckdb::Vector& result) {
  const auto data_type = ShreddedType(result.GetType(), shapes.GetType());
  ShreddedRows rows{
    std::move(shapes), std::move(kinds),
    NoOthers(duckdb::LogicalType{result.GetType().id()}, count)};
  auto data = std::move(rows).Assemble(data_type, count);
  result.Shred(data, count);
}

void ChooseShapes(std::span<const duckdb::Vector> choices,
                  const uint8_t* choice_of, const duckdb::ValidityMask& valid,
                  idx_t count, duckdb::Vector& result) {
  const std::span chosen{choice_of, count};
  if (!chosen.empty() && valid.CheckAllValid(count) &&
      absl::c_count(chosen, chosen.front()) == std::ssize(chosen)) {
    result.Reference(choices[chosen.front()]);
    return;
  }
  const ChosenRows rows{choices, choice_of, valid, count};
  ShapeCensus census;
  for (idx_t row = 0; row != count; ++row) {
    census.codes |= uint32_t{1} << rows.CodeAt(row);
  }
  census.codes &= ~uint32_t{1};
  auto merged = ShredRows(rows, result.GetType(), count, census.Layout());
  const auto type = ShreddedType(result.GetType(), merged.shapes.GetType());
  auto data = std::move(merged).Assemble(type, count);
  result.Shred(data, count);
}

void Unshred(const ShreddedRows& shredded, idx_t count, duckdb::Vector& blobs,
             idx_t at) {
  const ArrayRows rows{shredded};
  if (blobs.size() < at + count) {
    duckdb::FlatVector::SetSize(blobs, at + count);
  }
  auto& validity = duckdb::FlatVector::ValidityMutable(blobs);
  if (validity.CanHaveNull()) {
    for (idx_t row = at; row != at + count; ++row) {
      validity.SetValid(row);
    }
  }
  const auto ahead = LookAhead(rows, count);
  auto* out =
    duckdb::StringVector::GetStringHeap(blobs).GetAllocator().Allocate(
      ahead.most_bytes + kMostWrittenAhead);
  auto* const to =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(blobs) + at;
  const auto& arrays = rows.Arrays();
  std::vector<double> zeros;
  if (const auto code = ahead.one_kind ? rows.CodeAt(0) : uint8_t{0};
      code != 0) {
    Resolve<EnumAxis<VertexType>>(
      GeometryShape::Of(code).vertex, [&]<VertexType VERTEX> {
        Resolve<ByteAxis<kMostLists + 1>>(
          arrays.layout.lists, [&]<uint32_t LISTS> {
            WriteAlike<VERTEX, LISTS>(arrays, code, count, zeros, to, out);
          });
      });
    return;
  }
  bool has_others = false;
  for (idx_t row = 0; row != count;) {
    Resolve<EnumAxis<VertexType>>(
      GeometryShape::Of(rows.CodeAt(row)).vertex, [&]<VertexType VERTEX> {
        Resolve<ByteAxis<kMostLists + 1>>(
          arrays.layout.lists, [&]<uint32_t LISTS> {
            const BlobWriter<VERTEX, LISTS> shapes{arrays, zeros};
            for (; row != count; ++row) {
              const auto code = rows.CodeAt(row);
              if (code == 0) {
                if (const auto* other = rows.Other(row)) {
                  to[row] = *other;
                  has_others = true;
                } else {
                  validity.SetInvalid(at + row);
                }
                continue;
              }
              if (GeometryShape::Of(code).vertex != VERTEX) {
                return;
              }
              auto* const end =
                shapes.Write(kPrefixes[LISTS][code], rows.IndexOf(row), out);
              to[row] = BlobOf(out, end);
              out = end;
            }
          });
      });
  }
  if (has_others) {
    duckdb::StringVector::AddHeapReference(blobs, shredded.others);
  }
}

void Check(const ShreddedRows& shredded, idx_t first, idx_t end,
           GeometryLayout layout) {
  constexpr uint8_t kUnknown = kMostLists + 1;
  const ArrayRows rows{shredded};
  const auto& arrays = rows.Arrays();
  std::array<uint8_t, std::numeric_limits<uint8_t>::max() + 1> wraps_of;
  wraps_of.fill(kUnknown);
  wraps_of[0] = 0;
  for (const auto code : kShapeCodes) {
    const auto shape = GeometryShape::Of(code);
    const auto own = ListsOf(shape.type);
    if (own <= layout.lists && duckdb::GeometryAxes::Of(layout.vertex)
                                 .Has(duckdb::GeometryAxes::Of(shape.vertex))) {
      wraps_of[code] = static_cast<uint8_t>(layout.lists - own);
    }
  }
  uint8_t most = 0;
  for (idx_t row = first; row != end; ++row) {
    most = std::max(most, wraps_of[rows.CodeAt(row)]);
  }
  if (most == kUnknown) {
    codecs::ThrowCorrupted("geometry", "shape of unknown kind");
  }
  for (uint8_t level = 0; level != most; ++level) {
    const auto* lists = arrays.lists[level];
    bool single = true;
    for (idx_t row = first; row != end; ++row) {
      const bool wrapped = wraps_of[rows.CodeAt(row)] > level;
      auto at = arrays.rows.sel->get_index(row);
      for (uint8_t above = 0; above != level; ++above) {
        at = wrapped ? arrays.lists[above][at].offset : 0;
      }
      single &= !wrapped | (lists[at].length == 1);
    }
    if (!single) {
      codecs::ThrowCorrupted("geometry", "shape of another kind");
    }
  }
}

ShapeArrays::ShapeArrays(const duckdb::Vector& shapes)
  : layout{LayoutOf(shapes.GetType())} {
  if (layout.lists == 0) {
    shapes.Flatten();
  }
  shapes.ToUnifiedFormat(rows);
  const auto* vector = &shapes;
  for (uint8_t level = 0; level != layout.lists; ++level) {
    lists[level] = level == 0
                     ? duckdb::UnifiedVectorFormat::GetData<list_entry_t>(rows)
                     : duckdb::FlatVector::GetData<list_entry_t>(*vector);
    vector = &duckdb::ListVector::GetChild(*vector);
    vector->Flatten();
  }
  vertices = vector->size();
  const auto read = AxesOf(vector->GetType());
  auto entry = duckdb::StructVector::GetEntries(*vector).begin();
  for (size_t axis = 0; axis != kAxes; ++axis) {
    if (read.Has(axis)) {
      axes[axis] = duckdb::FlatVector::GetData<double>(*entry++);
    }
  }
}

}  // namespace irs::geo
