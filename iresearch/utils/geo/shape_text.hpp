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

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/geo/geometry_rows.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs::geo {

inline constexpr std::array<std::string_view, 8> kTypeNames{
  "GEOMETRY",   "POINT",           "LINESTRING",   "POLYGON",
  "MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION"};

constexpr std::string_view NameOf(duckdb::GeometryType type) noexcept {
  return kTypeNames[static_cast<size_t>(type)];
}

inline char* Put(char* at, std::string_view text) noexcept {
  std::memcpy(at, text.data(), text.size());
  return at + text.size();
}

inline char* Separate(char* at, bool& first) noexcept {
  *at = ',';
  at += !first;
  first = false;
  return at;
}

class BoundedText {
 public:
  explicit BoundedText(char* out) noexcept : _at{out} {}

  char* At() const noexcept { return _at; }
  void MoveTo(char* at) noexcept { _at = at; }
  void Reserve(size_t) noexcept {}

 private:
  char* _at;
};

class GrowingText {
 public:
  char* At() noexcept { return _bytes.data() + _size; }
  void MoveTo(const char* at) noexcept {
    _size = static_cast<size_t>(at - _bytes.data());
  }

  void Reserve(size_t bytes) {
    if (_bytes.size() - _size < bytes) {
      _bytes.resize(std::max(_size + bytes, 2 * _bytes.size()));
    }
  }

  void Write(std::string_view text) {
    Reserve(text.size());
    std::memcpy(At(), text.data(), text.size());
    _size += text.size();
  }

  void Write(double value, int decimals) {
    Reserve(duckdb::NumberText::SLACK);
    MoveTo(duckdb::NumberText::WriteRounded(value, decimals, At()));
  }

  void Clear() noexcept { _size = 0; }

  duckdb::string_t Finish(duckdb::StringHeap& heap) {
    const auto text = heap.AddBlob({_bytes.data(), _size});
    Clear();
    return text;
  }

 private:
  ScratchVector<char> _bytes;
  size_t _size = 0;
};

enum class WktForm : uint8_t {
  Standard,
  Extended,
};

template<typename Text>
class WktSink {
 public:
  WktSink(Text& text, WktForm form, int decimals) noexcept
    : _text{text}, _decimals{decimals}, _form{form} {}

  void Begin(duckdb::GeometryShape shape, uint32_t parts) {
    _text.Reserve(kTagSize);
    auto* at = _text.At();
    bool named = true;
    if (!_levels.empty()) {
      auto& parent = _levels.back();
      at = Separate(at, parent.first);
      named = parent.type == duckdb::GeometryType::GEOMETRYCOLLECTION;
    }
    const bool spaced = named && _form == WktForm::Standard &&
                        shape.vertex != duckdb::VertexType::XY;
    if (named) {
      at = Tag(at, shape);
    }
    const bool lists = shape.type != duckdb::GeometryType::POINT &&
                       shape.type != duckdb::GeometryType::LINESTRING;
    const bool open = lists && parts != 0;
    if (open) {
      at = Put(at, spaced ? " (" : "(");
    } else if (lists) {
      at = Put(at, named ? " EMPTY" : "EMPTY");
    }
    _text.MoveTo(at);
    _levels.push_back(
      {.type = shape.type, .open = open, .first = true, .spaced = spaced});
  }

  void Part(const Vertices& vertices) {
    auto& level = _levels.back();
    const auto count = vertices.size();
    _text.Reserve(duckdb::NumberText::SLACK * (count * kAxes + 1));
    auto* at = _text.At();
    switch (level.type) {
      case duckdb::GeometryType::POINT:
        *at = ' ';
        at = vertices.IsEmpty(0) ? Put(at, " EMPTY")
                                 : One(at + level.spaced, vertices, 0);
        break;
      case duckdb::GeometryType::LINESTRING:
        *at = ' ';
        at = count == 0 ? Put(at, " EMPTY") : All(at + level.spaced, vertices);
        break;
      case duckdb::GeometryType::MULTIPOINT:
        for (duckdb::idx_t vertex = 0; vertex != count; ++vertex) {
          at = Separate(at, level.first);
          if (vertices.IsEmpty(vertex)) {
            at = Put(at, "EMPTY");
          } else if (_form == WktForm::Extended) {
            at = Vertex(at, vertices, vertex);
          } else {
            at = One(at, vertices, vertex);
          }
        }
        break;
      default:
        at = Separate(at, level.first);
        at = count == 0 ? Put(at, "EMPTY") : All(at, vertices);
    }
    _text.MoveTo(at);
  }

  void End() {
    if (_levels.back().open) {
      _text.Reserve(1);
      auto* at = _text.At();
      *at++ = ')';
      _text.MoveTo(at);
    }
    _levels.pop_back();
  }

 private:
  static constexpr size_t kTagSize = 64;

  struct Level {
    duckdb::GeometryType type;
    bool open;
    bool first;
    bool spaced;
  };

  char* Tag(char* at, duckdb::GeometryShape shape) const noexcept {
    at = Put(at, NameOf(shape.type));
    if (_form == WktForm::Extended) {
      return shape.vertex == duckdb::VertexType::XYM ? Put(at, "M") : at;
    }
    switch (shape.vertex) {
      case duckdb::VertexType::XYZ:
        return Put(at, " Z");
      case duckdb::VertexType::XYM:
        return Put(at, " M");
      case duckdb::VertexType::XYZM:
        return Put(at, " ZM");
      default:
        return at;
    }
  }

  char* Vertex(char* at, const Vertices& vertices, duckdb::idx_t vertex) const {
    for (size_t axis = 0; axis != kAxes; ++axis) {
      if (vertices.Has(axis)) {
        *at = ' ';
        at = duckdb::NumberText::WriteRounded(vertices.At(axis, vertex),
                                              _decimals, at + (axis != 0));
      }
    }
    return at;
  }

  char* One(char* at, const Vertices& vertices, duckdb::idx_t vertex) const {
    *at++ = '(';
    at = Vertex(at, vertices, vertex);
    *at++ = ')';
    return at;
  }

  char* All(char* at, const Vertices& vertices) const {
    *at++ = '(';
    for (duckdb::idx_t vertex = 0; vertex != vertices.size(); ++vertex) {
      *at = ',';
      at = Vertex(at + (vertex != 0), vertices, vertex);
    }
    *at++ = ')';
    return at;
  }

  Text& _text;
  absl::InlinedVector<Level, 4> _levels;
  int _decimals;
  WktForm _form;
};

}  // namespace irs::geo
