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

#include <cstdint>
#include <optional>
#include <vector>

#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"

namespace irs::geo {

enum class EmptyMembers : uint8_t {
  Drop,
  Keep,
};

class ShapeFilter {
 public:
  template<typename Filter>
  void Read(const GeometryRow& row, EmptyMembers empty_members,
            Filter&& filter) {
    _nodes.clear();
    _open.clear();
    _ends.clear();
    _vertices.Clear();
    _has_vertices = false;
    row.Read(Sink<Filter>{*this, filter, empty_members});
  }

  bool IsEmpty() const noexcept { return !_has_vertices; }
  bool WasEmpty() const noexcept { return _nodes.front().was_empty; }

  void Write(ShapeWriter& writer,
             std::optional<duckdb::VertexType> axes = {}) const;

 private:
  struct Node {
    duckdb::GeometryShape shape;
    uint32_t parts = 0;
    uint32_t runs = 0;
    bool was_empty = true;
    bool dropped = false;
  };

  static constexpr duckdb::idx_t MinimumOf(duckdb::GeometryType type) noexcept {
    switch (type) {
      case duckdb::GeometryType::LINESTRING:
      case duckdb::GeometryType::MULTILINESTRING:
        return 2;
      case duckdb::GeometryType::POLYGON:
        return 4;
      default:
        return 0;
    }
  }

  template<typename Filter>
  struct Sink {
    void Begin(duckdb::GeometryShape shape, uint32_t) {
      into._open.push_back(into._nodes.size());
      into._nodes.push_back({.shape = shape});
    }

    void Part(const Vertices& vertices) {
      auto& node = into._nodes[into._open.back()];
      const auto type = node.shape.type;
      const bool point = type == duckdb::GeometryType::POINT;
      const auto count = vertices.size();
      node.was_empty &= count == 0 || (point && vertices.IsEmpty(0));
      if (node.dropped) {
        return;
      }
      auto& kept = into._vertices;
      if (count == 0 && type == duckdb::GeometryType::MULTILINESTRING &&
          empty_members == EmptyMembers::Keep) {
        into._ends.push_back(kept.size());
        ++node.runs;
        ++node.parts;
        return;
      }
      const auto first = kept.size();
      filter(type, node.runs, vertices, kept);
      const auto size = kept.size() - first;
      if (size == 0 || size < MinimumOf(type)) {
        kept.Resize(first);
        node.dropped = type == duckdb::GeometryType::POLYGON && node.runs == 0;
        return;
      }
      into._ends.push_back(kept.size());
      ++node.runs;
      if (point && vertices.IsEmpty(0)) {
        return;
      }
      node.parts += type == duckdb::GeometryType::MULTIPOINT
                      ? static_cast<uint32_t>(size)
                      : 1;
      into._has_vertices = true;
    }

    void End() {
      const auto at = into._open.back();
      into._open.pop_back();
      if (into._open.empty()) {
        return;
      }
      auto& parent = into._nodes[into._open.back()];
      const auto& node = into._nodes[at];
      parent.was_empty &= node.was_empty;
      if (node.parts == 0 &&
          (empty_members == EmptyMembers::Drop || !node.was_empty)) {
        into.DropLast(node.runs);
        return;
      }
      ++parent.parts;
    }

    ShapeFilter& into;
    Filter& filter;
    EmptyMembers empty_members;
  };

  void DropLast(uint32_t runs) {
    _ends.resize(_ends.size() - runs);
    _vertices.Resize(_ends.empty() ? 0 : _ends.back());
    _nodes.pop_back();
  }

  std::vector<Node> _nodes;
  std::vector<size_t> _open;
  std::vector<duckdb::idx_t> _ends;
  Columns _vertices;
  bool _has_vertices = false;
};

}  // namespace irs::geo
