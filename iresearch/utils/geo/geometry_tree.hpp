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
#include <span>
#include <vector>

#include "iresearch/utils/geo/columns.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"

namespace irs::geo {

class GeometryTree {
 public:
  struct Node {
    duckdb::GeometryType Type() const noexcept { return shape.type; }

    duckdb::GeometryShape shape;
    uint32_t end;
    uint32_t parts;
    uint32_t first_run;
    uint32_t runs;
  };

  template<typename Shape = GeometryRow>
  void Read(const Shape& shape) {
    _nodes.clear();
    _open.clear();
    _runs.clear();
    shape.Read(*this);
  }

  void Begin(duckdb::GeometryShape shape, uint32_t parts) {
    _open.push_back(static_cast<uint32_t>(_nodes.size()));
    _nodes.push_back({.shape = shape,
                      .end = 0,
                      .parts = parts,
                      .first_run = static_cast<uint32_t>(_runs.size()),
                      .runs = 0});
  }

  void Part(const Vertices& vertices) {
    ++_nodes[_open.back()].runs;
    _runs.push_back(vertices);
  }

  void End() {
    _nodes[_open.back()].end = static_cast<uint32_t>(_nodes.size());
    _open.pop_back();
  }

  const Node& Root() const noexcept { return _nodes.front(); }
  std::span<const Node> Nodes() const noexcept { return _nodes; }

  std::span<const Vertices> RunsOf(const Node& node) const noexcept {
    return std::span{_runs}.subspan(node.first_run, node.runs);
  }

  template<typename OnChild>
  void ForEachChild(const Node& node, OnChild&& on_child) const {
    const auto at = static_cast<uint32_t>(&node - _nodes.data());
    for (auto child = at + 1; child < node.end; child = _nodes[child].end) {
      on_child(_nodes[child]);
    }
  }

  template<typename OnMember>
  void ForEachMember(const Node& node, OnMember&& on_member) const;

  bool IsEmpty(const Node& node) const noexcept;

  void Write(const Node& node, ShapeWriter& writer) const;

 private:
  std::vector<Node> _nodes;
  std::vector<uint32_t> _open;
  std::vector<Vertices> _runs;
};

struct Member {
  const GeometryTree::Node* node = nullptr;
  duckdb::GeometryShape shape;
  Vertices vertices{{}, 0, 0};
};

inline std::span<const Vertices> RunsOf(const GeometryTree& tree,
                                        const Member& member) noexcept {
  return member.node ? tree.RunsOf(*member.node)
                     : std::span{&member.vertices, 1};
}

template<typename OnMember>
void GeometryTree::ForEachMember(const Node& node, OnMember&& on_member) const {
  switch (node.Type()) {
    case duckdb::GeometryType::MULTIPOINT:
      for (const auto& run : RunsOf(node)) {
        for (duckdb::idx_t at = 0; at != run.size(); ++at) {
          on_member(
            Member{.node = nullptr,
                   .shape = {duckdb::GeometryType::POINT, node.shape.vertex},
                   .vertices = Slice(run, at, 1)});
        }
      }
      break;
    case duckdb::GeometryType::MULTILINESTRING:
      for (const auto& run : RunsOf(node)) {
        on_member(
          Member{.node = nullptr,
                 .shape = {duckdb::GeometryType::LINESTRING, node.shape.vertex},
                 .vertices = run});
      }
      break;
    case duckdb::GeometryType::MULTIPOLYGON:
    case duckdb::GeometryType::GEOMETRYCOLLECTION:
      ForEachChild(node, [&](const Node& child) {
        on_member(Member{.node = &child, .shape = child.shape});
      });
      break;
    default:
      on_member(Member{.node = &node, .shape = node.shape});
  }
}

template<typename OnMember>
void ForEachLeaf(const GeometryTree& tree, const GeometryTree::Node& node,
                 OnMember&& on_member) {
  const auto nodes = tree.Nodes();
  for (auto at = static_cast<uint32_t>(&node - nodes.data()); at != node.end;) {
    const auto& own = nodes[at];
    if (own.Type() == duckdb::GeometryType::GEOMETRYCOLLECTION) {
      ++at;
      continue;
    }
    tree.ForEachMember(own, on_member);
    at = own.end;
  }
}

void Write(const GeometryTree& tree, const Member& member, ShapeWriter& writer);

void WriteByType(const GeometryTree& tree, ShapeWriter& writer);

}  // namespace irs::geo
