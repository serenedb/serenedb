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

#include "iresearch/utils/geo/geometry_tree.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <cstdint>

#include "iresearch/utils/containers/small_vector.hpp"

namespace irs::geo {

bool GeometryTree::IsEmpty(const Node& node) const noexcept {
  const auto at = static_cast<uint32_t>(&node - _nodes.data());
  for (auto child = at; child < node.end; ++child) {
    const auto& own = _nodes[child];
    const bool points = own.Type() == duckdb::GeometryType::POINT ||
                        own.Type() == duckdb::GeometryType::MULTIPOINT;
    for (const auto& run : RunsOf(own)) {
      for (duckdb::idx_t vertex = 0; vertex != run.size(); ++vertex) {
        if (!points || !run.IsEmpty(vertex)) {
          return false;
        }
      }
    }
  }
  return true;
}

void GeometryTree::Write(const Node& node, ShapeWriter& writer) const {
  containers::SmallVector<uint32_t, 16> ends;
  const auto end_until = [&](uint32_t at) {
    while (!ends.empty() && ends.back() == at) {
      writer.End();
      ends.pop_back();
    }
  };
  for (auto at = static_cast<uint32_t>(&node - _nodes.data()); at != node.end;
       ++at) {
    const auto& own = _nodes[at];
    writer.Begin(own.shape, own.parts);
    for (const auto& run : RunsOf(own)) {
      writer.Part(run);
    }
    ends.push_back(own.end);
    end_until(at + 1);
  }
}

void Write(const GeometryTree& tree, const Member& member,
           ShapeWriter& writer) {
  if (member.node) {
    tree.Write(*member.node, writer);
    return;
  }
  writer.Begin(member.shape, 1);
  writer.Part(member.vertices);
  writer.End();
}

void WriteByType(const GeometryTree& tree, ShapeWriter& writer) {
  using enum duckdb::GeometryType;
  const auto& root = tree.Root();
  const auto axes = root.shape.vertex;
  std::array<uint32_t, 4> counts{};
  ForEachLeaf(tree, root, [&](const Member& member) {
    ++counts[static_cast<size_t>(member.shape.type)];
  });
  const auto kinds = 4 - absl::c_count(counts, 0);
  if (kinds == 0) {
    writer.Empty(root.shape);
    return;
  }
  if (kinds > 1) {
    writer.Begin({GEOMETRYCOLLECTION, axes}, static_cast<uint32_t>(kinds));
  }
  for (const auto type : {POINT, LINESTRING, POLYGON}) {
    const auto count = counts[static_cast<size_t>(type)];
    if (count > 1) {
      constexpr uint8_t kToMulti = 3;
      const auto multi = static_cast<duckdb::GeometryType>(
        static_cast<uint8_t>(type) + kToMulti);
      writer.Begin({multi, axes}, count);
    }
    if (count != 0) {
      ForEachLeaf(tree, root, [&](const Member& member) {
        if (member.shape.type == type) {
          Write(tree, member, writer);
        }
      });
    }
  }
}

}  // namespace irs::geo
