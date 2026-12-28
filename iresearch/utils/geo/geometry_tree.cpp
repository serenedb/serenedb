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
  writer.Begin(node.shape, node.parts);
  for (const auto& run : RunsOf(node)) {
    writer.Part(run);
  }
  ForEachChild(node, [&](const Node& child) { Write(child, writer); });
  writer.End();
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

}  // namespace irs::geo
