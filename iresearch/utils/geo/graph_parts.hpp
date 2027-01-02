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

#include "iresearch/utils/geo/edge_tree.hpp"
#include "iresearch/utils/geo/line_graph.hpp"

namespace irs::geo {

class GraphParts {
 public:
  struct Part {
    Point west;
    uint32_t outer;
  };

  void Find(const LineGraph& graph);

  std::span<const Part> All() const noexcept { return _parts; }

  uint32_t Around(const Part& part);

 private:
  void FindWest(const LineGraph& graph, uint32_t edge, Part& part) const;

  const LineGraph* _graph = nullptr;
  std::vector<Part> _parts;
  std::vector<uint8_t> _seen;
  std::vector<uint8_t> _is_walked;
  std::vector<uint32_t> _open;
  EdgeTree _tree;
  std::vector<EdgeTree::Node> _open_nodes;
  bool _has_tree = false;
};

}  // namespace irs::geo
