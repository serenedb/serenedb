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
#include <string_view>
#include <vector>

#include "iresearch/common/json_document.hpp"
#include "iresearch/index/path_tree.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

struct JsonPathLeaf {
  uint32_t node;
  doc_id_t doc;
  duckdb::JSONNode value;
};

class JsonPaths {
 public:
  JsonPaths();

  void Walk(PathTree& tree, uint32_t root, doc_id_t doc, std::string_view json,
            duckdb::ArenaAllocator& strings, std::vector<JsonPathLeaf>& leaves);

 private:
  struct Frame {
    const duckdb::JSONNode* next;
    uint64_t object;
    uint32_t remaining;
    uint32_t node;
    uint32_t member = PathTree::kNoNode;
  };

  duckdb::JSONTreeParser _parser;
  std::vector<Frame> _frames;
};

}  // namespace irs
