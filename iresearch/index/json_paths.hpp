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

#include <simdjson.h>

#include <cstdint>
#include <iresearch/storage/arena_allocator.hpp>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/json_leaf.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

inline constexpr byte_type kPathStepEnd = 0;
inline constexpr byte_type kPathEscape = 1;
inline constexpr byte_type kPathEscapedEnd = 1;
inline constexpr byte_type kPathEscapedEscape = 2;
inline constexpr byte_type kPathArrayStep[] = {kPathEscape, kPathStepEnd};

size_t KeyStepSize(std::string_view key) noexcept;
byte_type* WriteKeyStep(byte_type* out, std::string_view key) noexcept;

void AppendKeyStep(bstring& path, std::string_view key);
void AppendArrayStep(bstring& path);

bool HasArrayStep(bytes_view path) noexcept;

std::string PathText(bytes_view path);

struct JsonPathLeaf {
  uint32_t node;
  doc_id_t doc;
  JsonLeaf value;
};

class JsonPaths {
 public:
  static constexpr uint32_t kNoNode = std::numeric_limits<uint32_t>::max();

  JsonPaths();

  uint32_t Root(field_id root);

  void Walk(uint32_t root, doc_id_t doc, std::string_view json,
            duckdb::ArenaAllocator& strings, std::vector<JsonPathLeaf>& leaves);

  bytes_view Path(uint32_t node) const noexcept { return _nodes[node].path; }
  bool ThroughArray(uint32_t node) const noexcept {
    return _nodes[node].through_array;
  }
  uint32_t Nodes() const noexcept {
    return static_cast<uint32_t>(_nodes.size());
  }

 private:
  struct Node {
    bytes_view path;
    uint64_t object = 0;
    uint32_t array = kNoNode;
    bool through_array = false;
  };

  struct Walking {
    doc_id_t doc;
    duckdb::ArenaAllocator& strings;
    std::vector<JsonPathLeaf>& leaves;
  };

  uint32_t AddNode(uint32_t parent, std::string_view key, bool array);
  uint32_t Child(uint32_t parent, std::string_view key);
  uint32_t ArrayChild(uint32_t parent);
  void WalkValue(simdjson::ondemand::value value, uint32_t node,
                 Walking& walking);

  simdjson::ondemand::parser _parser;
  std::string _padded;
  bstring _key;
  duckdb::ArenaAllocator _bytes;
  std::vector<Node> _nodes;
  containers::FlatHashMap<bytes_view, uint32_t> _children;
  containers::FlatHashMap<field_id, uint32_t> _roots;
  uint64_t _objects = 0;
};

}  // namespace irs
