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

#include "iresearch/index/json_paths.hpp"

#include <fast_float/fast_float.h>

#include <cstring>

#include "iresearch/json/json_common.hpp"
#include "iresearch/utils/system_compiler.hpp"

namespace irs {
namespace {

bool PointsInto(std::string_view string, std::string_view source) noexcept {
  return reinterpret_cast<uintptr_t>(string.data()) -
           reinterpret_cast<uintptr_t>(source.data()) <
         source.size();
}

JsonLeaf LeafOf(const duckdb::JSONNode& value, std::string_view json,
                duckdb::ArenaAllocator& strings) {
  switch (value.type) {
    using enum duckdb::JSONValueType;
    case STRING: {
      auto string = value.GetString();
      if (!PointsInto(string, json)) {
        auto* const copy = strings.Allocate(string.size());
        std::memcpy(copy, string.data(), string.size());
        string = {reinterpret_cast<const char*>(copy), string.size()};
      }
      return {.kind = JsonLeafKind::String, .string = string};
    }
    case UNSIGNED_INTEGER:
    case SIGNED_INTEGER:
    case DOUBLE:
      return {.kind = JsonLeafKind::Number, .number = value.GetNumber()};
    case RAW: {
      const auto token = value.GetString();
      double number = 0;
      fast_float::from_chars(token.data(), token.data() + token.size(), number);
      return {.kind = JsonLeafKind::Number, .number = number};
    }
    case BOOLEAN:
      return {.kind = JsonLeafKind::Bool, .boolean = value.boolean};
    case JSON_NULL:
      return {.kind = JsonLeafKind::Null};
    case INVALID:
    case ARRAY:
    case OBJECT:
      break;
  }
  SDB_UNREACHABLE();
}

}  // namespace

JsonPaths::JsonPaths() : _parser{duckdb::JSON_TYPE_READ_FLAGS} {}

void JsonPaths::Walk(PathTree& tree, uint32_t root, doc_id_t doc,
                     std::string_view json, duckdb::ArenaAllocator& strings,
                     std::vector<JsonPathLeaf>& leaves) {
  duckdb::JSONParseError error;
  const auto* value = _parser.ParseBorrowed(json.data(), json.size(), error);
  if (!value) [[unlikely]] {
    duckdb::JSONCommon::ThrowParseError(json.data(), json.size(), error);
  }
  _frames.clear();
  auto node = root;
  while (true) {
    if (!value->IsContainer()) {
      leaves.emplace_back(node, doc, LeafOf(*value, json, strings));
    } else if (value->size != 0) {
      const bool object = value->type == duckdb::JSONValueType::OBJECT;
      _frames.emplace_back(value->First(), object ? tree.NextObject() : 0,
                           value->size, object ? node : tree.Elements(node));
    }
    while (true) {
      if (_frames.empty()) {
        return;
      }
      auto& frame = _frames.back();
      if (frame.remaining == 0) {
        _frames.pop_back();
        continue;
      }
      --frame.remaining;
      value = frame.next;
      node = frame.node;
      if (frame.object != 0) {
        node = tree.Member(node, value->GetString());
        ++value;
      }
      frame.next = value->Next();
      if (frame.object == 0 || tree.FirstIn(frame.object, node)) {
        break;
      }
    }
  }
}

}  // namespace irs
