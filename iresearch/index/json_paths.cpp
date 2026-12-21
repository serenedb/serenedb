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

void MakeNumber(duckdb::JSONNode& leaf, double number) noexcept {
  leaf.type = duckdb::JSONValueType::DOUBLE;
  leaf.real = number;
}

void KeepLeaf(const duckdb::JSONNode& value, std::string_view json,
              duckdb::ArenaAllocator& strings, duckdb::JSONNode& leaf) {
  switch (value.type) {
    using enum duckdb::JSONValueType;
    case STRING: {
      const auto string = value.GetString();
      if (!PointsInto(string, json)) {
        auto* const copy = strings.Allocate(string.size());
        std::memcpy(copy, string.data(), string.size());
        leaf.str = reinterpret_cast<const char*>(copy);
      }
      return;
    }
    case UNSIGNED_INTEGER:
      return MakeNumber(leaf, static_cast<double>(value.unsigned_integer));
    case SIGNED_INTEGER:
      return MakeNumber(leaf, static_cast<double>(value.signed_integer));
    case RAW: {
      const auto token = value.GetString();
      double number = 0;
      fast_float::from_chars(token.data(), token.data() + token.size(), number);
      return MakeNumber(leaf, number);
    }
    case DOUBLE:
    case BOOLEAN:
    case JSON_NULL:
      return;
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
      auto& leaf = leaves.emplace_back(node, doc, *value);
      KeepLeaf(*value, json, strings, leaf.value);
    } else {
      if (node != root && !tree.ThroughArray(node)) {
        leaves.emplace_back(node, doc, *value);
      }
      if (value->size != 0) {
        const bool object = value->type == duckdb::JSONValueType::OBJECT;
        _frames.emplace_back(value->First(), object ? tree.NextObject() : 0,
                             value->size, object ? node : tree.Elements(node));
      }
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
        node = tree.MemberAfter(node, frame.member, value->GetString());
        frame.member = node;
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
