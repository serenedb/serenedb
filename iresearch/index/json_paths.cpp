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

#include <absl/strings/str_format.h>

#include <cstring>

#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {
namespace {

[[noreturn]] IRS_NO_INLINE void ThrowUnwalkable(simdjson::error_code error) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                  ERR_MSG("could not index the paths of a JSON document: ",
                          simdjson::error_message(error)));
}

void Check(simdjson::error_code error) {
  if (error != simdjson::SUCCESS) [[unlikely]] {
    ThrowUnwalkable(error);
  }
}

bool IsIdentifier(std::string_view key) noexcept {
  if (key.empty() || (key[0] >= '0' && key[0] <= '9')) {
    return false;
  }
  for (const char c : key) {
    if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
          (c >= '0' && c <= '9') || c == '_')) {
      return false;
    }
  }
  return true;
}

void AppendQuotedKey(std::string& out, std::string_view key) {
  out += '"';
  for (const char c : key) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      default:
        if (static_cast<unsigned char>(c) < 0x20) {
          absl::StrAppendFormat(&out, "\\u%04x", static_cast<unsigned char>(c));
        } else {
          out += c;
        }
    }
  }
  out += '"';
}

}  // namespace

size_t KeyStepSize(std::string_view key) noexcept {
  size_t size = key.size() + 1;
  for (const char c : key) {
    size += static_cast<byte_type>(c) <= kPathEscape;
  }
  return size;
}

byte_type* WriteKeyStep(byte_type* out, std::string_view key) noexcept {
  for (const char c : key) {
    const auto b = static_cast<byte_type>(c);
    if (b <= kPathEscape) {
      *out++ = kPathEscape;
      *out++ = b == kPathStepEnd ? kPathEscapedEnd : kPathEscapedEscape;
    } else {
      *out++ = b;
    }
  }
  *out++ = kPathStepEnd;
  return out;
}

void AppendKeyStep(bstring& path, std::string_view key) {
  const auto size = path.size();
  path.resize_and_overwrite(size + KeyStepSize(key),
                            [&](byte_type* data, size_t n) {
                              WriteKeyStep(data + size, key);
                              return n;
                            });
}

void AppendArrayStep(bstring& path) {
  path.append(std::begin(kPathArrayStep), std::end(kPathArrayStep));
}

bool HasArrayStep(bytes_view path) noexcept {
  for (size_t i = 0; i + 1 < path.size(); ++i) {
    if (path[i] == kPathEscape) {
      if (path[i + 1] == kPathStepEnd) {
        return true;
      }
      ++i;
    }
  }
  return false;
}

std::string PathText(bytes_view path) {
  std::string out{"$"};
  std::string key;
  size_t i = 0;
  while (i < path.size()) {
    if (path[i] == kPathEscape && i + 1 < path.size() &&
        path[i + 1] == kPathStepEnd) {
      out += "[*]";
      i += 2;
      continue;
    }
    key.clear();
    for (; i < path.size() && path[i] != kPathStepEnd; ++i) {
      if (path[i] == kPathEscape && i + 1 < path.size()) {
        ++i;
        key += path[i] == kPathEscapedEnd ? '\0' : '\x01';
      } else {
        key += static_cast<char>(path[i]);
      }
    }
    ++i;
    out += '.';
    if (IsIdentifier(key)) {
      out += key;
    } else {
      AppendQuotedKey(out, key);
    }
  }
  return out;
}

JsonPaths::JsonPaths() : _bytes{duckdb::Allocator::DefaultAllocator()} {}

uint32_t JsonPaths::AddNode(uint32_t parent, std::string_view key, bool array) {
  const auto node = static_cast<uint32_t>(_nodes.size());
  auto& added = _nodes.emplace_back();
  if (parent == kNoNode) {
    return node;
  }
  const auto& from = _nodes[parent];
  const auto step = array ? sizeof(kPathArrayStep) : KeyStepSize(key);
  auto* const out = _bytes.Allocate(from.path.size() + step);
  if (!from.path.empty()) {
    std::memcpy(out, from.path.data(), from.path.size());
  }
  if (array) {
    std::memcpy(out + from.path.size(), kPathArrayStep, step);
  } else {
    WriteKeyStep(out + from.path.size(), key);
  }
  added.path = {out, from.path.size() + step};
  added.through_array = array || from.through_array;
  return node;
}

uint32_t JsonPaths::Root(field_id root) {
  return _roots
    .lazy_emplace(
      root,
      [&](const auto& emplace) { emplace(root, AddNode(kNoNode, {}, false)); })
    ->second;
}

uint32_t JsonPaths::Child(uint32_t parent, std::string_view key) {
  _key.resize_and_overwrite(
    sizeof(parent) + key.size(), [&](byte_type* data, size_t n) {
      std::memcpy(data, &parent, sizeof(parent));
      std::memcpy(data + sizeof(parent), key.data(), key.size());
      return n;
    });
  return _children
    .lazy_emplace(bytes_view{_key},
                  [&](const auto& emplace) {
                    auto* const stored = _bytes.Allocate(_key.size());
                    std::memcpy(stored, _key.data(), _key.size());
                    emplace(bytes_view{stored, _key.size()},
                            AddNode(parent, key, false));
                  })
    ->second;
}

uint32_t JsonPaths::ArrayChild(uint32_t parent) {
  if (_nodes[parent].array == kNoNode) {
    const auto child = AddNode(parent, {}, true);
    _nodes[parent].array = child;
  }
  return _nodes[parent].array;
}

void JsonPaths::Walk(uint32_t root, doc_id_t doc, std::string_view json,
                     duckdb::ArenaAllocator& strings,
                     std::vector<JsonPathLeaf>& leaves) {
  _padded.resize_and_overwrite(
    json.size() + simdjson::SIMDJSON_PADDING, [&](char* data, size_t n) {
      std::memcpy(data, json.data(), json.size());
      std::memset(data + json.size(), 0, simdjson::SIMDJSON_PADDING);
      return n;
    });
  simdjson::ondemand::document document;
  Check(
    _parser.iterate(_padded.data(), json.size(), _padded.size()).get(document));
  simdjson::ondemand::value value;
  Check(document.get_value().get(value));
  Walking walking{.doc = doc, .strings = strings, .leaves = leaves};
  WalkValue(value, root, walking);
}

void JsonPaths::WalkValue(simdjson::ondemand::value value, uint32_t node,
                          Walking& walking) {
  simdjson::ondemand::json_type type{};
  Check(value.type().get(type));
  switch (type) {
    case simdjson::ondemand::json_type::object: {
      simdjson::ondemand::object object;
      Check(value.get_object().get(object));
      const auto stamp = ++_objects;
      for (auto member : object) {
        simdjson::ondemand::field field;
        Check(member.get(field));
        std::string_view key;
        Check(field.unescaped_key().get(key));
        const auto child = Child(node, key);
        if (_nodes[child].object == stamp) {
          continue;
        }
        _nodes[child].object = stamp;
        WalkValue(field.value(), child, walking);
      }
      return;
    }
    case simdjson::ondemand::json_type::array: {
      simdjson::ondemand::array array;
      Check(value.get_array().get(array));
      const auto child = ArrayChild(node);
      for (auto element : array) {
        simdjson::ondemand::value item;
        Check(element.get(item));
        WalkValue(item, child, walking);
      }
      return;
    }
    case simdjson::ondemand::json_type::string: {
      std::string_view string;
      Check(value.get_string().get(string));
      if (!string.empty()) {
        auto* const copy = walking.strings.Allocate(string.size());
        std::memcpy(copy, string.data(), string.size());
        string = {reinterpret_cast<const char*>(copy), string.size()};
      }
      walking.leaves.emplace_back(
        node, walking.doc,
        JsonLeaf{.kind = JsonLeafKind::String, .string = string});
      return;
    }
    case simdjson::ondemand::json_type::number: {
      double number = 0;
      if (value.get_double().get(number) == simdjson::SUCCESS) {
        walking.leaves.emplace_back(
          node, walking.doc,
          JsonLeaf{.kind = JsonLeafKind::Number, .number = number});
      }
      return;
    }
    case simdjson::ondemand::json_type::boolean: {
      bool boolean = false;
      Check(value.get_bool().get(boolean));
      walking.leaves.emplace_back(
        node, walking.doc,
        JsonLeaf{.kind = JsonLeafKind::Bool, .boolean = boolean});
      return;
    }
    case simdjson::ondemand::json_type::null:
      walking.leaves.emplace_back(node, walking.doc,
                                  JsonLeaf{.kind = JsonLeafKind::Null});
      return;
    default:
      ThrowUnwalkable(simdjson::INCORRECT_TYPE);
  }
}

}  // namespace irs
