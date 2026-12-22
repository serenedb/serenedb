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

#include "iresearch/index/path_tree.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/str_format.h>

#include <cstring>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {
namespace {

inline constexpr bytes_view kArrayStep{kPathArrayStep,
                                       std::size(kPathArrayStep)};
inline constexpr bytes_view kDescendantStep{kPathDescendantStep,
                                            std::size(kPathDescendantStep)};

[[noreturn]] IRS_NO_INLINE void ThrowPathTooLong(size_t size) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
    ERR_MSG("a JSON path of ", size, " bytes exceeds the maximum of ",
            kMaxPathBytes, " bytes in an inverted index"),
    ERR_HINT("Index the keys you search as expressions instead of the whole "
             "column, as in USING inverted ((doc -> 'key') dict)."));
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

void AppendArrayStep(bstring& path) { path += kArrayStep; }

void AppendDescendantStep(bstring& path) { path += kDescendantStep; }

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

bool HasDescendantStep(bytes_view path) noexcept {
  return path.ends_with(kDescendantStep);
}

bytes_view WithoutDescendantStep(bytes_view path) noexcept {
  SDB_ASSERT(HasDescendantStep(path));
  return path.substr(0, path.size() - kDescendantStep.size());
}

std::string PathText(bytes_view path) {
  std::string out{"$"};
  std::string key;
  size_t i = 0;
  while (i < path.size()) {
    if (path.substr(i).starts_with(kArrayStep)) {
      out += "[*]";
      i += kArrayStep.size();
      continue;
    }
    if (path.substr(i) == kDescendantStep) {
      out += ".**";
      break;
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

uint32_t PathTree::AddNode(uint32_t parent, std::string_view key, size_t step,
                           bool elements) {
  const bool root = parent == kNoNode;
  const auto size = (root ? 0 : _nodes[parent].bytes) + step;
  if (size > sizeof(field_id) + kMaxPathBytes) [[unlikely]] {
    ThrowPathTooLong(size - sizeof(field_id));
  }
  SDB_ASSERT(_nodes.size() < kMaxPaths);
  if (!key.empty()) {
    auto* const copy = _bytes.Allocate(key.size());
    std::memcpy(copy, key.data(), key.size());
    key = {reinterpret_cast<const char*>(copy), key.size()};
  }
  const auto node = static_cast<uint32_t>(_nodes.size());
  _nodes.push_back({
    .key = key,
    .parent = parent,
    .depth = static_cast<uint16_t>(root ? 0 : _nodes[parent].depth + 1),
    .bytes = static_cast<uint16_t>(size),
    .through_array = elements || (!root && _nodes[parent].through_array),
  });
  return node;
}

uint32_t PathTree::Root(field_id root) {
  const auto [it, added] = _roots.try_emplace(root, Size());
  if (added) {
    char id[sizeof(field_id)];
    absl::big_endian::Store64(id, root);
    AddNode(kNoNode, {id, sizeof(id)}, sizeof(id), false);
  }
  return it->second;
}

uint32_t PathTree::Member(uint32_t object, std::string_view key) {
  if (const auto it = _members.find(PathMember{object, key});
      it != _members.end()) {
    return it->second;
  }
  const auto node = AddNode(object, key, KeyStepSize(key), false);
  _members.emplace(PathMember{object, _nodes[node].key}, node);
  return node;
}

uint32_t PathTree::Elements(uint32_t array) {
  if (_nodes[array].elements == kNoNode) {
    const auto node = AddNode(array, {}, sizeof(kPathArrayStep), true);
    _nodes[array].elements = node;
  }
  return _nodes[array].elements;
}

size_t PathTree::Memory() const noexcept {
  return _bytes.SizeInBytes() + _nodes.capacity() * sizeof(Node) +
         _members.capacity() * sizeof(decltype(_members)::value_type);
}

void PathTree::ReadKey(uint32_t node, bstring& key) const {
  key.resize_and_overwrite(
    _nodes[node].bytes, [&](byte_type* data, size_t size) {
      for (auto step = node; step != kNoNode; step = _nodes[step].parent) {
        const auto& at = _nodes[step];
        if (at.parent == kNoNode) {
          std::memcpy(data, at.key.data(), at.key.size());
        } else if (auto* const out = data + _nodes[at.parent].bytes;
                   IsElements(step)) {
          std::memcpy(out, kPathArrayStep, sizeof(kPathArrayStep));
        } else {
          WriteKeyStep(out, at.key);
        }
      }
      return size;
    });
}

bool PathTree::StepBefore(uint32_t lhs, uint32_t rhs) const noexcept {
  if (IsElements(lhs)) {
    return !_nodes[rhs].key.empty();
  }
  if (IsElements(rhs)) {
    return _nodes[lhs].key.empty();
  }
  return _nodes[lhs].key < _nodes[rhs].key;
}

bool PathTree::Before(uint32_t lhs, uint32_t rhs) const noexcept {
  auto l = lhs;
  auto r = rhs;
  while (_nodes[l].depth > _nodes[r].depth) {
    l = _nodes[l].parent;
  }
  while (_nodes[r].depth > _nodes[l].depth) {
    r = _nodes[r].parent;
  }
  if (l == r) {
    return _nodes[lhs].depth < _nodes[rhs].depth;
  }
  while (_nodes[l].parent != _nodes[r].parent) {
    l = _nodes[l].parent;
    r = _nodes[r].parent;
  }
  return StepBefore(l, r);
}

PathKeys PathTree::KeysOf(std::vector<uint32_t> nodes) const {
  absl::c_sort(nodes,
               [&](uint32_t lhs, uint32_t rhs) { return Before(lhs, rhs); });
  PathKeys keys;
  keys.Reserve(nodes.size());
  bstring key;
  for (const auto node : nodes) {
    ReadKey(node, key);
    keys.Add(key, node);
  }
  return keys;
}

}  // namespace irs
