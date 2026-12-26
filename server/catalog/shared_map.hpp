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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstddef>
#include <functional>
#include <iterator>
#include <memory>
#include <utility>
#include <vector>

namespace sdb::catalog {

template<typename Key, typename Value, typename Less = std::less<>>
class SharedMap final {
 public:
  const Value* Find(const auto& key) const noexcept {
    const auto* node = _root.get();
    if (!node) {
      return nullptr;
    }
    while (!node->children.empty()) {
      node = node->children[ChildOf(*node, key)].get();
    }
    const auto it = EntryFrom(node->entries, key);
    return it != node->entries.end() && !Less{}(key, it->key) ? &it->value
                                                              : nullptr;
  }

  template<typename Belongs, typename Each>
  void ForEachWhile(const auto& from, const Belongs& belongs,
                    Each&& each) const {
    if (_root) {
      VisitFrom(*_root, from, belongs, each);
    }
  }

  void Put(Key key, Value value) {
    if (!_root) {
      _root = std::make_shared<Node>();
    }
    auto right = PutInto(_root, std::move(key), std::move(value));
    if (!right) {
      return;
    }
    auto root = std::make_shared<Node>();
    root->keys.reserve(2);
    root->keys.push_back(Smallest(*_root));
    root->keys.push_back(Smallest(*right));
    root->children.reserve(2);
    root->children.push_back(std::move(_root));
    root->children.push_back(std::move(right));
    _root = std::move(root);
  }

  bool Erase(const auto& key) {
    if (!_root || !EraseFrom(_root, key)) {
      return false;
    }
    while (_root->children.size() == 1) {
      auto child = _root->children.front();
      _root = std::move(child);
    }
    if (_root->Size() == 0) {
      _root.reset();
    }
    return true;
  }

 private:
  static constexpr size_t kMax = 32;
  static constexpr size_t kMin = kMax / 4;

  struct Entry {
    Key key;
    [[no_unique_address]] Value value;
  };

  struct Node;
  using NodePtr = std::shared_ptr<Node>;

  struct Node {
    size_t Size() const noexcept {
      return children.empty() ? entries.size() : children.size();
    }

    std::vector<Entry> entries;
    std::vector<Key> keys;
    std::vector<NodePtr> children;
  };

  static auto EntryFrom(auto& entries, const auto& key) noexcept {
    return std::lower_bound(
      entries.begin(), entries.end(), key,
      [](const Entry& entry, const auto& k) { return Less{}(entry.key, k); });
  }

  static size_t ChildOf(const Node& node, const auto& key) noexcept {
    const auto it = std::upper_bound(
      node.keys.begin(), node.keys.end(), key,
      [](const auto& k, const Key& first) { return Less{}(k, first); });
    return it == node.keys.begin()
             ? 0
             : static_cast<size_t>(it - node.keys.begin()) - 1;
  }

  static const Key& Smallest(const Node& node) noexcept {
    return node.children.empty() ? node.entries.front().key : node.keys.front();
  }

  static void Own(NodePtr& node) {
    if (node.use_count() != 1) {
      node = std::make_shared<Node>(*node);
    }
  }

  template<typename T>
  static std::vector<T> CutHalf(std::vector<T>& from) {
    const auto middle = from.begin() + from.size() / 2;
    std::vector<T> right{std::make_move_iterator(middle),
                         std::make_move_iterator(from.end())};
    from.erase(middle, from.end());
    return right;
  }

  static NodePtr Split(Node& node) {
    if (node.Size() <= kMax) {
      return nullptr;
    }
    auto right = std::make_shared<Node>();
    if (node.children.empty()) {
      right->entries = CutHalf(node.entries);
    } else {
      right->keys = CutHalf(node.keys);
      right->children = CutHalf(node.children);
    }
    return right;
  }

  static NodePtr PutInto(NodePtr& shared, Key&& key, Value&& value) {
    Own(shared);
    auto& node = *shared;
    if (node.children.empty()) {
      const auto it = EntryFrom(node.entries, key);
      if (it != node.entries.end() && !Less{}(key, it->key)) {
        it->value = std::move(value);
        return nullptr;
      }
      node.entries.insert(it, Entry{std::move(key), std::move(value)});
      return Split(node);
    }
    const auto i = ChildOf(node, key);
    if (i == 0 && Less{}(key, node.keys[0])) {
      node.keys[0] = key;
    }
    auto right = PutInto(node.children[i], std::move(key), std::move(value));
    if (!right) {
      return nullptr;
    }
    node.keys.insert(node.keys.begin() + i + 1, Smallest(*right));
    node.children.insert(node.children.begin() + i + 1, std::move(right));
    return Split(node);
  }

  static bool EraseFrom(NodePtr& shared, const auto& key) {
    Own(shared);
    auto& node = *shared;
    if (node.children.empty()) {
      const auto it = EntryFrom(node.entries, key);
      if (it == node.entries.end() || Less{}(key, it->key)) {
        return false;
      }
      node.entries.erase(it);
      return true;
    }
    const auto i = ChildOf(node, key);
    if (!EraseFrom(node.children[i], key)) {
      return false;
    }
    if (node.children[i]->Size() == 0) {
      node.keys.erase(node.keys.begin() + i);
      node.children.erase(node.children.begin() + i);
    } else if (node.children[i]->Size() < kMin && node.children.size() > 1) {
      Merge(node, i + 1 < node.children.size() ? i : i - 1);
    }
    return true;
  }

  static void Merge(Node& node, size_t left) {
    if (node.children[left]->Size() + node.children[left + 1]->Size() > kMax) {
      return;
    }
    Own(node.children[left]);
    auto& to = *node.children[left];
    const auto& from = *node.children[left + 1];
    to.entries.insert(to.entries.end(), from.entries.begin(),
                      from.entries.end());
    to.keys.insert(to.keys.end(), from.keys.begin(), from.keys.end());
    to.children.insert(to.children.end(), from.children.begin(),
                       from.children.end());
    node.keys.erase(node.keys.begin() + left + 1);
    node.children.erase(node.children.begin() + left + 1);
  }

  static bool VisitEntries(auto it, const std::vector<Entry>& entries,
                           const auto& belongs, auto& each) {
    if (it == entries.end()) {
      return true;
    }
    const bool all = belongs(entries.back().key);
    for (; it != entries.end(); ++it) {
      if (!all && !belongs(it->key)) {
        return false;
      }
      each(it->key, it->value);
    }
    return true;
  }

  static bool Visit(const Node& node, const auto& belongs, auto& each) {
    if (node.children.empty()) {
      return VisitEntries(node.entries.begin(), node.entries, belongs, each);
    }
    return absl::c_all_of(node.children, [&](const NodePtr& child) {
      return Visit(*child, belongs, each);
    });
  }

  static bool VisitFrom(const Node& node, const auto& from, const auto& belongs,
                        auto& each) {
    if (node.children.empty()) {
      return VisitEntries(EntryFrom(node.entries, from), node.entries, belongs,
                          each);
    }
    const auto first = node.children.begin() + ChildOf(node, from);
    return VisitFrom(**first, from, belongs, each) &&
           std::all_of(first + 1, node.children.end(),
                       [&](const NodePtr& child) {
                         return Visit(*child, belongs, each);
                       });
  }

  NodePtr _root;
};

}  // namespace sdb::catalog
