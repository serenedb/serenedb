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

#include <array>
#include <bit>
#include <cstdint>
#include <memory>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "server/catalog/oid.hpp"

namespace sdb::catalog {

template<typename Value>
class SharedArray final {
 public:
  const Value& operator[](Oid oid) const noexcept {
    const auto* node = _root.get();
    if (!node || !Covers(oid)) {
      return kNone;
    }
    for (auto shift = _bits - kBits; shift != 0; shift -= kBits) {
      node = static_cast<const Inner*>(node)->slots[SlotOf(oid, shift)].get();
      if (!node) {
        return kNone;
      }
    }
    return static_cast<const Leaf*>(node)->slots[SlotOf(oid, 0)];
  }

  template<typename Each>
  void ForEach(Each&& each) const {
    if (_root) {
      Visit(*_root, _bits - kBits, each);
    }
  }

  void Put(Oid oid, Value value) {
    SDB_ASSERT(value);
    if (!_root) {
      _root = std::make_shared<Leaf>();
      _bits = kBits;
      _first = oid / kSlots * kSlots;
    }
    while (!Covers(oid)) {
      auto above = std::make_shared<Inner>();
      const auto slot = SlotOf(_first, _bits);
      above->used = Bit(slot);
      above->slots[slot] = std::move(_root);
      _root = std::move(above);
      _bits += kBits;
      _first = static_cast<Oid>(uint64_t{_first} >> _bits << _bits);
    }
    PutInto(_root, _bits - kBits, oid, std::move(value));
  }

  void Erase(Oid oid) {
    if (!(*this)[oid]) {
      return;
    }
    EraseFrom(_root, _bits - kBits, oid);
    if (_root->used == 0) {
      _root.reset();
    }
  }

 private:
  static constexpr uint32_t kBits = 5;
  static constexpr uint32_t kSlots = 1 << kBits;
  static constinit inline const Value kNone{};

  struct Node {
    uint32_t used = 0;
  };
  using NodePtr = std::shared_ptr<Node>;

  template<typename Slot>
  struct NodeOf : Node {
    std::array<Slot, kSlots> slots{};
  };
  using Leaf = NodeOf<Value>;
  using Inner = NodeOf<NodePtr>;

  static uint32_t SlotOf(Oid oid, uint32_t shift) noexcept {
    return static_cast<uint32_t>(uint64_t{oid} >> shift) % kSlots;
  }
  static uint32_t Bit(uint32_t slot) noexcept { return uint32_t{1} << slot; }

  bool Covers(Oid oid) const noexcept {
    return uint64_t{oid ^ _first} >> _bits == 0;
  }

  template<typename T>
  static T& Own(NodePtr& node) {
    if (node.use_count() != 1) {
      node = std::make_shared<T>(static_cast<const T&>(*node));
    }
    return static_cast<T&>(*node);
  }

  static void PutInto(NodePtr& node, uint32_t shift, Oid oid, Value&& value) {
    const auto slot = SlotOf(oid, shift);
    if (shift == 0) {
      auto& leaf = Own<Leaf>(node);
      leaf.used |= Bit(slot);
      leaf.slots[slot] = std::move(value);
      return;
    }
    auto& inner = Own<Inner>(node);
    auto& below = inner.slots[slot];
    if (!below) {
      inner.used |= Bit(slot);
      if (shift == kBits) {
        below = std::make_shared<Leaf>();
      } else {
        below = std::make_shared<Inner>();
      }
    }
    PutInto(below, shift - kBits, oid, std::move(value));
  }

  static void EraseFrom(NodePtr& node, uint32_t shift, Oid oid) {
    const auto slot = SlotOf(oid, shift);
    if (shift == 0) {
      auto& leaf = Own<Leaf>(node);
      leaf.used &= ~Bit(slot);
      leaf.slots[slot] = {};
      return;
    }
    auto& inner = Own<Inner>(node);
    auto& below = inner.slots[slot];
    EraseFrom(below, shift - kBits, oid);
    if (below->used == 0) {
      inner.used &= ~Bit(slot);
      below.reset();
    }
  }

  static void Visit(const Node& node, uint32_t shift, auto& each) {
    for (auto used = node.used; used != 0; used &= used - 1) {
      const auto slot = std::countr_zero(used);
      if (shift == 0) {
        each(static_cast<const Leaf&>(node).slots[slot]);
      } else {
        Visit(*static_cast<const Inner&>(node).slots[slot], shift - kBits,
              each);
      }
    }
  }

  NodePtr _root;
  uint32_t _bits = 0;
  Oid _first = 0;
};

}  // namespace sdb::catalog
