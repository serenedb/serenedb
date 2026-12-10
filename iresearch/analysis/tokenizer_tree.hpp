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

#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>

#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <ranges>
#include <type_traits>
#include <utility>

#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/error_mapping.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/serializer.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::analysis {

inline constexpr ArenaChunks kTreeChunks{.first = 0, .keep = 0};

template<typename Config>
class TreeChildren {
  template<typename Self>
  using Item = std::conditional_t<std::is_const_v<Self>, const Config, Config>;

 public:
  using value_type = Config;

  TreeChildren() = default;

  explicit TreeChildren(size_t capacity)
    : _items{capacity == 0 ? nullptr : _arena.Allocate<Config>(capacity)},
      _capacity{static_cast<uint32_t>(capacity)} {}

  template<typename Nodes>
  TreeChildren(std::from_range_t, Nodes&& nodes)
    : TreeChildren{std::ranges::size(nodes)} {
    for (auto& node : nodes) {
      Append(std::move(node));
    }
  }

  TreeChildren(TreeChildren&& other) noexcept
    : _arena{std::move(other._arena)},
      _items{std::exchange(other._items, nullptr)},
      _size{std::exchange(other._size, 0)},
      _capacity{std::exchange(other._capacity, 0)} {}

  TreeChildren& operator=(TreeChildren&& other) noexcept {
    if (this != &other) {
      Destroy();
      _arena = std::move(other._arena);
      _items = std::exchange(other._items, nullptr);
      _size = std::exchange(other._size, 0);
      _capacity = std::exchange(other._capacity, 0);
    }
    return *this;
  }

  ~TreeChildren() { Destroy(); }

  void Append(Config node) {
    SDB_ASSERT(_size < _capacity);
    AdoptSubtrees(_arena, node);
    std::construct_at(_items + _size, std::move(node));
    ++_size;
  }

  void Absorb(TreeChildren&& other) noexcept {
    other.Destroy();
    _arena.Adopt(std::move(other._arena));
  }

  Config TakeFront() && {
    SDB_ASSERT(_size == 1);
    Config node = std::move(_items[0]);
    Destroy();
    KeepSubtrees(node, std::move(_arena));
    return node;
  }

  size_t size() const noexcept { return _size; }
  bool empty() const noexcept { return _size == 0; }

  template<typename Self>
  Item<Self>* begin(this Self& self) noexcept {
    return self._items;
  }
  template<typename Self>
  Item<Self>* end(this Self& self) noexcept {
    return self._items + self._size;
  }
  template<typename Self>
  Item<Self>& operator[](this Self& self, size_t i) noexcept {
    SDB_ASSERT(i < self._size);
    return self._items[i];
  }
  template<typename Self>
  Item<Self>& front(this Self& self) noexcept {
    return self[0];
  }

  ArenaAllocator& Arena() noexcept { return _arena; }

 private:
  void Destroy() noexcept {
    std::destroy_n(_items, _size);
    _items = nullptr;
    _size = 0;
    _capacity = 0;
  }

  ArenaAllocator _arena{GlobalAccount(), kTreeChunks};
  Config* _items = nullptr;
  uint32_t _size = 0;
  uint32_t _capacity = 0;
};

template<typename Config>
class TreeChild {
  template<typename Self>
  using Item = std::conditional_t<std::is_const_v<Self>, const Config, Config>;

 public:
  using NullableTag = void;

  TreeChild() = default;

  explicit TreeChild(Config node) {
    AdoptSubtrees(_arena, node);
    _node = MakeArenaUnique<Config>(_arena, std::move(node));
  }

  TreeChild(TreeChild&& other) noexcept
    : _arena{std::move(other._arena)}, _node{std::move(other._node)} {}

  TreeChild& operator=(TreeChild&& other) noexcept {
    if (this != &other) {
      _node.reset();
      _arena = std::move(other._arena);
      _node = std::move(other._node);
    }
    return *this;
  }

  explicit operator bool() const noexcept { return static_cast<bool>(_node); }

  template<typename Self>
  Item<Self>& operator*(this Self& self) noexcept {
    SDB_ASSERT(self._node);
    return *self._node;
  }
  template<typename Self>
  Item<Self>* operator->(this Self& self) noexcept {
    SDB_ASSERT(self._node);
    return self._node.get();
  }

  ArenaAllocator& Arena() noexcept { return _arena; }

 private:
  ArenaAllocator _arena{GlobalAccount(), kTreeChunks};
  ArenaUniquePtr<Config> _node;
};

template<typename Field>
void AdoptSubtree(ArenaAllocator& /*to*/, Field& /*field*/) noexcept {}

template<typename Config>
void AdoptSubtree(ArenaAllocator& to, TreeChildren<Config>& children) noexcept {
  to.Adopt(std::move(children.Arena()));
}

template<typename Config>
void AdoptSubtree(ArenaAllocator& to, TreeChild<Config>& child) noexcept {
  to.Adopt(std::move(child.Arena()));
}

template<typename Field>
void KeepSubtree(Field& /*field*/, ArenaAllocator& /*tree*/) noexcept {}

template<typename Config>
void KeepSubtree(TreeChildren<Config>& children,
                 ArenaAllocator& tree) noexcept {
  children.Arena().Adopt(std::move(tree));
}

template<typename Config>
void KeepSubtree(TreeChild<Config>& child, ArenaAllocator& tree) noexcept {
  child.Arena().Adopt(std::move(tree));
}

template<typename Context, typename Config>
void SerdeWrite(Context ctx, const TreeChildren<Config>& children) {
  static_assert(std::is_same_v<typename Context::Format, utils::TupleFormat>);
  auto& sink = ctx.io();
  sink.OnListBegin(children.size());
  for (const auto& child : children) {
    sink.OnNullableBegin(true);
    utils::WriteTuple(sink, child, ctx.arg());
    sink.OnNullableEnd();
  }
  sink.OnListEnd();
}

template<typename Context, typename Config>
void SerdeRead(Context ctx, TreeChildren<Config>& children) {
  static_assert(std::is_same_v<typename Context::Format, utils::TupleFormat>);
  auto& src = ctx.io();
  const size_t count = src.OnListBegin();
  absl::Cleanup end_list = [&] { src.OnListEnd(); };
  TreeChildren<Config> read{count};
  size_t i = 0;
  try {
    for (; i != count; ++i) {
      if (!src.OnNullableBegin()) {
        THROW_SQL_ERROR(ERR_MSG("a child tokenizer is missing"));
      }
      Config child;
      utils::ReadTuple(src, child, ctx.arg());
      src.OnNullableEnd();
      read.Append(std::move(child));
    }
  } catch (const std::exception& e) {
    irs::pg::ThrowWithContext(absl::StrCat("Failed to read element ", i), e);
  }
  children = std::move(read);
}

template<typename Context, typename Config>
void SerdeRead(Context ctx, TreeChild<Config>& child) {
  static_assert(std::is_same_v<typename Context::Format, utils::TupleFormat>);
  auto& src = ctx.io();
  child = {};
  if (src.OnNullableBegin()) {
    Config node;
    utils::ReadTuple(src, node, ctx.arg());
    child = TreeChild<Config>{std::move(node)};
  }
  src.OnNullableEnd();
}

}  // namespace irs::analysis
