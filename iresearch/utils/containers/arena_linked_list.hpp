////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <type_traits>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"

namespace duckdb {

template<typename T>
class ArenaLinkedList {
 public:
  static_assert(std::is_trivially_destructible<T>::value,
                "T must be trivially destructible");

 public:
  explicit ArenaLinkedList(ArenaAllocator& arena) : arena(arena) {}

  ArenaLinkedList(const ArenaLinkedList&) = delete;
  ArenaLinkedList& operator=(const ArenaLinkedList&) = delete;

 public:
  bool empty() const { return head == nullptr; }

  idx_t size() const { return _size; }

  void push_back(const T& value) {
    auto node = arena.Make<Node>(value);
    auto ptr = head ? &tail->next : &head;
    *ptr = node;
    tail = node;
    _size++;
  }

  template<typename... ARGS>
  void emplace_back(ARGS&&... args) {
    auto node = arena.Make<Node>(std::forward<ARGS>(args)...);
    auto ptr = head ? &tail->next : &head;
    *ptr = node;
    tail = node;
    _size++;
  }

  //! FIXME: eventually remove this.
  T& operator[](const idx_t index) {
    idx_t i = 0;
    for (auto& elem : *this) {
      if (i == index) {
        return elem;
      }
      i++;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("index out of bounds in ArenaLinkedList"));
  }

  //! FIXME: eventually remove this.
  const T& operator[](const idx_t index) const {
    idx_t i = 0;
    for (const auto& elem : *this) {
      if (i == index) {
        return elem;
      }
      i++;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("index out of bounds in ArenaLinkedList"));
  }

  struct Iterator;
  struct ConstIterator;

  Iterator begin();
  Iterator end();
  ConstIterator begin() const;
  ConstIterator end() const;

 private:
  struct Node {
    explicit Node(const T& value_p) : next(nullptr), value(value_p) {}
    Node* next;
    T value;
  };

  ArenaAllocator& arena;
  Node* head = nullptr;
  Node* tail = nullptr;
  idx_t _size = 0;
};

template<typename T>
struct ArenaLinkedList<T>::Iterator {
  Node* node;

  explicit Iterator(Node* node_p) : node(node_p) {}

  T& operator*() { return node->value; }

  Iterator& operator++() {
    node = node->next;
    return *this;
  }

  bool operator==(const Iterator& other) const = default;
};

template<typename T>
struct ArenaLinkedList<T>::ConstIterator {
  const Node* node;

  explicit ConstIterator(const Node* node_p) : node(node_p) {}

  const T& operator*() const { return node->value; }

  ConstIterator& operator++() {
    node = node->next;
    return *this;
  }

  bool operator==(const ConstIterator& other) const = default;
};

template<typename T>
typename ArenaLinkedList<T>::Iterator ArenaLinkedList<T>::begin() {
  return Iterator(head);
}

template<typename T>
typename ArenaLinkedList<T>::Iterator ArenaLinkedList<T>::end() {
  return Iterator(nullptr);
}

template<typename T>
typename ArenaLinkedList<T>::ConstIterator ArenaLinkedList<T>::begin() const {
  return ConstIterator(head);
}

template<typename T>
typename ArenaLinkedList<T>::ConstIterator ArenaLinkedList<T>::end() const {
  return ConstIterator(nullptr);
}

}  // namespace duckdb
