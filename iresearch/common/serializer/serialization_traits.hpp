////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <queue>
#include <set>
#include <type_traits>
#include <vector>

#include "iresearch/common/identifier.hpp"
#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/optionally_owned_ptr.hpp"
#include "iresearch/common/projection_index.hpp"
#include "iresearch/common/table_index.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {

class Serializer;    // Forward declare
class Deserializer;  // Forward declare

typedef uint16_t field_id_t;
const field_id_t MESSAGE_TERMINATOR_FIELD_ID = 0xFFFF;

// NOLINTBEGIN: match STL case
// Check for anything implementing a `void Serialize(Serializer &Serializer)`
// method
template<typename T, typename = T>
struct has_serialize : std::false_type {};

template<typename T>
struct has_serialize<
  T, typename std::enable_if<std::is_same<decltype(std::declval<T>().Serialize(
                                            std::declval<Serializer&>())),
                                          void>::value,
                             T>::type> : std::true_type {};

template<typename T, typename = T>
struct has_deserialize : std::false_type {};

// Accept `static unique_ptr<T> Deserialize(Deserializer& deserializer)`
template<typename T>
struct has_deserialize<T,
                       typename std::enable_if<
                         std::is_same<decltype(T::Deserialize),
                                      std::unique_ptr<T>(Deserializer&)>::value,
                         T>::type> : std::true_type {};

// Accept `static shared_ptr<T> Deserialize(Deserializer& deserializer)`
template<typename T>
struct has_deserialize<T,
                       typename std::enable_if<
                         std::is_same<decltype(T::Deserialize),
                                      std::shared_ptr<T>(Deserializer&)>::value,
                         T>::type> : std::true_type {};

// Accept `static T Deserialize(Deserializer& deserializer)`
template<typename T>
struct has_deserialize<
  T,
  typename std::enable_if<
    std::is_same<decltype(T::Deserialize), T(Deserializer&)>::value, T>::type>
  : std::true_type {};

// Check if T is a vector, and provide access to the inner type
template<typename T>
struct is_vector : std::false_type {};
template<typename T>
struct is_vector<typename std::vector<T>> : std::true_type {
  typedef T ELEMENT_TYPE;
};

// Check if T is a unordered map, and provide access to the inner type
template<typename T>
struct is_unordered_map : std::false_type {};
template<typename K, typename V, typename Hash, typename Equal,
         typename Allocator>
struct is_unordered_map<
  irs::containers::NodeHashMap<K, V, Hash, Equal, Allocator>> : std::true_type {
  typedef K KEY_TYPE;
  typedef V VALUE_TYPE;
  typedef Hash HASH_TYPE;
  typedef Equal EQUAL_TYPE;
};

template<typename T>
struct is_map : std::false_type {};
template<typename... Args>
struct is_map<typename std::map<Args...>> : std::true_type {
  typedef typename std::tuple_element<0, std::tuple<Args...>>::type KEY_TYPE;
  typedef typename std::tuple_element<1, std::tuple<Args...>>::type VALUE_TYPE;
  typedef typename std::tuple_element<2, std::tuple<Args...>>::type HASH_TYPE;
  typedef typename std::tuple_element<3, std::tuple<Args...>>::type EQUAL_TYPE;
};

template<typename T>
struct is_insertion_preserving_map : std::false_type {};
template<typename... Args>
struct is_insertion_preserving_map<
  typename duckdb::InsertionOrderPreservingMap<Args...>> : std::true_type {
  typedef typename std::tuple_element<0, std::tuple<Args...>>::type VALUE_TYPE;
  typedef
    typename duckdb::InsertionOrderPreservingMap<Args...>::key_type KEY_TYPE;
};

template<typename T>
struct is_queue : std::false_type {};
template<typename T>
struct is_queue<typename std::priority_queue<T>> : std::true_type {
  typedef T ELEMENT_TYPE;
};

template<typename T>
struct is_unique_ptr : std::false_type {};
template<typename T>
struct is_unique_ptr<std::unique_ptr<T>> : std::true_type {
  typedef T ELEMENT_TYPE;
};

template<typename T>
struct is_shared_ptr : std::false_type {};
template<typename T>
struct is_shared_ptr<std::shared_ptr<T>> : std::true_type {
  typedef T ELEMENT_TYPE;
};

template<typename T>
struct is_optional_ptr : std::false_type {};
template<typename T>
struct is_optional_ptr<optional_ptr<T>> : std::true_type {
  typedef T ELEMENT_TYPE;
};

template<typename T>
struct is_optionally_owned_ptr : std::false_type {};
template<typename T>
struct is_optionally_owned_ptr<optionally_owned_ptr<T>> : std::true_type {
  typedef T ELEMENT_TYPE;
};

template<typename T>
struct is_pair : std::false_type {};
template<typename T, typename U>
struct is_pair<std::pair<T, U>> : std::true_type {
  typedef T FIRST_TYPE;
  typedef U SECOND_TYPE;
};

template<typename T>
struct is_unordered_set : std::false_type {};
template<typename T, typename Hash, typename Equal, typename Allocator>
struct is_unordered_set<irs::containers::NodeHashSet<T, Hash, Equal, Allocator>>
  : std::true_type {
  typedef T ELEMENT_TYPE;
  typedef Hash HASH_TYPE;
  typedef Equal EQUAL_TYPE;
};

template<typename T>
struct is_set : std::false_type {};
template<typename... Args>
struct is_set<std::set<Args...>> : std::true_type {
  typedef
    typename std::tuple_element<0, std::tuple<Args...>>::type ELEMENT_TYPE;
  typedef typename std::tuple_element<1, std::tuple<Args...>>::type HASH_TYPE;
  typedef typename std::tuple_element<2, std::tuple<Args...>>::type EQUAL_TYPE;
};

template<typename T>
struct is_atomic : std::false_type {};

template<typename T>
struct is_atomic<std::atomic<T>> : std::true_type {
  typedef T TYPE;
};

template<typename T>
struct is_duckdb_optional : std::false_type {};

template<typename T>
struct is_duckdb_optional<std::optional<T>> : std::true_type {
  typedef T ELEMENT_TYPE;
};

// NOLINTEND

struct SerializationDefaultValue {
  template<typename T = void>
  static inline typename std::enable_if<is_atomic<T>::value, T>::type
  GetDefault() {
    using INNER = typename is_atomic<T>::TYPE;
    return static_cast<T>(GetDefault<INNER>());
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_atomic<T>::value, T>::type& value) {
    using INNER = typename is_atomic<T>::TYPE;
    return value == GetDefault<INNER>();
  }

  template<typename T = void>
  static inline typename std::enable_if<std::is_arithmetic<T>::value, T>::type
  GetDefault() {
    return static_cast<T>(0);
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<std::is_arithmetic<T>::value, T>::type&
      value) {
    return value == static_cast<T>(0);
  }

  template<typename T = void>
  static inline typename std::enable_if<is_unique_ptr<T>::value, T>::type
  GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_unique_ptr<T>::value, T>::type& value) {
    return !value;
  }

  template<typename T = void>
  static inline typename std::enable_if<is_optional_ptr<T>::value, T>::type
  GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_optional_ptr<T>::value, T>::type& value) {
    return !value;
  }

  template<typename T = void>
  static inline
    typename std::enable_if<is_optionally_owned_ptr<T>::value, T>::type
    GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_optionally_owned_ptr<T>::value, T>::type&
      value) {
    return !value;
  }

  template<typename T = void>
  static inline typename std::enable_if<is_shared_ptr<T>::value, T>::type
  GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_shared_ptr<T>::value, T>::type& value) {
    return !value;
  }

  template<typename T = void>
  static inline typename std::enable_if<is_vector<T>::value, T>::type
  GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_vector<T>::value, T>::type& value) {
    return value.empty();
  }

  template<typename T = void>
  static inline typename std::enable_if<is_queue<T>::value, T>::type
  GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_queue<T>::value, T>::type& value) {
    return value.empty();
  }

  template<typename T = void>
  static inline typename std::enable_if<is_unordered_set<T>::value, T>::type
  GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_unordered_set<T>::value, T>::type& value) {
    return value.empty();
  }

  template<typename T = void>
  static inline typename std::enable_if<is_unordered_map<T>::value, T>::type
  GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_unordered_map<T>::value, T>::type& value) {
    return value.empty();
  }

  template<typename T = void>
  static inline typename std::enable_if<is_map<T>::value, T>::type
  GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_map<T>::value, T>::type& value) {
    return value.empty();
  }

  template<typename T = void>
  static inline
    typename std::enable_if<is_insertion_preserving_map<T>::value, T>::type
    GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_insertion_preserving_map<T>::value,
                                  T>::type& value) {
    return value.empty();
  }

  template<typename T = void>
  static inline
    typename std::enable_if<std::is_same<T, std::string>::value, T>::type
    GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<std::is_same<T, std::string>::value, T>::type&
      value) {
    return value.empty();
  }

  template<typename T = void>
  static inline
    typename std::enable_if<std::is_same<T, Identifier>::value, T>::type
    GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<std::is_same<T, Identifier>::value, T>::type&
      value) {
    return value.empty();
  }

  template<typename T = void>
  static inline
    typename std::enable_if<std::is_same<T, optional_idx>::value, T>::type
    GetDefault() {
    return optional_idx();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<std::is_same<T, optional_idx>::value,
                                  T>::type& value) {
    return !value.IsValid();
  }

  template<typename T = void>
  static inline typename std::enable_if<is_duckdb_optional<T>::value, T>::type
  GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_duckdb_optional<T>::value, T>::type&
      value) {
    return !value;
  }

  template<typename T = void>
  static inline
    typename std::enable_if<std::is_same<T, TableIndex>::value, T>::type
    GetDefault() {
    return TableIndex(0);
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<std::is_same<T, TableIndex>::value, T>::type&
      value) {
    return value.index == 0;
  }

  template<typename T = void>
  static inline
    typename std::enable_if<std::is_same<T, ProjectionIndex>::value, T>::type
    GetDefault() {
    return ProjectionIndex(0);
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<std::is_same<T, ProjectionIndex>::value,
                                  T>::type& value) {
    return value.GetIndexUnsafe() == 0;
  }
};

}  // namespace duckdb
