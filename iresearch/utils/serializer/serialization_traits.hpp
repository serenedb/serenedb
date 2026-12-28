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

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <queue>
#include <set>
#include <type_traits>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/types/projection_index.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/memory/optionally_owned_ptr.hpp"
#include "iresearch/utils/optional_idx.hpp"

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

// Check if T is a map or a set of any kind
template<typename T>
  struct is_map : std::bool_constant < requires {
  typename T::key_type;
  typename T::mapped_type;
}>{};
template<typename T>
  struct is_set : std::bool_constant < requires {
  typename T::key_type;
} && !is_map<T>::value>{};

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
  static inline typename std::enable_if<is_set<T>::value, T>::type
  GetDefault() {
    return T();
  }

  template<typename T = void>
  static inline bool IsDefault(
    const typename std::enable_if<is_set<T>::value, T>::type& value) {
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
