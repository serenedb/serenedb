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

#include <concepts>
#include <cstdint>
#include <memory>
#include <type_traits>

#include "iresearch/types/projection_index.hpp"
#include "iresearch/types/table_index.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

class Serializer;    // Forward declare
class Deserializer;  // Forward declare

using field_id_t = uint16_t;
const field_id_t MESSAGE_TERMINATOR_FIELD_ID = 0xFFFF;

template<typename T>
inline constexpr bool kHasSerialize =
  requires(const T& value, Serializer& serializer) {
    { value.Serialize(serializer) } -> std::same_as<void>;
  };

template<typename T, typename Result>
inline constexpr bool kDeserializesTo = requires {
  requires std::is_same_v<decltype(T::Deserialize), Result(Deserializer&)>;
};
//! A static Deserialize that returns the value or a pointer that owns it
template<typename T>
inline constexpr bool kHasDeserialize =
  kDeserializesTo<T, T> || kDeserializesTo<T, std::unique_ptr<T>> ||
  kDeserializesTo<T, std::shared_ptr<T>>;

template<typename T>
inline constexpr bool kIsMap = requires {
  typename T::key_type;
  typename T::mapped_type;
};
template<typename T>
inline constexpr bool kIsSet = requires { typename T::key_type; } && !kIsMap<T>;

//! What is written as its number
template<typename T>
inline constexpr bool kIsIndex =
  std::is_same_v<T, LogicalIndex> || std::is_same_v<T, PhysicalIndex> ||
  std::is_same_v<T, TableIndex> || std::is_same_v<T, ProjectionIndex>;

struct SerializationDefaultValue {
  template<typename T>
  static T GetDefault() {
    if constexpr (kIsIndex<T>) {
      return T(0);
    } else {
      return T();
    }
  }

  template<typename T>
  static bool IsDefault(const T& value) {
    if constexpr (kIsIndex<T> || std::is_arithmetic_v<T>) {
      return value == T(0);
    } else if constexpr (std::is_same_v<T, optional_idx>) {
      return !value.IsValid();
    } else if constexpr (requires { value.empty(); }) {
      return value.empty();
    } else {
      return !value;
    }
  }
};

}  // namespace duckdb
