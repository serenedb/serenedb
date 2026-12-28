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

#include <vector>

#include "iresearch/types/projection_index.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"

namespace duckdb {

template<typename T, typename INDEX_TYPE>
class IndexVector {
 public:
  void push_back(T element) {  // NOLINT: match stl API
    internal_vector.push_back(std::move(element));
  }

  T& operator[](INDEX_TYPE idx) { return internal_vector[idx.index]; }

  const T& operator[](INDEX_TYPE idx) const {
    return internal_vector[idx.index];
  }

  idx_t size() const {  // NOLINT: match stl API
    return internal_vector.size();
  }

  bool empty() const {  // NOLINT: match stl API
    return internal_vector.empty();
  }

  bool operator==(const IndexVector& other) const = default;

  void reserve(idx_t size) {  // NOLINT: match stl API
    internal_vector.reserve(size);
  }

  void clear() {  // NOLINT: match stl API
    internal_vector.clear();
  }

  typename std::vector<T>::iterator begin() {  // NOLINT: match stl API
    return internal_vector.begin();
  }
  typename std::vector<T>::iterator end() {  // NOLINT: match stl API
    return internal_vector.end();
  }
  typename std::vector<T>::const_iterator cbegin() {  // NOLINT: match stl API
    return internal_vector.cbegin();
  }
  typename std::vector<T>::const_iterator cend() {  // NOLINT: match stl API
    return internal_vector.cend();
  }
  typename std::vector<T>::const_iterator begin()
    const {  // NOLINT: match stl API
    return internal_vector.begin();
  }
  typename std::vector<T>::const_iterator end()
    const {  // NOLINT: match stl API
    return internal_vector.end();
  }

  void Serialize(Serializer& serializer) const {
    serializer.WriteProperty(100, "internal_vector", internal_vector);
  }

  static IndexVector<T, INDEX_TYPE> Deserialize(Deserializer& deserializer) {
    IndexVector<T, INDEX_TYPE> result;
    deserializer.ReadProperty(100, "internal_vector", result.internal_vector);
    return result;
  }

 private:
  std::vector<T> internal_vector;
};

template<typename T>
using physical_index_vector_t = IndexVector<T, PhysicalIndex>;

template<typename T>
using logical_index_vector_t = IndexVector<T, LogicalIndex>;

}  // namespace duckdb
