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

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/vector/buffer.hpp"

namespace duckdb {

class Allocator;
class Vector;
class VectorCacheEntry;

//! The VectorCache holds cached vector data.
//! It enables re-using the same memory for different vectors.
class VectorCache {
 public:
  //! Instantiate an empty vector cache.
  VectorCache();
  //! Instantiate a vector cache with the given type and capacity.
  VectorCache(Allocator& allocator, const LogicalType& type,
              const idx_t capacity = STANDARD_VECTOR_SIZE);
  ~VectorCache();
  VectorCache(VectorCache&& other) noexcept;
  VectorCache& operator=(VectorCache&& other) noexcept;

 private:
  std::unique_ptr<VectorCacheEntry> cache_entry;

 public:
  void ResetFromCache(Vector& result) const;
  const LogicalType& GetType() const;
  //! The capacity of the cached vector, or an invalid index if the cache is
  //! empty
  optional_idx GetCapacity() const;
};

}  // namespace duckdb
