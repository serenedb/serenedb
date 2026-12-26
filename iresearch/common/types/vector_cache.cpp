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

#include "iresearch/common/types/vector_cache.hpp"

#include "iresearch/common/allocator.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/array_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

class VectorCacheEntry {
 public:
  explicit VectorCacheEntry(Allocator& allocator, const LogicalType& type_p,
                            idx_t capacity_p = STANDARD_VECTOR_SIZE)
    : type(type_p), capacity(capacity_p) {
    auto internal_type = type.InternalType();
    switch (internal_type) {
      case PhysicalType::LIST: {
        // child data of the list
        auto& child_type = ListType::GetChildType(type);
        child_caches.push_back(
          std::make_unique<VectorCacheEntry>(allocator, child_type, capacity));
        auto child_vector = std::make_unique<Vector>(child_type, nullptr);
        buffer = std::make_shared<VectorListBuffer>(allocator, capacity,
                                                    std::move(child_vector));
        break;
      }
      case PhysicalType::ARRAY: {
        auto& child_type = ArrayType::GetChildType(type);
        auto array_size = ArrayType::GetSize(type);
        child_caches.push_back(std::make_unique<VectorCacheEntry>(
          allocator, child_type, array_size * capacity));
        auto child_vector =
          std::make_unique<Vector>(child_type, array_size * capacity);
        buffer = std::make_shared<VectorArrayBuffer>(std::move(child_vector),
                                                     array_size, capacity);
        break;
      }
      case PhysicalType::STRUCT: {
        auto& child_types = StructType::GetChildTypes(type);
        std::vector<Vector> child_vectors;
        child_vectors.reserve(child_types.size());
        for (auto& child_type : child_types) {
          child_caches.push_back(std::make_unique<VectorCacheEntry>(
            allocator, child_type.second, capacity));
          child_vectors.emplace_back(child_type.second, nullptr);
        }
        buffer = std::make_shared<VectorStructBuffer>(std::move(child_vectors),
                                                      capacity);
        break;
      }
      case PhysicalType::VARCHAR:
        buffer = std::make_shared<VectorStringBuffer>(allocator, capacity);
        break;
      default:
        buffer = std::make_shared<StandardVectorBuffer>(
          allocator, capacity, GetTypeIdSize(internal_type));
        break;
    }
  }

  void ResetFromCache(Vector& result) {
    D_ASSERT(type == result.GetType());
    auto internal_type = type.InternalType();
    buffer->ClearAuxiliaryData();
    result.SetBuffer(std::shared_ptr<VectorBuffer>(buffer));
    result.BufferMutable().ResetCapacity(capacity);
    result.BufferMutable().SetVectorTypeOnly(VectorType::FLAT_VECTOR);
    switch (internal_type) {
      case PhysicalType::LIST: {
        // reinitialize the VectorListBuffer
        // propagate through child
        auto& child_cache = *child_caches[0];
        auto& list_buffer = downCast<VectorListBuffer>(result.BufferMutable());

        auto& list_child = list_buffer.GetChild();
        child_cache.ResetFromCache(list_child);
        list_buffer.SetChildSize(0);
        break;
      }
      case PhysicalType::ARRAY: {
        // reinitialize the VectorArrayBuffer
        // propagate through child
        auto& child_cache = *child_caches[0];
        auto& array_child =
          downCast<VectorArrayBuffer>(result.BufferMutable()).GetChild();
        child_cache.ResetFromCache(array_child);
        break;
      }
      case PhysicalType::STRUCT: {
        // reinitialize the VectorStructBuffer
        // propagate through children
        auto& children =
          downCast<VectorStructBuffer>(result.BufferMutable()).GetChildren();
        for (idx_t i = 0; i < children.size(); i++) {
          auto& child_cache = *child_caches[i];
          child_cache.ResetFromCache(children[i]);
        }
        break;
      }
      default:
        break;
    }
    result.BufferMutable().SetVectorSize(0ULL);
  }

  const LogicalType& GetType() { return type; }
  idx_t GetCapacity() const { return capacity; }

 private:
  //! The type of the vector cache
  LogicalType type;
  //! Child caches (if any). Used for nested types.
  std::vector<std::unique_ptr<VectorCacheEntry>> child_caches;
  //! Buffer data for the vector (if any)
  std::shared_ptr<VectorBuffer> buffer;
  //! Capacity of the vector
  capacity_t capacity;
};

VectorCache::VectorCache() {}

VectorCache::VectorCache(Allocator& allocator, const LogicalType& type_p,
                         const idx_t capacity_p) {
  cache_entry =
    std::make_unique<VectorCacheEntry>(allocator, type_p, capacity_p);
}

VectorCache::~VectorCache() = default;

VectorCache::VectorCache(VectorCache&& other) noexcept = default;

VectorCache& VectorCache::operator=(VectorCache&& other) noexcept = default;

void VectorCache::ResetFromCache(Vector& result) const {
  if (!cache_entry) {
    // uninitialized column: drop the last reference so it does not keep a stale
    // size
    result.SetBuffer(nullptr);
    return;
  }
  cache_entry->ResetFromCache(result);
}

const LogicalType& VectorCache::GetType() const {
  return cache_entry->GetType();
}

optional_idx VectorCache::GetCapacity() const {
  if (!cache_entry) {
    return optional_idx();
  }
  return optional_idx(cache_entry->GetCapacity());
}

}  // namespace duckdb
