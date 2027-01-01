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

#include <string_view>

#include "iresearch/types/string_heap.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct StringHeapHolder : AuxiliaryDataHolder {
  explicit StringHeapHolder(Allocator& allocator) : heap(allocator) {}

  idx_t GetAllocationSize() const override { return heap.AllocationSize(); }

  StringHeap heap;
};

class VectorStringBuffer : public StandardVectorBuffer {
 public:
  VectorStringBuffer(Allocator& allocator, capacity_t capacity);
  explicit VectorStringBuffer(capacity_t capacity);
  explicit VectorStringBuffer(data_ptr_t data_ptr_p, count_t count);
  VectorStringBuffer(AllocatedData&& data_p, count_t count,
                     const VectorStringBuffer& other);

 public:
  StringHeap& GetHeap() {
    if (!heap) {
      heap = AllocateHeap();
    }
    return *heap;
  }

  void ClearAuxiliaryData() override {
    StandardVectorBuffer::ClearAuxiliaryData();
    heap = nullptr;
  }

  ArenaAllocator& GetStringAllocator() { return GetHeap().GetAllocator(); }

  void BorrowTexts() { borrows_texts = true; }

 public:
  void SetValue(const LogicalType& type, idx_t index,
                const Value& val) override;

 protected:
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              idx_t offset, idx_t end) override;
  std::shared_ptr<VectorBuffer> ConstantSliceInternal(const LogicalType& type,
                                                      count_t count) override;
  std::shared_ptr<VectorBuffer> CreateBuffer(AllocatedData&& new_data,
                                             count_t count) const override;
  void CopyInternal(const Vector& source, const SelectionVector& source_sel,
                    idx_t source_offset, idx_t target_offset,
                    idx_t copy_count) override;
  std::shared_ptr<VectorBuffer> FlattenSliceInternal(
    const LogicalType& type, const SelectionVector& sel,
    idx_t count) const override;
  void VerifyInternal(const LogicalType& type, const SelectionVector& sel,
                      idx_t count) const override;

 private:
  StringHeap& AllocateHeap();
  optional_ptr<StringHeap> heap;
  bool borrows_texts = false;
};

struct StringVector {
  static string_t AddString(Vector& vector, const char* data, idx_t len) {
    return AddString(vector, {data, len});
  }

  static string_t AddString(Vector& vector, std::string_view data) {
    return CheckString(vector, AddStringOrBlob(vector, data));
  }

  static string_t CopyString(Vector& vector, string_t data) {
    return CheckString(vector, CopyBlob(vector, data));
  }

  static string_t AddStringOrBlob(Vector& vector, const char* data, idx_t len) {
    return AddStringOrBlob(vector, {data, len});
  }

  static string_t AddStringOrBlob(Vector& vector, std::string_view data);
  static string_t CopyBlob(Vector& vector, string_t data);

  //! Allocates an empty string of the specified size, and returns a writable
  //! pointer that can be used to store the result of an operation
  static string_t EmptyString(Vector& vector, idx_t len);
  //! Returns a reference to the underlying VectorStringBuffer - throws an error
  //! if vector is not of type VARCHAR
  static VectorStringBuffer& GetStringBuffer(Vector& vector);
  //! Returns a reference to the string allocator
  static ArenaAllocator& GetStringAllocator(Vector& vector) {
    return GetStringBuffer(vector).GetStringAllocator();
  }
  //! Returns a reference to the string heap
  static StringHeap& GetStringHeap(Vector& vector) {
    return GetStringBuffer(vector).GetHeap();
  }
  //! Add a reference from this vector to the string heap of the provided vector
  static void AddHeapReference(Vector& vector, const Vector& other) {
    vector.AddHeapReference(other);
  }
  //! Add a reference from this vector to the auxiliary data
  static void AddAuxiliaryData(Vector& vector,
                               std::unique_ptr<AuxiliaryDataHolder> data) {
    vector.AddAuxiliaryData(std::move(data));
  }

  //! Allocate a buffer to store up to "len" bytes for a string
  //! This can be turned into a proper string by using FinalizeBuffer afterwards
  //! Note that alloc_len only has to be an upper bound, the final string may be
  //! smaller
  static data_ptr_t AllocateShrinkableBuffer(ArenaAllocator& allocator,
                                             idx_t alloc_len) {
    return allocator.Allocate(alloc_len);
  }
  //! Finalize a buffer allocated with AllocateShrinkableBuffer into a string of
  //! size str_len str_len must be <= alloc_len
  static inline string_t FinalizeShrinkableBuffer(ArenaAllocator& allocator,
                                                  data_ptr_t buffer,
                                                  idx_t alloc_len,
                                                  idx_t str_len) {
    D_ASSERT(str_len <= alloc_len);
    D_ASSERT(buffer + alloc_len == allocator.GetPosition());
    const auto* const text = const_char_ptr_cast(buffer);
    const auto len = UnsafeNumericCast<uint32_t>(str_len);
    if (len > string_t::INLINE_LENGTH) {
      allocator.ShrinkHead(alloc_len - str_len);
      return string_t(text, len);
    }
    allocator.ShrinkHead(alloc_len);
    if (alloc_len < string_t::INLINE_LENGTH) {
      return string_t(text, len);
    }
    string_t inlined;
    inlined.SetInlined(text, len);
    return inlined;
  }
  template<typename WRITE>
  static string_t WriteToHeap(ArenaAllocator& allocator, idx_t max_len,
                              WRITE&& write) {
    const auto buffer = AllocateShrinkableBuffer(allocator, max_len);
    const idx_t len = write(char_ptr_cast(buffer));
    return FinalizeShrinkableBuffer(allocator, buffer, max_len, len);
  }

 private:
  static string_t CheckString(const Vector& vector, string_t data) {
    D_ASSERT(vector.GetType().id() == LogicalTypeId::VARCHAR ||
             vector.GetType().id() == LogicalTypeId::BIT);
    D_ASSERT(Value::StringIsValid(data.AsView()));
    return data;
  }
};

}  // namespace duckdb
