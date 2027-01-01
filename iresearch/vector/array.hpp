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

#include "iresearch/vector/vector.hpp"

namespace duckdb {

class VectorArrayBuffer : public VectorBuffer {
 public:
  explicit VectorArrayBuffer(std::unique_ptr<Vector> child_vector,
                             idx_t array_size, capacity_t initial_capacity);
  explicit VectorArrayBuffer(
    const LogicalType& array,
    capacity_t initial = capacity_t(STANDARD_VECTOR_SIZE));

 public:
  ValidityMask& GetValidityMask() override { return validity; }
  void SetVectorSize(idx_t new_size) override;
  idx_t Capacity() const override { return capacity; }
  void ResetCapacity(idx_t capacity) override;
  const ValidityMask& GetValidityMask() const override { return validity; }
  Vector& GetChild() { return *child; }
  idx_t GetChildSize() const { return capacity * array_size; }
  void SetVectorType(VectorType new_vector_type) override {
    vector_type = new_vector_type;
  }

 public:
  idx_t GetDataSize(const LogicalType& type, idx_t count) const override;
  idx_t GetAllocationSize() const override;
  std::shared_ptr<VectorBuffer> Flatten(const LogicalType& type) const override;
  void ToUnifiedFormat(UnifiedVectorFormat& format) const override;
  Value GetValue(const LogicalType& type, idx_t index) const override;

 protected:
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              idx_t offset, idx_t end) override;
  std::shared_ptr<VectorBuffer> ConstantSliceInternal(const LogicalType& type,
                                                      count_t count) override;
  void CopyInternal(const Vector& source, const SelectionVector& source_sel,
                    idx_t source_offset, idx_t target_offset,
                    idx_t copy_count) override;
  void SetValueInternal(const LogicalType& type, idx_t index,
                        const Value& val) override;
  std::shared_ptr<VectorBuffer> FlattenSliceInternal(
    const LogicalType& type, const SelectionVector& sel,
    idx_t count) const override;
  void VerifyInternal(const LogicalType& type, const SelectionVector& sel,
                      idx_t count) const override;
  void ReserveInternal(idx_t new_size) override;

 private:
  ValidityMask validity;
  std::unique_ptr<Vector> child;
  // The size of each array in this buffer
  idx_t array_size = 0;
  // How many arrays are currently stored in this buffer
  // The child vector has size (array_size * size)
  idx_t capacity = 0;
};

struct ArrayVector {
  //! Gets a reference to the underlying child-vector of an array
  static const Vector& GetChild(const Vector& vector);
  //! Gets a mutable reference to the underlying child-vector of an array
  static Vector& GetChildMutable(Vector& vector);
  //! Gets the total size of the underlying child-vector of an array
  static idx_t GetTotalSize(const Vector& vector);
  //! Gets the positions of the elements of count arrays, which start at
  //! sel * stride
  static SelectionVector SelectElements(const SelectionVector& sel,
                                        idx_t offset, idx_t count,
                                        idx_t array_size, idx_t stride);
  //! Returns whether the elements are values of a fixed size without NULLs, so
  //! that arrays of them can be copied as a whole
  static bool HasOnlyValues(const VectorBuffer& elements);

 private:
  template<typename T>
  static T& GetEntryInternal(T& vector);
};

}  // namespace duckdb
