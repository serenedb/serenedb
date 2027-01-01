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

#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class VectorStructBuffer : public VectorBuffer {
 public:
  explicit VectorStructBuffer(
    const LogicalType& struct_type,
    capacity_t capacity = capacity_t(STANDARD_VECTOR_SIZE));
  VectorStructBuffer(std::vector<Vector> children, capacity_t capacity);
  VectorStructBuffer(VectorStructBuffer& other, const SelectionVector& sel,
                     count_t count);

 public:
  ValidityMask& GetValidityMask() override { return validity; }
  void SetVectorSize(idx_t new_size) override;
  idx_t Capacity() const override { return capacity; }
  void SetCapacity(idx_t new_capacity) { capacity = new_capacity; }
  void ResetCapacity(idx_t capacity) override;
  const ValidityMask& GetValidityMask() const override { return validity; }
  const std::vector<Vector>& GetChildren() const { return children; }
  std::vector<Vector>& GetChildren() { return children; }
  void SetVectorType(VectorType vector_type) override;
  void PrepareChildrenForSetConstant();

 public:
  idx_t GetDataSize(const LogicalType& type, idx_t count) const override;
  idx_t GetAllocationSize() const override;
  void ToUnifiedFormat(UnifiedVectorFormat& format) const override;
  std::shared_ptr<VectorBuffer> Flatten(const LogicalType& type) const override;
  Value GetValue(const LogicalType& type, idx_t index) const override;

 protected:
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              idx_t offset, idx_t end) override;
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              const SelectionVector& sel,
                                              idx_t count) override {
    return std::make_shared<VectorStructBuffer>(*this, sel, count_t(count));
  }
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
  //! child vectors used for nested data
  std::vector<Vector> children;
  //! The capacity of the struct
  idx_t capacity;
};

struct StructVector {
  static const std::vector<Vector>& GetEntries(const Vector& vector) {
    return GetEntries((Vector&)vector);
  }
  static std::vector<Vector>& GetEntries(Vector& vector);
};

}  // namespace duckdb
