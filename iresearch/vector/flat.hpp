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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class StandardVectorBuffer : public VectorBuffer {
 public:
  StandardVectorBuffer(Allocator& allocator, capacity_t capacity,
                       idx_t type_size);
  explicit StandardVectorBuffer(capacity_t capacity, idx_t type_size);
  explicit StandardVectorBuffer(data_ptr_t data_ptr_p, count_t count,
                                idx_t type_size);
  explicit StandardVectorBuffer(AllocatedData&& data_p, count_t count,
                                idx_t type_size);

 public:
  data_ptr_t GetData() override { return data_ptr; }
  idx_t Capacity() const override { return capacity; }
  void ResetCapacity(idx_t capacity) override;
  ValidityMask& GetValidityMask() override { return validity; }
  const ValidityMask& GetValidityMask() const override { return validity; }
  void SetVectorType(VectorType vector_type) override;

 public:
  idx_t GetAllocationSize() const override;
  void ToUnifiedFormat(UnifiedVectorFormat& format) const override;
  std::shared_ptr<VectorBuffer> Flatten(const LogicalType& type) const override;
  std::shared_ptr<VectorBuffer> FlattenArrays(const SelectionVector& sel,
                                              idx_t count,
                                              idx_t array_size) const;
  void CopyArrays(const_data_ptr_t source, const SelectionVector& source_sel,
                  idx_t source_offset, idx_t target_offset, idx_t copy_count,
                  idx_t array_size);
  Value GetValue(const LogicalType& type, idx_t index) const override;
  void SetValue(const LogicalType& type, idx_t index,
                const Value& val) override;

 protected:
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              idx_t offset, idx_t end) override;
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              const SelectionVector& sel,
                                              idx_t count) override;
  std::shared_ptr<VectorBuffer> ConstantSliceInternal(const LogicalType& type,
                                                      count_t count) override;
  void CopyInternal(const Vector& source, const SelectionVector& source_sel,
                    idx_t source_offset, idx_t target_offset,
                    idx_t copy_count) override;
  std::shared_ptr<VectorBuffer> FlattenSliceInternal(
    const LogicalType& type, const SelectionVector& sel,
    idx_t count) const override;
  void VerifyInternal(const LogicalType& type, const SelectionVector& sel,
                      idx_t count) const override;

  virtual std::shared_ptr<VectorBuffer> CreateBuffer(AllocatedData&& new_data,
                                                     count_t count) const;
  void ReserveInternal(idx_t new_size) override;

 protected:
  ValidityMask validity;
  data_ptr_t data_ptr;
  idx_t type_size;
  idx_t capacity;
  AllocatedData allocated_data;
};

template<typename T>
struct VectorWriter;
template<typename T>
struct VectorScatterWriter;

struct FlatVector {
  static void VerifyFlatVector(const Vector& vector) {
#ifdef DUCKDB_DEBUG_NO_SAFETY
    D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR);
#else
    if (vector.GetVectorType() != VectorType::FLAT_VECTOR) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Operation requires a flat vector but a non-flat "
                              "vector was encountered"));
    }
#endif
  }
  static void VerifyFlatOrConst(const Vector& vector) {
#ifdef DUCKDB_DEBUG_NO_SAFETY
    D_ASSERT(vector.GetVectorType() == VectorType::CONSTANT_VECTOR ||
             vector.GetVectorType() == VectorType::FLAT_VECTOR);
#else
    if (vector.GetVectorType() != VectorType::CONSTANT_VECTOR &&
        vector.GetVectorType() != VectorType::FLAT_VECTOR) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Operation requires a flat or constant vector but a "
                "non-flat/non-constant vector was encountered"));
    }
#endif
  }
  static inline const_data_ptr_t GetData(Vector& vector) {
    VerifyFlatOrConst(vector);
    return GetDataUnsafe(vector);
  }
  static inline const_data_ptr_t GetData(const Vector& vector) {
    VerifyFlatOrConst(vector);
    return GetDataUnsafe(vector);
  }
  static inline data_ptr_t GetDataMutable(Vector& vector) {
    VerifyFlatOrConst(vector);
    return GetDataMutableUnsafe(vector);
  }
  static inline const_data_ptr_t GetDataUnsafe(const Vector& vector) {
    return vector.GetBufferRef() ? vector.GetBufferRef()->GetData() : nullptr;
  }
  static inline data_ptr_t GetDataMutableUnsafe(Vector& vector) {
    return vector.GetBufferRef() ? vector.BufferMutable().GetData() : nullptr;
  }
  template<typename T>
  static inline const T* GetData(const Vector& vector) {
    ConstantVector::VerifyVectorType<T>(vector);
    return GetDataUnsafe<T>(vector);
  }
  template<typename T>
  static inline T* GetDataMutable(Vector& vector) {
    ConstantVector::VerifyVectorType<T>(vector);
    return GetDataMutableUnsafe<T>(vector);
  }
  static inline idx_t GetCapacity(const Vector& vector) {
    auto& buffer_ref = vector.GetBufferRef();
    if (!buffer_ref) {
      return 0;
    }
    auto& buffer = *buffer_ref;
    if (buffer.GetVectorType() != VectorType::FLAT_VECTOR) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("FlatVector::GetCapacity requires a flat vector buffer"));
    }
    return buffer.Capacity();
  }
  static void SetSize(Vector& vector, idx_t new_size) {
    auto& buffer_ref = vector.GetBufferRef();
    if (!buffer_ref) {
      if (new_size != 0) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Calling FlatVector::SetSize on a vector "
                                "without a buffer with non-zero size"));
      }
      return;
    }
    buffer_ref->SetVectorSize(new_size);
  }
  template<typename T>
  static inline const T* GetDataUnsafe(const Vector& vector) {
    return reinterpret_cast<const T*>(GetData(vector));
  }
  template<typename T>
  static inline T* GetDataMutableUnsafe(Vector& vector) {
    return reinterpret_cast<T*>(GetDataMutableUnsafe(vector));
  }
  static void SetData(Vector& vector, data_ptr_t data, count_t count);
  template<typename T>
  static inline T GetValue(Vector& vector, idx_t idx) {
    VerifyFlatVector(vector);
    return FlatVector::GetData<T>(vector)[idx];
  }
  static inline const ValidityMask& Validity(const Vector& vector) {
    VerifyFlatVector(vector);
    return vector.Buffer().GetValidityMask();
  }
  static inline ValidityMask& ValidityMutable(Vector& vector) {
    VerifyFlatVector(vector);
    return vector.BufferMutable().GetValidityMask();
  }
  static inline void SetValidity(Vector& vector,
                                 const ValidityMask& new_validity) {
    VerifyFlatVector(vector);
    auto& validity = vector.BufferMutable().GetValidityMask();
    validity.Initialize(new_validity);
  }
  static void CopyValidity(Vector& vector, const Vector& source, idx_t count);
  static void SetNull(Vector& vector, idx_t idx, bool is_null);
  static inline bool IsNull(const Vector& vector, idx_t idx) {
    D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR);
    auto& validity = vector.Buffer().GetValidityMask();
    return !validity.RowIsValid(idx);
  }
  static const SelectionVector* IncrementalSelectionVector();

  template<typename T>
  [[gnu::always_inline]] static VectorWriter<T> Writer(Vector& vector,
                                                       idx_t count,
                                                       idx_t offset) {
    SetSize(vector, offset + count);
    return VectorWriter<T>(vector, count, offset);
  }
  template<typename T>
  static VectorWriter<T> Writer(Vector& vector, idx_t count) {
    return Writer<T>(vector, count, 0ULL);
  }
  template<typename T>
  static VectorScatterWriter<T> ScatterWriter(Vector& vector) {
    return VectorScatterWriter<T>(vector);
  }
};

}  // namespace duckdb

#include "iresearch/vector/writer.hpp"
