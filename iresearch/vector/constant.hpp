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
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct ConstantVector {
  template<typename T>
  static void VerifyVectorType(const Vector& vector) {
    if (!StorageTypeCompatible<T>(vector.GetType().InternalType())) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Expected vector of type ",
                magic_enum::enum_name(GetTypeId<T>()),
                ", but found vector of type ",
                magic_enum::enum_name(vector.GetType().InternalType())));
    }
  }

  static void VerifyConstantVector(const Vector& vector) {
    if (vector.GetVectorType() != VectorType::CONSTANT_VECTOR) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Operation requires a constant vector but a "
                              "non-constant vector was encountered"));
    }
  }

  static const_data_ptr_t GetData(const Vector& vector) {
    VerifyConstantVector(vector);
    return vector.GetBufferRef() ? vector.GetBufferRef()->GetData() : nullptr;
  }
  static data_ptr_t GetData(Vector& vector) {
    VerifyConstantVector(vector);
    return vector.GetBufferRef() ? vector.BufferMutable().GetData() : nullptr;
  }
  template<typename T>
  static const T* GetDataUnsafe(const Vector& vector) {
    return reinterpret_cast<const T*>(GetData(vector));
  }
  template<typename T>
  static T* GetDataUnsafe(Vector& vector) {
    return reinterpret_cast<T*>(GetData(vector));
  }
  template<typename T>
  static const T* GetData(const Vector& vector) {
    VerifyVectorType<T>(vector);
    return GetDataUnsafe<T>(vector);
  }
  template<typename T>
  static T* GetData(Vector& vector) {
    VerifyVectorType<T>(vector);
    return GetDataUnsafe<T>(vector);
  }
  static bool IsNull(const Vector& vector) {
    D_ASSERT(vector.GetVectorType() == VectorType::CONSTANT_VECTOR);
    auto& validity = vector.Buffer().GetValidityMask();
    return !validity.RowIsValid(0);
  }
  //! Sets a vector to be a constant NULL vector
  static void SetNull(Vector& vector, count_t count);
  static void SetNull(Vector& vector, bool is_null);
  static ValidityMask& Validity(Vector& vector) {
    D_ASSERT(vector.GetVectorType() == VectorType::CONSTANT_VECTOR);
    auto& validity = vector.BufferMutable().GetValidityMask();
    return validity;
  }
  static const ValidityMask& Validity(const Vector& vector) {
    D_ASSERT(vector.GetVectorType() == VectorType::CONSTANT_VECTOR);
    auto& validity = vector.Buffer().GetValidityMask();
    return validity;
  }
  static const SelectionVector* ZeroSelectionVector(idx_t count,
                                                    SelectionVector& owned_sel);
  static const SelectionVector* ZeroSelectionVector();
  //! Turns "vector" into a constant vector by referencing a value
  static void Reference(Vector& vector, const Value& value, count_t count);
  //! Turns "vector" into a constant vector by referencing a value within the
  //! source vector
  static void Reference(Vector& vector, count_t count, const Vector& source,
                        idx_t position, idx_t source_count);
  static void ReferenceElements(Vector& vector, const Vector& elements,
                                count_t count);

  static const sel_t ZERO_VECTOR[STANDARD_VECTOR_SIZE];
};

}  // namespace duckdb
