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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <string>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class ShreddedVectorBuffer : public VectorBuffer {
 public:
  explicit ShreddedVectorBuffer(Vector& shredded_data, count_t count);

 public:
  Vector& GetChild() { return *shredded_data; }

 public:
  idx_t Capacity() const override { return Size(); }
  idx_t GetDataSize(const LogicalType& type, idx_t count) const override {
    return shredded_data->GetDataSize(count);
  }
  idx_t GetAllocationSize() const override;
  std::string ToString(const LogicalType& type, idx_t count) const override;
  Value GetValue(const LogicalType& type, idx_t index) const override;
  void SetVectorType(VectorType new_vector_type) override;
  bool TrySerialize(Serializer& serializer, const LogicalType& type,
                    bool compressed_serialization) const override;
  static std::shared_ptr<VectorBuffer> Deserialize(Deserializer& deserializer,
                                                   const LogicalType& type,
                                                   idx_t count);

 protected:
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              idx_t offset, idx_t end) override;
  std::shared_ptr<VectorBuffer> SliceInternal(const LogicalType& type,
                                              const SelectionVector& sel,
                                              idx_t count) override;
  std::shared_ptr<VectorBuffer> FlattenSliceInternal(
    const LogicalType& type, const SelectionVector& sel,
    idx_t count) const override;
  void VerifyInternal(const LogicalType& type, const SelectionVector& sel,
                      idx_t count) const override;

 private:
  std::unique_ptr<Vector> shredded_data;
  mutable absl::Mutex unshredded_lock;
  mutable std::shared_ptr<VectorBuffer> unshredded
    ABSL_GUARDED_BY(unshredded_lock);
};

struct ShreddedVector {
  static void VerifyShreddedVector(const Vector& vector) {
    if (vector.GetVectorType() != VectorType::SHREDDED_VECTOR) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Operation requires a shredded vector but a "
                              "non-shredded vector was encountered"));
    }
  }
  static const Vector& GetData(const Vector& vec);
  //! Get the underlying vector holding the unshredded data
  static const Vector& GetUnshreddedVector(const Vector& vec);
  //! Get the underlying vector holding the shredded data
  static const Vector& GetShreddedVector(const Vector& vec);
  //! Get the underlying vector holding the shredded data
  static Vector& GetShreddedVector(Vector& vec);

  //! Returns whether or not the vector is fully shredded
  static bool IsFullyShredded(const Vector& vec);
};

}  // namespace duckdb
