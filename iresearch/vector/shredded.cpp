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

#include "iresearch/vector/shredded.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

ShreddedVectorBuffer::ShreddedVectorBuffer(Vector& shredded_data_p,
                                           count_t count_p)
  : VectorBuffer(VectorType::SHREDDED_VECTOR, VectorBufferType::SHREDDED_BUFFER,
                 count_p),
    shredded_data(std::make_unique<Vector>(Vector::Ref(shredded_data_p))) {}

ShreddedVectorBuffer::~ShreddedVectorBuffer() = default;

idx_t ShreddedVectorBuffer::GetDataSize(const LogicalType& type,
                                        idx_t count) const {
  return shredded_data->GetDataSize(count);
}

idx_t ShreddedVectorBuffer::GetAllocationSize() const {
  idx_t size = VectorBuffer::GetAllocationSize();
  size += shredded_data->GetAllocationSize();
  return size;
}

void ShreddedVectorBuffer::VerifyInternal(const LogicalType& type,
                                          const SelectionVector& sel,
                                          idx_t count) const {
  D_ASSERT(type.id() == LogicalTypeId::VARIANT);
  D_ASSERT(vector_type == VectorType::SHREDDED_VECTOR);
  shredded_data->Verify(sel, count);
  D_ASSERT(shredded_data->size() == Size());
}

std::string ShreddedVectorBuffer::ToString(const LogicalType& type,
                                           idx_t count) const {
  auto& shredded = StructVector::GetEntries(*shredded_data)[1];
  auto& unshredded = StructVector::GetEntries(*shredded_data)[0];
  return absl::StrCat("Shredded: ", shredded.ToString(),
                      ", Unshredded: ", unshredded.ToString());
}

void ShreddedVectorBuffer::SetVectorType(VectorType new_vector_type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("ShreddedVectorBuffer::SetVectorType is not "
                          "implemented and shouldn't be reached"));
}

bool ShreddedVectorBuffer::TrySerialize(Serializer& serializer,
                                        const LogicalType& type,
                                        bool compressed_serialization) const {
  serializer.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
  serializer.WriteProperty(91, "shredded_type", shredded_data->GetType());
  serializer.WriteObject(92, "shredded_data", [&](Serializer& object) {
    auto serialized_vector = Vector::Ref(*shredded_data);
    serialized_vector.Serialize(object, compressed_serialization);
  });
  return true;
}

std::shared_ptr<VectorBuffer> ShreddedVectorBuffer::Deserialize(
  Deserializer& deserializer, const LogicalType& type, idx_t count) {
  if (type.id() != LogicalTypeId::VARIANT) {
    deserializer.ThrowInvalid(
      "Shredded vectors can only be deserialized as VARIANT vectors");
  }
  auto shredded_type =
    deserializer.ReadProperty<LogicalType>(91, "shredded_type");
  if (shredded_type.id() != LogicalTypeId::STRUCT ||
      StructType::GetChildCount(shredded_type) != 2) {
    deserializer.ThrowInvalid(
      "Shredded vector data must be a struct with two children");
  }
  Vector shredded_data(shredded_type,
                       std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
  deserializer.ReadObject(92, "shredded_data", [&](Deserializer& obj) {
    shredded_data.Deserialize(obj, count);
  });
  FlatVector::SetSize(shredded_data, count);
  return std::make_shared<ShreddedVectorBuffer>(shredded_data, count_t(count));
}

Value ShreddedVectorBuffer::GetValue(const LogicalType& type,
                                     idx_t index) const {
  Vector input(*shredded_data, index, index + 1);
  Vector result(LogicalType::VARIANT(), 1);
  VariantUtils::UnshredVariantData(input, result, 1);
  return result.GetValue(0);
}

std::shared_ptr<VectorBuffer> ShreddedVectorBuffer::SliceInternal(
  const LogicalType& type, idx_t offset, idx_t end) {
  // propagate the slice into the shredded data and emit a new shredded vector
  auto count = count_t(end - offset);
  Vector sliced(*shredded_data, offset, end);
  return std::make_shared<ShreddedVectorBuffer>(sliced, count);
}

std::shared_ptr<VectorBuffer> ShreddedVectorBuffer::SliceInternal(
  const LogicalType& type, const SelectionVector& sel, idx_t count) {
  // propagate the slice into the shredded data and emit a new shredded vector
  Vector sliced(*shredded_data, sel, count);
  return std::make_shared<ShreddedVectorBuffer>(sliced, count_t(count));
}

std::shared_ptr<VectorBuffer> ShreddedVectorBuffer::FlattenSliceInternal(
  const LogicalType& type, const SelectionVector& sel, idx_t count) const {
  Vector* source = shredded_data.get();
  // if a selection vector is provided, slice the shredded data first
  std::unique_ptr<Vector> sliced;
  if (sel.IsSet()) {
    sliced = std::make_unique<Vector>(*shredded_data, sel, count);
    source = sliced.get();
  }
  // unshred the (optionally sliced) vector
  Vector unshredded_vector(LogicalType::VARIANT(),
                           std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
  FlatVector::SetSize(unshredded_vector, count);
  VariantUtils::UnshredVariantData(*source, unshredded_vector, count);
  // now flatten the unshredded vector
  unshredded_vector.Flatten();
  auto result = unshredded_vector.GetBufferRef();
  result->SetVectorSize(count);
  return result;
}

const Vector& ShreddedVector::GetUnshreddedVector(const Vector& vec) {
  VerifyShreddedVector(vec);
  return StructVector::GetEntries(
    downCast<ShreddedVectorBuffer>(*vec.GetBufferRef()).GetChild())[0];
}

const Vector& ShreddedVector::GetShreddedVector(const Vector& vec) {
  VerifyShreddedVector(vec);
  return StructVector::GetEntries(
    downCast<ShreddedVectorBuffer>(*vec.GetBufferRef()).GetChild())[1];
}

Vector& ShreddedVector::GetShreddedVector(Vector& vec) {
  VerifyShreddedVector(vec);
  return StructVector::GetEntries(
    downCast<ShreddedVectorBuffer>(vec.BufferMutable()).GetChild())[1];
}

bool ShreddedVector::IsFullyShredded(const Vector& vec) {
  auto& unshredded_vector = GetUnshreddedVector(vec);
  if (unshredded_vector.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      ConstantVector::IsNull(unshredded_vector)) {
    return true;
  }
  return false;
}

}  // namespace duckdb
