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

#include "iresearch/common/vector/shredded_vector.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/function/scalar/variant_utils.hpp"
#include "iresearch/geo/shredding.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

Vector Unshred(const Vector& data, const LogicalType& type, idx_t count) {
  Vector result(type, std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
  FlatVector::SetSize(result, count);
  if (type.id() == LogicalTypeId::VARIANT) {
    auto variant = Vector::Ref(data);
    VariantUtils::UnshredVariantData(variant, result, count);
    result.Flatten();
  } else {
    irs::geo::Unshred(irs::geo::ShreddedRows{data}, count, result, 0);
  }
  return result;
}

}  // namespace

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
  D_ASSERT(type.id() == LogicalTypeId::VARIANT ||
           irs::geo::IsShredded(shredded_data->GetType()));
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
  throw InternalException(
    "ShreddedVectorBuffer::SetVectorType is not implemented and shouldn't be "
    "reached");
}

bool ShreddedVectorBuffer::TrySerialize(Serializer& serializer,
                                        const LogicalType& type,
                                        bool compressed_serialization) const {
  if (type.id() != LogicalTypeId::VARIANT &&
      type.id() != LogicalTypeId::GEOMETRY) {
    return false;
  }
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
  auto shredded_type =
    deserializer.ReadProperty<LogicalType>(91, "shredded_type");
  if (type.id() == LogicalTypeId::GEOMETRY) {
    if (!irs::geo::IsShredded(shredded_type)) {
      throw SerializationException(
        "Shredded GEOMETRY vector data must be a struct of shapes");
    }
  } else if (type.id() != LogicalTypeId::VARIANT) {
    throw SerializationException(
      "Shredded vectors can only be deserialized as VARIANT or GEOMETRY "
      "vectors");
  } else if (shredded_type.id() != LogicalTypeId::STRUCT ||
             StructType::GetChildCount(shredded_type) != 2) {
    throw SerializationException(
      "Shredded vector data must be a struct with two children");
  }
  Vector shredded_data(shredded_type,
                       std::max<idx_t>(count, STANDARD_VECTOR_SIZE));
  deserializer.ReadObject(92, "shredded_data", [&](Deserializer& obj) {
    shredded_data.Deserialize(obj, count);
  });
  FlatVector::SetSize(shredded_data, count);
  if (type.id() == LogicalTypeId::GEOMETRY) {
    irs::geo::Check(irs::geo::ShreddedRows{shredded_data}, count);
  }
  return std::make_shared<ShreddedVectorBuffer>(shredded_data, count_t(count));
}

Value ShreddedVectorBuffer::GetValue(const LogicalType& type,
                                     idx_t index) const {
  const Vector input(*shredded_data, index, index + 1);
  return Unshred(input, type, 1).GetValue(0);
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
  if (sel.IsSet()) {
    return Unshred(Vector(*shredded_data, sel, count), type, count)
      .GetBufferRef();
  }
  if (count != Size()) {
    return Unshred(*shredded_data, type, count).GetBufferRef();
  }
  if (!unshredded) {
    unshredded = Unshred(*shredded_data, type, count).GetBufferRef();
  }
  return unshredded;
}

const Vector& ShreddedVector::GetData(const Vector& vec) {
  VerifyShreddedVector(vec);
  return downCast<ShreddedVectorBuffer>(*vec.GetBufferRef()).GetChild();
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
