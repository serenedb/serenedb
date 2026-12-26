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

#include "iresearch/common/vector/sequence_vector.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

namespace duckdb {

SequenceBuffer::SequenceBuffer(int64_t start_p, int64_t increment_p,
                               count_t count_p)
  : VectorBuffer(VectorType::SEQUENCE_VECTOR, VectorBufferType::SEQUENCE_BUFFER,
                 count_p),
    start(start_p),
    increment(increment_p) {}

idx_t SequenceBuffer::GetDataSize(const LogicalType& type, idx_t count) const {
  return GetTypeIdSize(type.InternalType()) * count;
}

idx_t SequenceBuffer::GetAllocationSize() const {
  idx_t size = VectorBuffer::GetAllocationSize();
  size += sizeof(int64_t) * 3;
  return size;
}

std::string SequenceBuffer::ToString(const LogicalType& type,
                                     idx_t count) const {
  return absl::StrJoin(
    std::views::iota(idx_t{0}, count), ", ", [&](std::string* out, idx_t i) {
      absl::StrAppend(out, start + static_cast<int64_t>(
                                     static_cast<uint64_t>(increment) * i));
    });
}

Value SequenceBuffer::GetValue(const LogicalType& type, idx_t index) const {
  return Value::Numeric(
    type,
    start + static_cast<int64_t>(static_cast<uint64_t>(increment) * index));
}

std::shared_ptr<VectorBuffer> SequenceBuffer::FlattenSliceInternal(
  const LogicalType& type, const SelectionVector& sel, idx_t count) const {
  Vector flattened_vector(type, count);
  VectorOperations::GenerateSequence(flattened_vector, count, sel, start,
                                     increment);
  auto result = flattened_vector.GetBufferRef();
  result->SetVectorSize(count);
  return result;
}

bool SequenceBuffer::TrySerialize(Serializer& serializer,
                                  const LogicalType& type,
                                  bool compressed_serialization) const {
  if (!compressed_serialization) {
    return false;
  }
  serializer.WriteProperty(90, "vector_type", VectorType::SEQUENCE_VECTOR);
  serializer.WriteProperty(91, "seq_start", start);
  serializer.WriteProperty(92, "seq_increment", increment);
  return true;
}

std::shared_ptr<VectorBuffer> SequenceBuffer::Deserialize(
  Deserializer& deserializer, const LogicalType& type, idx_t count) {
  const auto seq_start = deserializer.ReadProperty<int64_t>(91, "seq_start");
  const auto seq_increment =
    deserializer.ReadProperty<int64_t>(92, "seq_increment");
  return std::make_shared<SequenceBuffer>(seq_start, seq_increment,
                                          count_t(count));
}

}  // namespace duckdb
