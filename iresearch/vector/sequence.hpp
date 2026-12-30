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

class SequenceBuffer : public VectorBuffer {
 public:
  explicit SequenceBuffer(int64_t start_p, int64_t increment_p, count_t count_p)
    : VectorBuffer(VectorType::SEQUENCE_VECTOR,
                   VectorBufferType::SEQUENCE_BUFFER, count_p),
      start(start_p),
      increment(increment_p) {}

  int64_t start;
  int64_t increment;

 public:
  idx_t Capacity() const override { return Size(); }
  idx_t GetDataSize(const LogicalType& type, idx_t count) const override {
    return GetTypeIdSize(type.InternalType()) * count;
  }
  idx_t GetAllocationSize() const override;
  std::string ToString(const LogicalType& type, idx_t count) const override;
  Value GetValue(const LogicalType& type, idx_t index) const override;
  bool TrySerialize(Serializer& serializer, const LogicalType& type,
                    bool compressed_serialization) const override;
  static std::shared_ptr<VectorBuffer> Deserialize(Deserializer& deserializer,
                                                   const LogicalType& type,
                                                   idx_t count);

 protected:
  std::shared_ptr<VectorBuffer> FlattenSliceInternal(
    const LogicalType& type, const SelectionVector& sel,
    idx_t count) const override;
};

}  // namespace duckdb
