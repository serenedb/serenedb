////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/formats/column/immutable_payloads.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstring>
#include <iresearch/common/allocator.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector_operations/vector_operations.hpp>
#include <memory>

namespace irs {

void CertifyPayloads(duckdb::Vector& vector) {
  switch (vector.GetType().InternalType()) {
    case duckdb::PhysicalType::VARCHAR:
      if (const auto& buffer = vector.GetBufferRef();
          buffer && buffer->GetAuxiliaryData()) {
        duckdb::StringVector::AddAuxiliaryData(
          vector, std::make_unique<ImmutablePayloads>());
      }
      return;
    case duckdb::PhysicalType::STRUCT:
      for (auto& child : duckdb::StructVector::GetEntries(vector)) {
        CertifyPayloads(child);
      }
      return;
    case duckdb::PhysicalType::LIST:
      CertifyPayloads(duckdb::ListVector::GetChildMutable(vector));
      return;
    default:
      return;
  }
}

namespace {

class PayloadBlock final : public duckdb::AuxiliaryDataHolder {
 public:
  explicit PayloadBlock(uint64_t size)
    : _data{duckdb::Allocator::DefaultAllocator().Allocate(size)} {}

  char* Data() noexcept { return reinterpret_cast<char*>(_data.get()); }
  duckdb::idx_t GetAllocationSize() const final { return _data.GetSize(); }

 private:
  duckdb::AllocatedData _data;
};

void CopyStrings(duckdb::Vector& target, std::span<const CopiedRows> copies) {
  auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(target);
  auto& valid = duckdb::FlatVector::ValidityMutable(target);
  uint64_t bytes = 0;
  for (const auto& copy : copies) {
    valid.CopySel(duckdb::FlatVector::Validity(*copy.source),
                  *duckdb::FlatVector::IncrementalSelectionVector(), copy.from,
                  copy.at, copy.count);
    std::copy_n(
      duckdb::FlatVector::GetData<duckdb::string_t>(*copy.source) + copy.from,
      copy.count, out + copy.at);
    for (auto i = copy.at; i != copy.at + copy.count; ++i) {
      if (valid.RowIsValid(i) && !out[i].IsInlined()) {
        bytes += out[i].GetSize();
      }
    }
  }
  if (bytes == 0) {
    return;
  }
  auto block = std::make_unique<PayloadBlock>(bytes);
  auto* data = block->Data();
  for (const auto& copy : copies) {
    for (auto i = copy.at; i != copy.at + copy.count; ++i) {
      if (valid.RowIsValid(i) && !out[i].IsInlined()) {
        const auto size = out[i].GetSize();
        std::memcpy(data, out[i].GetData(), size);
        out[i].SetPointer(data);
        data += size;
      }
    }
  }
  duckdb::StringVector::AddAuxiliaryData(target, std::move(block));
}

}  // namespace

void CopyPieceRows(duckdb::Vector& target, std::span<const CopiedRows> copies) {
  if (target.GetType().InternalType() == duckdb::PhysicalType::VARCHAR &&
      absl::c_all_of(copies, [](const CopiedRows& copy) {
        return copy.source->GetVectorType() == duckdb::VectorType::FLAT_VECTOR;
      })) {
    CopyStrings(target, copies);
    return;
  }
  for (const auto& copy : copies) {
    duckdb::VectorOperations::Copy(*copy.source, target, copy.from + copy.count,
                                   copy.from, copy.at);
  }
}

}  // namespace irs
