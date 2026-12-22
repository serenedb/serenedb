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

#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <memory>

namespace irs {

void CertifyPayloads(duckdb::Vector& vector,
                     const std::shared_ptr<const void>& owner) {
  switch (vector.GetType().InternalType()) {
    case duckdb::PhysicalType::VARCHAR:
      if (const auto& buffer = vector.GetBufferRef();
          owner || (buffer && buffer->GetAuxiliaryData())) {
        duckdb::StringVector::AddAuxiliaryData(
          vector, std::make_unique<ImmutablePayloads>(owner));
      }
      return;
    case duckdb::PhysicalType::STRUCT:
      for (auto& child : duckdb::StructVector::GetEntries(vector)) {
        CertifyPayloads(child, owner);
      }
      return;
    case duckdb::PhysicalType::LIST:
      CertifyPayloads(duckdb::ListVector::GetChildMutable(vector), owner);
      return;
    default:
      return;
  }
}

}  // namespace irs
