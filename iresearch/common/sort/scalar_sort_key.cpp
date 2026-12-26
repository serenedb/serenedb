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

#include "iresearch/common/sorting/scalar_sort_key.hpp"

#include "iresearch/common/radix.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"

namespace duckdb {

template<typename T>
static uint64_t EncodeScalarSortKey(const T value) {
  if constexpr (std::is_same_v<T, double>) {
    return Radix::EncodeDouble(value);
  } else if constexpr (std::is_same_v<T, float>) {
    return Radix::EncodeFloat(value);
  } else if constexpr (std::is_signed_v<T>) {
    return static_cast<uint64_t>(static_cast<int64_t>(value)) ^
           (uint64_t(1) << 63);
  } else {
    return static_cast<uint64_t>(value);
  }
}

template<typename T>
static void CreateScalarSortKeys(const Vector& values, const idx_t count,
                                 uint64_t* keys) {
  UnifiedVectorFormat format;
  values.ToUnifiedFormat(format);
  const auto data = UnifiedVectorFormat::GetData<T>(format);
  if (!format.sel->IsSet() && format.validity.CannotHaveNull()) {
    for (idx_t i = 0; i < count; ++i) {
      keys[i] = EncodeScalarSortKey(data[i]);
    }
    return;
  }
  for (idx_t i = 0; i < count; ++i) {
    const auto idx = format.sel->get_index(i);
    keys[i] =
      format.validity.RowIsValid(idx) ? EncodeScalarSortKey(data[idx]) : 0;
  }
}

using create_scalar_sort_keys_t = void (*)(const Vector& values, idx_t count,
                                           uint64_t* keys);

static create_scalar_sort_keys_t GetCreateScalarSortKeys(
  const LogicalType& type) {
  switch (type.InternalType()) {
    case PhysicalType::BOOL:
      return CreateScalarSortKeys<bool>;
    case PhysicalType::INT8:
      return CreateScalarSortKeys<int8_t>;
    case PhysicalType::INT16:
      return CreateScalarSortKeys<int16_t>;
    case PhysicalType::INT32:
      return CreateScalarSortKeys<int32_t>;
    case PhysicalType::INT64:
      return CreateScalarSortKeys<int64_t>;
    case PhysicalType::UINT8:
      return CreateScalarSortKeys<uint8_t>;
    case PhysicalType::UINT16:
      return CreateScalarSortKeys<uint16_t>;
    case PhysicalType::UINT32:
      return CreateScalarSortKeys<uint32_t>;
    case PhysicalType::UINT64:
      return CreateScalarSortKeys<uint64_t>;
    case PhysicalType::FLOAT:
      return CreateScalarSortKeys<float>;
    case PhysicalType::DOUBLE:
      return CreateScalarSortKeys<double>;
    default:
      return nullptr;
  }
}

bool ScalarSortKey::Supports(const LogicalType& type) {
  return GetCreateScalarSortKeys(type) != nullptr;
}

void ScalarSortKey::Create(const Vector& values, const idx_t count,
                           uint64_t* keys) {
  GetCreateScalarSortKeys(values.GetType())(values, count, keys);
}

}  // namespace duckdb
