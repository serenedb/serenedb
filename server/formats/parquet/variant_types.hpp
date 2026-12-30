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

#pragma once

#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/variant/type_axis.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "server/formats/parquet/variant_decoder.hpp"

namespace duckdb {

template<VariantPrimitiveType ID, typename T>
struct ParquetVariantStorage {
  static constexpr auto kPrimitive = ID;
  using Type = T;
};

template<VariantLogicalType ID, VariantPrimitiveType PRIMITIVE, typename T>
using ParquetVariantEntry =
  irs::TypeEntry<ID, ParquetVariantStorage<PRIMITIVE, T>>;

using NativeParquetVariantTypes = irs::TypeAxis<
  ParquetVariantEntry<VariantLogicalType::INT8, VariantPrimitiveType::INT8,
                      int8_t>,
  ParquetVariantEntry<VariantLogicalType::INT16, VariantPrimitiveType::INT16,
                      int16_t>,
  ParquetVariantEntry<VariantLogicalType::INT32, VariantPrimitiveType::INT32,
                      int32_t>,
  ParquetVariantEntry<VariantLogicalType::INT64, VariantPrimitiveType::INT64,
                      int64_t>,
  ParquetVariantEntry<VariantLogicalType::FLOAT, VariantPrimitiveType::FLOAT,
                      float>,
  ParquetVariantEntry<VariantLogicalType::DOUBLE, VariantPrimitiveType::DOUBLE,
                      double>,
  ParquetVariantEntry<VariantLogicalType::UUID, VariantPrimitiveType::UUID,
                      hugeint_t>,
  ParquetVariantEntry<VariantLogicalType::DATE, VariantPrimitiveType::DATE,
                      int32_t>,
  ParquetVariantEntry<VariantLogicalType::TIME_MICROS,
                      VariantPrimitiveType::TIME_NTZ_MICROS, int64_t>,
  ParquetVariantEntry<VariantLogicalType::TIMESTAMP_MICROS,
                      VariantPrimitiveType::TIMESTAMP_NTZ_MICROS, int64_t>,
  ParquetVariantEntry<VariantLogicalType::TIMESTAMP_NANOS,
                      VariantPrimitiveType::TIMESTAMP_NTZ_NANOS, int64_t>,
  ParquetVariantEntry<VariantLogicalType::TIMESTAMP_MICROS_TZ,
                      VariantPrimitiveType::TIMESTAMP_MICROS, int64_t>,
  ParquetVariantEntry<VariantLogicalType::TIMESTAMP_NANOS_TZ,
                      VariantPrimitiveType::TIMESTAMP_NANOS, int64_t>>;

//! Parquet doesn't have these: they are written as a signed type that can hold
//! them, the last four only as long as the value fits
using ConvertedParquetVariantTypes =
  irs::TypeAxis<ParquetVariantEntry<VariantLogicalType::UINT8,
                                    VariantPrimitiveType::INT16, int16_t>,
                ParquetVariantEntry<VariantLogicalType::UINT16,
                                    VariantPrimitiveType::INT32, int32_t>,
                ParquetVariantEntry<VariantLogicalType::UINT32,
                                    VariantPrimitiveType::INT64, int64_t>,
                ParquetVariantEntry<VariantLogicalType::UINT64,
                                    VariantPrimitiveType::INT64, int64_t>,
                ParquetVariantEntry<VariantLogicalType::UINT128,
                                    VariantPrimitiveType::INT64, int64_t>,
                ParquetVariantEntry<VariantLogicalType::INT128,
                                    VariantPrimitiveType::INT64, int64_t>>;

using ParquetVariantTypes =
  NativeParquetVariantTypes::Join<ConvertedParquetVariantTypes>;

inline constexpr auto kShreddedParquetVariantTypes = [] {
  using VARIANT = VariantLogicalType;
  auto types = VariantTypes::SetOf(
    VARIANT::BOOL_TRUE, VARIANT::BOOL_FALSE, VARIANT::DECIMAL, VARIANT::BLOB,
    VARIANT::VARCHAR, VARIANT::OBJECT, VARIANT::ARRAY);
  for (const auto type : NativeParquetVariantTypes::kKeys) {
    types |= VariantTypes::SetOf(type);
  }
  return types;
}();

}  // namespace duckdb
