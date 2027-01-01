////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <cstdint>
#include <string_view>
#include <utility>

#include "iresearch/types/logical_type.hpp"

namespace sdb::connector {

inline constexpr std::string_view kL2Distance = "l2_distance";
inline constexpr std::string_view kL2DistanceOp = "<->";
inline constexpr std::string_view kL2SqrDistance = "l2_sqr_distance";
inline constexpr std::string_view kL1Distance = "l1_distance";
inline constexpr std::string_view kL1DistanceOp = "<+>";
inline constexpr std::string_view kCosineDistanceOp = "<=>";
inline constexpr std::string_view kCosineDistance = "cosine_distance";
inline constexpr std::string_view kCosineSimilarity = "cosine_similarity";
inline constexpr std::string_view kIP = "inner_product";
inline constexpr std::string_view kNegativeIP = "negative_inner_product";
inline constexpr std::string_view kNegativeIPDistanceOp = "<#>";
inline constexpr std::string_view kL1Norm = "l1_norm";
inline constexpr std::string_view kL2Norm = "l2_norm";
inline constexpr std::string_view kMaxSim = "maxsim";

inline bool IsMultiVector(const duckdb::LogicalType& type) noexcept {
  return type.id() == duckdb::LogicalTypeId::LIST &&
         duckdb::ListType::GetChildType(type).id() ==
           duckdb::LogicalTypeId::ARRAY;
}

inline duckdb::LogicalType VectorQueryType(uint32_t dims, bool maxsim) {
  auto vector = duckdb::LogicalType::ARRAY(duckdb::LogicalType::FLOAT, dims);
  return maxsim ? duckdb::LogicalType::LIST(vector) : std::move(vector);
}

inline uint32_t VectorDimension(const duckdb::LogicalType& type) noexcept {
  const auto& vector =
    IsMultiVector(type) ? duckdb::ListType::GetChildType(type) : type;
  if (vector.id() != duckdb::LogicalTypeId::ARRAY ||
      duckdb::ArrayType::GetChildType(vector).id() !=
        duckdb::LogicalTypeId::FLOAT) {
    return 0;
  }
  return static_cast<uint32_t>(duckdb::ArrayType::GetSize(vector));
}

}  // namespace sdb::connector
