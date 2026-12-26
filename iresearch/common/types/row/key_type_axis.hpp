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

#include "iresearch/common/types.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/formats/column/codecs/numeric_axis.hpp"
#include "iresearch/utils/dispatch.hpp"

namespace duckdb {

template<PhysicalType K>
struct KeyTypeOf : irs::codecs::NumericOf<K> {};

template<>
struct KeyTypeOf<PhysicalType::BOOL> {
  using Type = bool;
};

template<>
struct KeyTypeOf<PhysicalType::VARCHAR> {
  using Type = string_t;
};

template<PhysicalType... KEYS>
struct KeyTypeAxis : irs::Axis<KEYS...> {
  static constexpr PhysicalType Of(const PhysicalType type) noexcept {
    return type;
  }
  static constexpr bool Contains(const PhysicalType type) noexcept {
    return ((type == KEYS) || ...);
  }
  template<PhysicalType K, typename F>
  IRS_FORCE_INLINE static decltype(auto) Call(F&& f) {
    return std::forward<F>(f)
      .template operator()<typename KeyTypeOf<K>::Type>();
  }
};

template<PhysicalType... EXTRA>
using FixedKeyTypeAxis =
  KeyTypeAxis<PhysicalType::BOOL, PhysicalType::INT8, PhysicalType::INT16,
              PhysicalType::INT32, PhysicalType::INT64, PhysicalType::INT128,
              PhysicalType::UINT8, PhysicalType::UINT16, PhysicalType::UINT32,
              PhysicalType::UINT64, PhysicalType::UINT128, EXTRA...>;

using HashIdentifiedTypes =
  KeyTypeAxis<PhysicalType::BOOL, PhysicalType::INT8, PhysicalType::INT16,
              PhysicalType::INT32, PhysicalType::INT64, PhysicalType::UINT8,
              PhysicalType::UINT16, PhysicalType::UINT32, PhysicalType::UINT64,
              PhysicalType::FLOAT, PhysicalType::DOUBLE>;

}  // namespace duckdb
