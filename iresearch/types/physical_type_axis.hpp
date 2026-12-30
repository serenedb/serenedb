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

#include <absl/algorithm/container.h>

#include <type_traits>
#include <utility>

#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace duckdb {

[[noreturn]] void ThrowUnsupportedPhysicalType(PhysicalType type);

template<bool BOOL_AS_BYTE, typename... TYPES>
struct BasicPhysicalTypeAxis : irs::Axis<GetTypeId<TYPES>()...> {
  template<typename... MORE>
  using With = BasicPhysicalTypeAxis<BOOL_AS_BYTE, TYPES..., MORE...>;
  using BoolAsByte = BasicPhysicalTypeAxis<true, TYPES...>;

  static constexpr PhysicalType Of(PhysicalType type) noexcept { return type; }

  static constexpr bool Contains(PhysicalType type) noexcept {
    return ((type == GetTypeId<TYPES>()) || ...);
  }

  template<PhysicalType K, typename F>
  IRS_FORCE_INLINE static decltype(auto) Call(F&& f) {
    constexpr auto& kKeys = BasicPhysicalTypeAxis::kKeys;
    constexpr auto kAt = absl::c_find(kKeys, K) - kKeys.begin();
    return std::forward<F>(f).template operator()<TYPES...[kAt]>();
  }

  template<typename F>
  IRS_FORCE_INLINE static auto Dispatch(PhysicalType type, F&& f) {
    return Dispatch(type, f, [type] { ThrowUnsupportedPhysicalType(type); });
  }

  template<typename F, typename Otherwise>
  IRS_FORCE_INLINE static auto Dispatch(PhysicalType type, F&& f,
                                        Otherwise&& otherwise)
    -> decltype(f.template operator()<BasicPhysicalTypeAxis::kKeys[0]>()) {
    using enum PhysicalType;
    switch (type) {
      case BOOL:
        if constexpr (Contains(BOOL) && !BOOL_AS_BYTE) {
          return f.template operator()<BOOL>();
        } else if constexpr (!BOOL_AS_BYTE) {
          break;
        } else {
          [[fallthrough]];
        }
      case INT8:
        if constexpr (Contains(INT8)) {
          return f.template operator()<INT8>();
        }
        break;
      case INT16:
        if constexpr (Contains(INT16)) {
          return f.template operator()<INT16>();
        }
        break;
      case INT32:
        if constexpr (Contains(INT32)) {
          return f.template operator()<INT32>();
        }
        break;
      case INT64:
        if constexpr (Contains(INT64)) {
          return f.template operator()<INT64>();
        }
        break;
      case UINT8:
        if constexpr (Contains(UINT8)) {
          return f.template operator()<UINT8>();
        }
        break;
      case UINT16:
        if constexpr (Contains(UINT16)) {
          return f.template operator()<UINT16>();
        }
        break;
      case UINT32:
        if constexpr (Contains(UINT32)) {
          return f.template operator()<UINT32>();
        }
        break;
      case UINT64:
        if constexpr (Contains(UINT64)) {
          return f.template operator()<UINT64>();
        }
        break;
      case INT128:
        if constexpr (Contains(INT128)) {
          return f.template operator()<INT128>();
        }
        break;
      case UINT128:
        if constexpr (Contains(UINT128)) {
          return f.template operator()<UINT128>();
        }
        break;
      case FLOAT:
        if constexpr (Contains(FLOAT)) {
          return f.template operator()<FLOAT>();
        }
        break;
      case DOUBLE:
        if constexpr (Contains(DOUBLE)) {
          return f.template operator()<DOUBLE>();
        }
        break;
      case INTERVAL:
        if constexpr (Contains(INTERVAL)) {
          return f.template operator()<INTERVAL>();
        }
        break;
      case VARCHAR:
        if constexpr (Contains(VARCHAR)) {
          return f.template operator()<VARCHAR>();
        }
        break;
      default:
        break;
    }
    using Result =
      decltype(f.template operator()<BasicPhysicalTypeAxis::kKeys[0]>());
    if constexpr (std::is_void_v<decltype(otherwise())> &&
                  !std::is_void_v<Result>) {
      otherwise();
      SDB_UNREACHABLE();
    } else {
      return otherwise();
    }
  }
};

template<typename... TYPES>
using PhysicalTypeAxis = BasicPhysicalTypeAxis<false, TYPES...>;

using EnumTypes = PhysicalTypeAxis<uint8_t, uint16_t, uint32_t>;
using DecimalTypes = PhysicalTypeAxis<int16_t, int32_t, int64_t, hugeint_t>;
using IntegerTypes = PhysicalTypeAxis<int8_t, int16_t, int32_t, int64_t,
                                      uint8_t, uint16_t, uint32_t, uint64_t>;
using IntegralTypes = IntegerTypes::With<hugeint_t, uhugeint_t>;
using NumericTypes = IntegralTypes::With<float, double>;
using FixedWidthTypes = NumericTypes::With<bool, interval_t>;
using PrimitiveTypes = FixedWidthTypes::With<string_t>;

//! The sizes of FixedWidthTypes and of string_t
struct ValueSizeAxis
  : irs::Axis<idx_t{8}, idx_t{16}, idx_t{4}, idx_t{1}, idx_t{2}> {
  static constexpr idx_t Of(idx_t size) noexcept { return size; }
};

}  // namespace duckdb
