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

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs::codecs {

struct NumericAxis : duckdb::NumericTypes {
  template<typename F>
  IRS_FORCE_INLINE static auto Dispatch(duckdb::PhysicalType physical, F&& f)
    -> decltype(f.template operator()<duckdb::PhysicalType::INT8>()) {
    using enum duckdb::PhysicalType;
    switch (physical) {
      case BOOL:
      case INT8:
        return f.template operator()<INT8>();
      case INT16:
        return f.template operator()<INT16>();
      case INT32:
        return f.template operator()<INT32>();
      case INT64:
        return f.template operator()<INT64>();
      case UINT8:
        return f.template operator()<UINT8>();
      case UINT16:
        return f.template operator()<UINT16>();
      case UINT32:
        return f.template operator()<UINT32>();
      case UINT64:
      case LIST:
        return f.template operator()<UINT64>();
      case INT128:
        return f.template operator()<INT128>();
      case UINT128:
        return f.template operator()<UINT128>();
      case FLOAT:
        return f.template operator()<FLOAT>();
      case DOUBLE:
        return f.template operator()<DOUBLE>();
      default:
        return decltype(f.template operator()<INT8>())();
    }
  }
};

}  // namespace irs::codecs
