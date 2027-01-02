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

#include <cstring>
#include <string_view>
#include <type_traits>

#include "iresearch/types/string_type.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

struct PlainPayload {};

struct EnumPayload {
  const string_t* values;
};

struct DecimalPayload {
  uint32_t width;
  uint32_t scale;
};

template<typename T, typename PAYLOAD = PlainPayload>
IRS_FORCE_INLINE idx_t VariantValueSize(const T& value,
                                        const PAYLOAD& payload = {}) {
  if constexpr (std::is_same_v<PAYLOAD, EnumPayload>) {
    return VariantValueSize(payload.values[value]);
  } else if constexpr (std::is_same_v<PAYLOAD, DecimalPayload>) {
    return EncodingUtil::LEB128Size(payload.width) +
           EncodingUtil::LEB128Size(payload.scale) + sizeof(T);
  } else if constexpr (std::is_same_v<T, VariantNestedData>) {
    return EncodingUtil::LEB128Size(value.child_count) +
           (value.child_count ? EncodingUtil::LEB128Size(value.children_idx)
                              : 0);
  } else if constexpr (std::is_same_v<T, bool>) {
    return 0;
  } else if constexpr (std::is_same_v<T, string_t>) {
    return EncodingUtil::LEB128Size(value.GetSize()) + value.GetSize();
  } else if constexpr (std::is_same_v<T, std::string_view>) {
    return EncodingUtil::LEB128Size(value.size()) + value.size();
  } else {
    return sizeof(T);
  }
}

template<typename T, typename PAYLOAD = PlainPayload>
IRS_FORCE_INLINE data_ptr_t WriteVariantValue(data_ptr_t out, const T& value,
                                              const PAYLOAD& payload = {}) {
  if constexpr (std::is_same_v<PAYLOAD, EnumPayload>) {
    return WriteVariantValue(out, payload.values[value]);
  } else if constexpr (std::is_same_v<T, VariantNestedData>) {
    out += EncodingUtil::EncodeUnsignedLEB128(out, value.child_count);
    if (value.child_count) {
      out += EncodingUtil::EncodeUnsignedLEB128(out, value.children_idx);
    }
    return out;
  } else if constexpr (std::is_same_v<T, bool>) {
    return out;
  } else if constexpr (std::is_same_v<T, string_t>) {
    return WriteVariantValue(out, value.AsView());
  } else if constexpr (std::is_same_v<T, std::string_view>) {
    out += EncodingUtil::EncodeUnsignedLEB128(out, value.size());
    memcpy(out, value.data(), value.size());
    return out + value.size();
  } else {
    if constexpr (std::is_same_v<PAYLOAD, DecimalPayload>) {
      out += EncodingUtil::EncodeUnsignedLEB128(out, payload.width);
      out += EncodingUtil::EncodeUnsignedLEB128(out, payload.scale);
    }
    Store(value, out);
    return out + sizeof(T);
  }
}

template<typename STATE>
struct VariantBlobWriter {
  using result_type = void;

  static void VisitNull(STATE&) {}
  static void VisitBoolean(bool, STATE&) {}

  template<VariantLogicalType, typename T>
  static void VisitFixed(T value, STATE& state) {
    Write(state, value);
  }

  template<VariantLogicalType>
  static void VisitText(const string_t& text, STATE& state) {
    Write(state, text);
  }

  template<typename T>
  static void VisitDecimal(T value, uint32_t width, uint32_t scale,
                           STATE& state) {
    Write(state, value, DecimalPayload{width, scale});
  }

  template<typename T, typename PAYLOAD = PlainPayload>
  IRS_FORCE_INLINE static void Write(STATE& state, const T& value,
                                     const PAYLOAD& payload = {}) {
    const auto out = state.GetDestination();
    state.blob_size +=
      static_cast<uint32_t>(WriteVariantValue(out, value, payload) - out);
  }
};

}  // namespace duckdb
