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

#include "iresearch/types/string_type.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"

namespace duckdb {

template<typename STATE>
struct VariantBlobWriter {
  using result_type = void;

  static void VisitNull(STATE&) {}
  static void VisitBoolean(bool, STATE&) {}

  template<VariantLogicalType, typename T>
  static void VisitFixed(T value, STATE& state) {
    Store<T>(value, state.GetDestination());
    state.blob_size += sizeof(T);
  }

  template<VariantLogicalType>
  static void VisitText(const string_t& text, STATE& state) {
    WriteVarint(text.GetSize(), state);
    memcpy(state.GetDestination(), text.GetData(), text.GetSize());
    state.blob_size += text.GetSize();
  }

  template<typename T>
  static void VisitDecimal(T value, uint32_t width, uint32_t scale,
                           STATE& state) {
    WriteVarint(width, state);
    WriteVarint(scale, state);
    Store<T>(value, state.GetDestination());
    state.blob_size += sizeof(T);
  }

  static void WriteVarint(uint32_t value, STATE& state) {
    state.blob_size +=
      EncodingUtil::EncodeUnsignedLEB128(state.GetDestination(), value);
  }
};

}  // namespace duckdb
