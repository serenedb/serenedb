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

#include "iresearch/types/text/number.hpp"

#include <absl/strings/numbers.h>

#include <bit>
#include <charconv>
#include <cmath>
#include <cstring>
#include <span>
#include <string_view>

#include "iresearch/types/text/number_float.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

#if DUCKDB_NUMBER_TEXT_SIMD
using WideWriter = NumberText::Mixed;
#else
using WideWriter = NumberText::Portable;
#endif

#if defined(__x86_64__)
IRS_TARGET_AVX512_IFMA static char* WriteUnsignedIfma(NumberText::Wide value,
                                                      char* out) {
  return NumberText::WriteUnsignedWith<NumberText::IfmaMixed>(value, out);
}

IRS_TARGET_AVX512_IFMA static char* WriteSignedIfma(hugeint_t value,
                                                    char* out) {
  return NumberText::WriteSignedWith<NumberText::IfmaMixed>(value, out);
}

IRS_TARGET_AVX512_IFMA static char* WritePartsIfma(
  std::span<const uint64_t> parts, char* out) {
  return NumberText::WritePartsWith<NumberText::Ifma>(parts, out);
}
#endif

char* NumberText::WriteUnsigned(uhugeint_t value, char* out) {
#if defined(__x86_64__)
  if (irs::HasAvx512Ifma()) {
    return WriteUnsignedIfma({value.upper, value.lower}, out);
  }
#endif
  return WriteUnsignedWith<WideWriter>({value.upper, value.lower}, out);
}

char* NumberText::WriteSigned(hugeint_t value, char* out) {
#if defined(__x86_64__)
  if (irs::HasAvx512Ifma()) {
    return WriteSignedIfma(value, out);
  }
#endif
  return WriteSignedWith<WideWriter>(value, out);
}

char* NumberText::WriteParts(std::span<const uint64_t> parts, char* out) {
#if defined(__x86_64__)
  if (irs::HasAvx512Ifma()) {
    return WritePartsIfma(parts, out);
  }
#endif
  return WritePartsWith<Default>(parts, out);
}

template<typename T>
char* NumberText::WriteDecimal(T value, uint8_t width, uint8_t scale,
                               char* out) {
  return WriteDecimalWith<Default>(value, scale, out);
}

template char* NumberText::WriteDecimal<int16_t>(int16_t value, uint8_t width,
                                                 uint8_t scale, char* out);
template char* NumberText::WriteDecimal<int32_t>(int32_t value, uint8_t width,
                                                 uint8_t scale, char* out);
template char* NumberText::WriteDecimal<int64_t>(int64_t value, uint8_t width,
                                                 uint8_t scale, char* out);
template char* NumberText::WriteDecimal<hugeint_t>(hugeint_t value,
                                                   uint8_t width, uint8_t scale,
                                                   char* out);

#if defined(__x86_64__)
template<typename FORM, typename T>
IRS_TARGET_AVX512_IFMA static char* WriteFloatIfma(T value, char* out) {
  return number_text_float::WriteFloat<FORM, NumberText::Ifma>(value, out);
}
#endif

template<typename FORM, typename T>
static char* WriteFloatOf(T value, char* out) {
#if defined(__x86_64__)
  if (irs::HasAvx512Ifma()) {
    return WriteFloatIfma<FORM>(value, out);
  }
#endif
  return number_text_float::WriteFloat<FORM, NumberText::Default>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::Postgres, double>(double value,
                                                           char* out) {
  return WriteFloatOf<Postgres>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::Postgres, float>(float value,
                                                          char* out) {
  return WriteFloatOf<Postgres>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::DuckDB, double>(double value,
                                                         char* out) {
  return WriteFloatOf<DuckDB>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::DuckDB, float>(float value,
                                                        char* out) {
  return WriteFloatOf<DuckDB>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::Json, double>(double value,
                                                       char* out) {
  return WriteFloatOf<Json>(value, out);
}

template<>
char* NumberText::WriteFloat<NumberText::Json, float>(float value, char* out) {
  return WriteFloatOf<Json>(value, out);
}

#if defined(__x86_64__)
IRS_TARGET_AVX512_IFMA char* NumberText::Ifma::WriteUnsignedOutOfLine(
  uint64_t value, char* out) {
  return WriteUnsigned(value, out);
}

IRS_TARGET_AVX512_IFMA char* NumberText::Ifma::WriteSignedOutOfLine(
  int64_t value, char* out) {
  return WriteSigned(value, out);
}
#endif

}  // namespace duckdb
