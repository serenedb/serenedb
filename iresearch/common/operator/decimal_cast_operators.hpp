////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/common/operator/add.hpp"
#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/multiply.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/types/decimal.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Decimal Casts
//===--------------------------------------------------------------------===//
struct TryCastToDecimal {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result,
                               CastParameters& parameters, uint8_t width,
                               uint8_t scale) {
    throw NotImplementedException("Unimplemented type for TryCastToDecimal!");
  }

  template<typename DST>
  static bool Batch(const string_t* input, idx_t count, DST* result,
                    uint8_t width, uint8_t scale);
};

struct TryCastToDecimalCommaSeparated {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result,
                               CastParameters& parameters, uint8_t width,
                               uint8_t scale) {
    throw NotImplementedException("Unimplemented type for TryCastToDecimal!");
  }
};

struct TryCastFromDecimal {
  template<typename SRC, typename DST>
  static inline bool Operation(SRC input, DST& result,
                               CastParameters& parameters, uint8_t width,
                               uint8_t scale) {
    throw NotImplementedException("Unimplemented type for TryCastFromDecimal!");
  }
};

//===--------------------------------------------------------------------===//
// Cast Decimal <-> bool
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(bool input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(bool input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(bool input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(bool input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, bool& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, bool& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, bool& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, bool& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> int8_t
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(int8_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int8_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int8_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int8_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, int8_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, int8_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, int8_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, int8_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> int16_t
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(int16_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int16_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int16_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int16_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, int16_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, int16_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, int16_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, int16_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> int32_t
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(int32_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int32_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int32_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int32_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, int32_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, int32_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, int32_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, int32_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> int64_t
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(int64_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int64_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int64_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(int64_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, int64_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, int64_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, int64_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, int64_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> hugeint_t
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(hugeint_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(hugeint_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(hugeint_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(hugeint_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, hugeint_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, hugeint_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, hugeint_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, hugeint_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> uhugeint_t
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(uhugeint_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uhugeint_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uhugeint_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uhugeint_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, uhugeint_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, uhugeint_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, uhugeint_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, uhugeint_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> uint8_t
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(uint8_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint8_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint8_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint8_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, uint8_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, uint8_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, uint8_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, uint8_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> uint16_t
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(uint16_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint16_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint16_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint16_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, uint16_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, uint16_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, uint16_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, uint16_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> uint32_t
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(uint32_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint32_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint32_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint32_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, uint32_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, uint32_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, uint32_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, uint32_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> uint64_t
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(uint64_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint64_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint64_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(uint64_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, uint64_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, uint64_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, uint64_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, uint64_t& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> float
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(float input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(float input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(float input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(float input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, float& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, float& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, float& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, float& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> double
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(double input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(double input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(double input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(double input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);

template<>
bool TryCastFromDecimal::Operation(int16_t input, double& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int32_t input, double& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(int64_t input, double& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);
template<>
bool TryCastFromDecimal::Operation(hugeint_t input, double& result,
                                   CastParameters& parameters, uint8_t width,
                                   uint8_t scale);

//===--------------------------------------------------------------------===//
// Cast Decimal <-> VARCHAR
//===--------------------------------------------------------------------===//
template<>
bool TryCastToDecimal::Operation(string_t input, int16_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(string_t input, int32_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(string_t input, int64_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimal::Operation(string_t input, hugeint_t& result,
                                 CastParameters& parameters, uint8_t width,
                                 uint8_t scale);
template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input, int16_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale);
template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input, int32_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale);
template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input, int64_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale);
template<>
bool TryCastToDecimalCommaSeparated::Operation(string_t input,
                                               hugeint_t& result,
                                               CastParameters& parameters,
                                               uint8_t width, uint8_t scale);

struct StringCastFromDecimal {
  template<typename SRC>
  static inline string_t Operation(SRC input, uint8_t width, uint8_t scale,
                                   StringHeap& heap) {
    throw NotImplementedException("Unimplemented type for string cast!");
  }
};

template<>
string_t StringCastFromDecimal::Operation(int16_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap);
template<>
string_t StringCastFromDecimal::Operation(int32_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap);
template<>
string_t StringCastFromDecimal::Operation(int64_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap);
template<>
string_t StringCastFromDecimal::Operation(hugeint_t input, uint8_t width,
                                          uint8_t scale, StringHeap& heap);

//===--------------------------------------------------------------------===//
// Cast VARCHAR <-> Decimal
//===--------------------------------------------------------------------===//
template<typename T>
struct DecimalCastTraits {
  using POWERS_OF_TEN_CLASS = NumericHelper;
};

template<>
struct DecimalCastTraits<hugeint_t> {
  using POWERS_OF_TEN_CLASS = Hugeint;
};

template<>
struct DecimalCastTraits<uhugeint_t> {
  using POWERS_OF_TEN_CLASS = Uhugeint;
};

}  // namespace duckdb
