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

#include "iresearch/common/types/string_type.hpp"

#include <algorithm>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {

constexpr idx_t string_t::MAX_STRING_SIZE;
constexpr idx_t string_t::INLINE_LENGTH;

void string_t::ThrowTooLarge(idx_t size) {
  throw ObjectSizeException(
    "Cannot create a string of size: '%d', the maximum supported string size "
    "is: '%d'",
    size, MAX_STRING_SIZE);
}

string_t string_t::CopyInlined(const char* data, uint32_t len) {
  string_t result(len);
  memcpy(result.value.inlined.inlined, data, len);
  return result;
}

void string_t::Verify() const {
#ifdef D_ASSERT_IS_ENABLED
  DUCKDB_DEBUG_VERIFY_GUARD();
  ForceVerify();
#endif
}

void string_t::ForceVerify() const {
  VerifyUTF8();
  VerifyCharacters();
}

void string_t::VerifyUTF8() const {
  auto dataptr = GetData();
  (void)dataptr;
  D_ASSERT(dataptr);

  if (!irs::utf8_utils::IsValid(dataptr, GetSize())) {
    throw InternalException("Invalid UTF8 found in string - %s", AsView());
  }
}

void string_t::VerifyCharacters() const {
  auto dataptr = GetData();
  (void)dataptr;
  D_ASSERT(dataptr);

  // verify that the prefix contains the first four characters of the string
  for (idx_t i = 0; i < std::min<idx_t>(PREFIX_LENGTH, GetSize()); i++) {
    if (GetPrefix()[i] != dataptr[i]) {
      throw InternalException(
        "Internal string inconsistency - string_t prefix did not match actual "
        "string "
        "prefix.\nThis could mean a missing string_t::Finalize() call.");
    }
  }
  // verify that for strings with length <= INLINE_LENGTH, the rest of the
  // string is zero
  for (idx_t i = GetSize(); i < INLINE_LENGTH; i++) {
    if (GetData()[i] != '\0') {
      throw InternalException(
        "Internal string inconsistency - string_t data did not contain padding "
        "zero's\nThis could mean a missing string_t::Finalize() call.");
    }
  }
}

}  // namespace duckdb
