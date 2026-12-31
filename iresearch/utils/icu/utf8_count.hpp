////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <bit>
#include <cstdint>
#include <string_view>
#include <utility>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

template<idx_t N, typename Visit>
IRS_FORCE_INLINE void VisitUtf8Lanes(const char* input, idx_t n,
                                     Visit&& visit) {
  const auto leads = [input](idx_t at) -> uint64_t {
    return irs::simd::MoveMask(
      irs::simd::Load<irs::simd::Vec<int8_t, N>>(input + at) >= int8_t(-64));
  };
  idx_t i = 0;
  for (; i + N <= n; i += N) {
    if (visit(i, leads(i))) {
      return;
    }
  }
  if (i != n) {
    visit(i, leads(n - N) >> (N - (n - i)));
  }
}

template<typename Visit>
IRS_FORCE_INLINE void VisitUtf8Leads(const char* input, idx_t n,
                                     Visit&& visit) {
  if (n >= 32) {
    VisitUtf8Lanes<32>(input, n, visit);
  } else if (n >= 16) {
    VisitUtf8Lanes<16>(input, n, visit);
  } else if (n >= 8) {
    VisitUtf8Lanes<8>(input, n, visit);
  } else {
    const auto bytes = std::bit_cast<irs::simd::Vec<int8_t, 8>>(
      irs::LoadPartial64(reinterpret_cast<const uint8_t*>(input), n));
    visit(0,
          irs::simd::MoveMask(bytes >= int8_t(-64)) & ((uint64_t{1} << n) - 1));
  }
}

inline idx_t Utf8CharacterCount(const char* input, idx_t n) {
  idx_t count = 0;
  VisitUtf8Leads(input, n, [&](idx_t, uint64_t leads) {
    count += std::popcount(leads);
    return false;
  });
  return count;
}

inline idx_t Utf8CharacterStart(const char* input, idx_t n, idx_t character) {
  idx_t start = n;
  VisitUtf8Leads(input, n, [&](idx_t at, uint64_t leads) {
    const idx_t count = std::popcount(leads);
    if (character >= count) {
      character -= count;
      return false;
    }
    for (; character != 0; character--) {
      leads &= leads - 1;
    }
    start = at + std::countr_zero(leads);
    return true;
  });
  return start;
}

inline idx_t Utf8CharacterOffset(const char* data, idx_t size, idx_t chars) {
  const auto ascii = irs::utf8_utils::AsciiPrefix(data, std::min(size, chars));
  return ascii == chars ? chars
                        : ascii + Utf8CharacterStart(data + ascii, size - ascii,
                                                     chars - ascii);
}

inline std::pair<idx_t, idx_t> Utf8PrefixCount(const idx_t len,
                                               const char* data,
                                               const idx_t size) {
  if (size <= len) {
    return std::pair<idx_t, idx_t>(size, Utf8CharacterCount(data, size));
  }
  auto nbytes = Utf8CharacterOffset(data, size, len);
  return std::pair<idx_t, idx_t>(
    nbytes, nbytes == size ? Utf8CharacterCount(data, size) : len);
}

inline std::string_view SubstringCodePoints(std::string_view input, idx_t skip,
                                            idx_t take) {
  if (irs::utf8_utils::IsAscii(input.data(),
                               std::min<idx_t>(input.size(), skip + take))) {
    return input.substr(std::min<idx_t>(skip, input.size()), take);
  }
  if (skip != 0) {
    input.remove_prefix(Utf8CharacterStart(input.data(), input.size(), skip));
  }
  return input.substr(0, Utf8CharacterStart(input.data(), input.size(), take));
}

template<typename TA, typename TR>
inline TR Length(const TA& input) {
  if (input.IsInlined()) {
    const auto text = std::bit_cast<irs::simd::U8x16>(input);
    return UnsafeNumericCast<TR>(
      input.GetSize() -
      irs::simd::CountTrue((text & uint8_t(0xC0)) == uint8_t(0x80)));
  }
  return UnsafeNumericCast<TR>(
    Utf8CharacterCount(input.GetData(), input.GetSize()));
}

}  // namespace duckdb
