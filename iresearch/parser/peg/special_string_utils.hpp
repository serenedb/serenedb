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

#include "iresearch/common/common.hpp"

namespace duckdb {

enum class SpecialStringCharacter {
  STANDARD = 0,
  NATIONAL_STRING,
  HEXADECIMAL_STRING,
  ESCAPE_STRING,
  BIT_STRING,
};

struct SpecialStringInfo {
  SpecialStringCharacter type;
  idx_t prefix_len;
};

inline SpecialStringInfo GetSpecialStringInfo(std::string_view text) {
  if (text.empty()) {
    return {SpecialStringCharacter::STANDARD, 0};
  }
  char c = text[0];
  if (c == '\'') {
    return {SpecialStringCharacter::STANDARD, 1};
  }

  // Check if second char is a quote to confirm it's a special string
  if (text.size() > 1 && text[1] == '\'') {
    switch (c) {
      case 'N':
      case 'n':
        return {SpecialStringCharacter::NATIONAL_STRING, 2};
      case 'X':
      case 'x':
        return {SpecialStringCharacter::HEXADECIMAL_STRING, 2};
      case 'B':
      case 'b':
        return {SpecialStringCharacter::BIT_STRING, 2};
      case 'E':
      case 'e':
        return {SpecialStringCharacter::ESCAPE_STRING, 2};
      default:
        return {SpecialStringCharacter::STANDARD, 1};
    }
  }
  return {SpecialStringCharacter::STANDARD, 1};
}

}  // namespace duckdb
