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

#include "iresearch/spatial/util/math.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <span>
#include <string_view>

#include "iresearch/common/assert.hpp"
#include "iresearch/common/number_text.hpp"

namespace duckdb {
namespace {

// The digits of a positive number: 0.DIGITS * 10^point
class DecimalDigits {
 public:
  explicit DecimalDigits(std::string_view text) {
    bool is_fraction = false;
    for (size_t i = 0; i < text.size(); i++) {
      if (text[i] == '.') {
        is_fraction = true;
      } else if (text[i] == 'e') {
        int32_t exponent = 0;
        for (const auto digit : text.substr(i + 2)) {
          exponent = exponent * 10 + (digit - '0');
        }
        point += text[i + 1] == '-' ? -exponent : exponent;
        break;
      } else if (count == 0 && text[i] == '0') {
        point -= is_fraction;
      } else {
        digits[count++] = text[i];
        point += !is_fraction;
      }
    }
  }

  // Keeps this many digits; a number in the middle goes to the even digit
  void Round(int32_t keep) {
    if (keep < count) {
      const auto rest = keep < 0
                          ? std::span<char>{}
                          : std::span{digits}.subspan(keep, count - keep);
      count = std::max(keep, 0);
      if (IsRoundedUp(rest)) {
        Increment();
      }
    }
    while (count > 0 && digits[count - 1] == '0') {
      count--;
    }
  }

  int32_t Point() const { return point; }
  std::span<const char> Digits() const {
    return std::span{digits}.first(count);
  }

 private:
  bool IsRoundedUp(std::span<const char> rest) const {
    if (rest.empty() || rest.front() != '5') {
      return !rest.empty() && rest.front() > '5';
    }
    const auto is_middle =
      absl::c_all_of(rest.subspan(1), [](char digit) { return digit == '0'; });
    return !is_middle || (count > 0 && (digits[count - 1] - '0') % 2 == 1);
  }

  void Increment() {
    while (count > 0 && digits[count - 1] == '9') {
      count--;
    }
    if (count > 0) {
      digits[count - 1]++;
    } else {
      digits[count++] = '1';
      point++;
    }
  }

  char digits[NumberText::SLACK];
  int32_t count = 0;
  int32_t point = 0;
};

}  // namespace

void MathUtil::format_coord(double x, double y, std::vector<char>& buffer,
                            int32_t precision) {
  format_coord(x, buffer, precision);
  buffer.push_back(' ');
  format_coord(y, buffer, precision);
}

void MathUtil::format_coord(double d, std::vector<char>& buffer,
                            int32_t precision) {
  D_ASSERT(precision >= 0 && precision <= 15);
  constexpr double MAX_SMALL = 1e-8;
  constexpr double MIN_LARGE = 1e15;

  char text[NumberText::SLACK];
  auto* end = NumberText::WriteFloat<NumberText::Postgres>(d, text);
  if (!std::isfinite(d)) {
    buffer.insert(buffer.end(), text, end);
    return;
  }
  const auto is_negative = text[0] == '-';
  DecimalDigits number({text + is_negative, end});
  const auto magnitude = std::abs(d);
  const auto is_fixed = magnitude > MAX_SMALL && magnitude < MIN_LARGE;
  number.Round((is_fixed ? number.Point() : 1) + precision);

  const auto digits = number.Digits();
  if (digits.empty()) {
    buffer.push_back('0');
    return;
  }
  if (is_negative) {
    buffer.push_back('-');
  }
  const auto point = is_fixed ? number.Point() : 1;
  const auto count = static_cast<int32_t>(digits.size());
  const auto integers = std::clamp(point, 0, count);
  if (point <= 0) {
    buffer.push_back('0');
  }
  buffer.insert(buffer.end(), digits.begin(), digits.begin() + integers);
  buffer.insert(buffer.end(), std::max(point - count, 0), '0');
  if (integers < count) {
    buffer.push_back('.');
    buffer.insert(buffer.end(), std::max(-point, 0), '0');
    buffer.insert(buffer.end(), digits.begin() + integers, digits.end());
  }
  if (!is_fixed) {
    const auto exponent = number.Point() - 1;
    buffer.push_back('e');
    buffer.push_back(exponent < 0 ? '-' : '+');
    buffer.insert(buffer.end(), text,
                  NumberText::WriteUnsigned(
                    static_cast<uint64_t>(std::abs(exponent)), text));
  }
}

}  // namespace duckdb
