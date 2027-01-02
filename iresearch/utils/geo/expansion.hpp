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

#include <array>
#include <cmath>
#include <cstddef>
#include <span>

#include "iresearch/utils/geo/precise.hpp"

#pragma float_control(push)
#pragma clang fp contract(off)

namespace irs::geo {

template<size_t Capacity>
class Expansion {
 public:
  Expansion() = default;
  explicit Expansion(const Precise& value) noexcept {
    Append(value.low);
    Append(value.high);
  }

  std::span<const double> Terms() const noexcept {
    return std::span{_terms}.first(_size);
  }

  int Sign() const noexcept {
    return _size == 0 ? 0 : (_terms[_size - 1] > 0 ? 1 : -1);
  }

  void SetSum(std::span<const double> left,
              std::span<const double> right) noexcept {
    _size = 0;
    const auto count = left.size() + right.size();
    if (count == 0) {
      return;
    }
    size_t at = 0;
    size_t other = 0;
    const auto next = [&] {
      const bool takes_right =
        at == left.size() ||
        (other != right.size() && std::abs(right[other]) < std::abs(left[at]));
      return takes_right ? right[other++] : left[at++];
    };
    auto total = next();
    for (size_t step = 1; step != count; ++step) {
      const auto sum = Precise::Sum(total, next());
      Append(sum.low);
      total = sum.high;
    }
    Append(total);
  }

  void SetProduct(std::span<const double> terms, double factor) noexcept {
    _size = 0;
    if (terms.empty()) {
      return;
    }
    const auto product_of = [factor](double term) {
      const auto product = term * factor;
      return Precise{product, std::fma(term, factor, -product)};
    };
    auto total = product_of(terms[0]);
    Append(total.low);
    for (const auto term : terms.subspan(1)) {
      const auto product = product_of(term);
      const auto low = Precise::Sum(total.high, product.low);
      Append(low.low);
      total = Precise::Ordered(product.high, low.high);
      Append(total.low);
    }
    Append(total.high);
  }

  Expansion<2 * Capacity> Scaled(double factor) const noexcept {
    Expansion<2 * Capacity> result;
    result.SetProduct(Terms(), factor);
    return result;
  }

  Expansion operator-() const noexcept {
    Expansion result;
    for (const auto term : Terms()) {
      result.Append(-term);
    }
    return result;
  }

 private:
  void Append(double term) noexcept {
    _terms[_size] = term;
    _size += term != 0;
  }

  std::array<double, Capacity + 1> _terms;
  size_t _size = 0;
};

template<size_t Left, size_t Right>
Expansion<Left + Right> operator+(const Expansion<Left>& left,
                                  const Expansion<Right>& right) noexcept {
  Expansion<Left + Right> sum;
  sum.SetSum(left.Terms(), right.Terms());
  return sum;
}

template<size_t Left, size_t Right>
Expansion<Left + Right> operator-(const Expansion<Left>& left,
                                  const Expansion<Right>& right) noexcept {
  return left + -right;
}

template<size_t Left, size_t Right>
Expansion<2 * Left * Right> operator*(const Expansion<Left>& left,
                                      const Expansion<Right>& right) noexcept {
  std::array<Expansion<2 * Left * Right>, 2> sums;
  size_t last = 0;
  for (const auto term : right.Terms()) {
    sums[1 - last].SetSum(sums[last].Terms(), left.Scaled(term).Terms());
    last = 1 - last;
  }
  return sums[last];
}

}  // namespace irs::geo

#pragma float_control(pop)
