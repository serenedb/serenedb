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

#include "iresearch/types/bignum.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <utility>

#include "iresearch/types/text/parse.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace duckdb::bignum {
namespace {

namespace limbs = irs::limbs;

constexpr size_t kMaxDigits = 20'201'779;

[[noreturn]] IRS_NO_INLINE void ThrowTooLong(size_t bytes, uint64_t sign) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
    ERR_MSG(sign != 0 ? "Underflow" : "Overflow",
            " in Bignum Operation. A Bignum can hold max ", kMaxBytes,
            " data bytes. Current bignum has ", bytes, " bytes."));
}

size_t SignificantBytes(uint64_t limb) {
  return (static_cast<size_t>(std::bit_width(limb)) + 7) / 8;
}

IRS_FORCE_INLINE uint64_t LimbAt(const char* end, size_t i) {
  return absl::big_endian::Load64(end - 8 * (i + 1));
}

IRS_FORCE_INLINE void PutLimb(char* end, size_t i, uint64_t limb) {
  absl::big_endian::Store64(end - 8 * (i + 1), limb);
}

class Stored {
 public:
  explicit Stored(const bignum_t& value)
    : _begin{value.data.GetData() + kHeaderBytes},
      _bytes{value.data.GetSize() - kHeaderBytes},
      _sign{SignOf(value)} {}

  size_t Bytes() const { return _bytes; }
  size_t Size() const { return (_bytes + 7) / 8; }
  uint64_t Sign() const { return _sign; }

  IRS_FORCE_INLINE uint64_t Limb(size_t i) const {
    return LimbAt(_begin + _bytes, i);
  }

  uint64_t Head() const { return absl::big_endian::Load64(_begin) ^ _sign; }

  uint64_t Top() const {
    const auto bytes = _bytes - 8 * (Size() - 1);
    return Head() >> (64 - 8 * bytes) ^ _sign;
  }

  void CopyFrom(size_t first_limb, char* end) const {
    const auto last = Size() - 1;
    for (auto i = first_limb; i != last; ++i) {
      PutLimb(end, i, Limb(i));
    }
    PutLimb(end, last, Top());
    PutLimb(end, last + 1, _sign);
  }

  void Load(uint64_t* out, uint64_t flip) const {
    const auto stored = *this;
    const auto last = stored.Size() - 1;
    for (size_t i = 0; i != last; ++i) {
      out[i] = stored.Limb(i) ^ flip;
    }
    out[last] = stored.Top() ^ flip;
  }

 private:
  const char* _begin;
  size_t _bytes;
  uint64_t _sign;
};

void ExtendCarry(uint64_t* out, size_t i, size_t size, uint64_t sign,
                 unsigned long long& carry) {
  for (; i != size && carry != (sign & 1); ++i) {
    out[i] = __builtin_addcll(out[i], sign, carry, &carry);
  }
}

template<typename Limbs>
IRS_FORCE_INLINE bignum_t EncodeLong(ArenaAllocator& arena, size_t last,
                                     uint64_t sign, Limbs&& stored, char* end) {
  const auto top = stored(last) ^ sign;
  SDB_ASSERT(last > 1 && top != 0);
  const auto missing = static_cast<size_t>(std::countl_zero(top)) / 8;
  const auto bytes = 8 * (last + 1) - missing;
  if (bytes > kMaxBytes) [[unlikely]] {
    ThrowTooLong(bytes, sign);
  }
  if (!end) {
    end = char_ptr_cast(arena.Allocate(kHeaderBytes + bytes)) + kHeaderBytes +
          bytes;
    for (size_t i = 0; i != last; ++i) {
      PutLimb(end, i, stored(i));
    }
  }
  const auto next = stored(last - 1) ^ sign;
  const auto payload = top << (8 * missing) | next >> 1 >> (63 - 8 * missing);
  return FromHead(end - bytes - kHeaderBytes, static_cast<uint32_t>(bytes),
                  sign, payload ^ sign);
}

template<typename Limbs>
bignum_t Encode(ArenaAllocator& arena, size_t size, uint64_t sign,
                Limbs&& stored, char* end = nullptr) {
  while (size > 2 && stored(size - 1) == sign) {
    --size;
  }
  if (size > 2) {
    return EncodeLong(arena, size - 1, sign, stored, end);
  }
  const uhugeint_t magnitude{size == 2 ? stored(1) ^ sign : 0,
                             stored(0) ^ sign};
  return FromSmall(arena, {magnitude, magnitude ? sign : 0});
}

std::optional<uint64_t> SmallQuotient(const Stored& number,
                                      const Stored& divisor) {
  SDB_ASSERT(number.Bytes() >= divisor.Bytes());
  constexpr double kMargin = 0x1p-10;
  const auto extra = number.Bytes() - divisor.Bytes();
  if (extra > 4 || divisor.Bytes() < sizeof(uint64_t)) {
    return std::nullopt;
  }
  const auto ratio = static_cast<double>(number.Head()) /
                     static_cast<double>(divisor.Head()) *
                     static_cast<double>(uint64_t{1} << (8 * extra));
  const auto quotient = static_cast<uint64_t>(ratio);
  const auto fraction = ratio - static_cast<double>(quotient);
  if (fraction < kMargin || fraction > 1 - kMargin) [[unlikely]] {
    return std::nullopt;
  }
  return quotient;
}

std::span<const uint64_t> LimbsOf(const Sum& sum) {
  if (sum.size == 0) {
    return sum.small;
  }
  return {sum.limbs, sum.size};
}

uint64_t* DataOf(Sum& sum) {
  return sum.size == 0 ? sum.small.data() : sum.limbs;
}

void Reserve(ArenaAllocator& arena, Sum& sum, size_t size) {
  if (sum.size >= size) {
    return;
  }
  const auto old = LimbsOf(sum);
  const auto grown = std::max(size, old.size() + old.size() / 4);
  auto* const to = reinterpret_cast<uint64_t*>(
    arena.AllocateAligned(grown * sizeof(uint64_t)));
  std::fill(absl::c_copy(old, to), to + grown, SignOfTop(old.back()));
  sum.limbs = to;
  sum.size = static_cast<uint32_t>(grown);
}

uint64_t ReadPart(const char* digits, size_t count) {
  uint64_t part = 0;
  const auto* const end = digits + count;
  for (auto head = count % 8; head != 0; --head) {
    part = part * 10 + static_cast<uint64_t>(*digits++ - '0');
  }
  for (; digits != end; digits += 8) {
    part =
      part * 100'000'000 + EightDigits(absl::little_endian::Load64(digits));
  }
  return part;
}

size_t LeadingDigits(std::string_view text) {
  size_t count = 0;
  while (count + 8 <= text.size() &&
         DigitsAreValid(absl::little_endian::Load64(text.data() + count))) {
    count += 8;
  }
  while (count != text.size() && absl::ascii_isdigit(text[count])) {
    ++count;
  }
  return count;
}

std::string_view WithoutLeadingZeros(std::string_view digits) {
  return digits.substr(std::min(digits.find_first_not_of('0'), digits.size()));
}

struct ScaledDigits {
  std::string digits;
  int64_t integral = 0;
  bool is_negative = false;
};

struct ScaledDigitsScan {
  template<typename S, bool IsNegative>
  static bool HandleDigit(S& state, uint8_t digit) {
    ++state.integral;
    return HandleDecimal<S, IsNegative>(state, digit);
  }

  template<typename S, bool IsNegative>
  static bool HandleDecimal(S& state, uint8_t digit) {
    state.is_negative = IsNegative;
    state.digits.push_back(static_cast<char>('0' + digit));
    return true;
  }

  template<typename S, bool IsNegative>
  static bool HandleExponent(S& state, int16_t exponent) {
    state.integral += exponent;
    return true;
  }

  template<typename S, bool IsNegative>
  static bool Finalize(S&) {
    return true;
  }
};

}  // namespace

bool IsValid(const bignum_t& value) {
  const auto size = value.data.GetSize();
  if (size <= kHeaderBytes || size > kHeaderBytes + kMaxBytes) {
    return false;
  }
  const auto sign = SignOf(value);
  const auto prefix = value.data.GetPrefixIntegerComparable();
  const auto first = static_cast<uint8_t>(prefix ^ sign);
  const auto bytes = static_cast<uint32_t>(size) - kHeaderBytes;
  return ((prefix ^ static_cast<uint32_t>(sign)) >> 8) == (kPositive | bytes) &&
         (first != 0 || (bytes == 1 && sign == 0));
}

bignum_t FromLimbs(ArenaAllocator& arena, std::span<const uint64_t> magnitude,
                   uint64_t sign) {
  return Encode(arena, magnitude.size(), sign,
                [&](size_t i) IRS_FORCE_INLINE { return magnitude[i] ^ sign; });
}

bignum_t NegateLong(ArenaAllocator& arena, const bignum_t& value) {
  const auto* const data = value.data.GetPointer();
  const auto size = value.data.GetSize();
  auto* const out = char_ptr_cast(arena.Allocate(size));
  const auto negate_at = [&](size_t i) IRS_FORCE_INLINE {
    absl::little_endian::Store64(out + i,
                                 ~absl::little_endian::Load64(data + i));
  };
  const auto last = size - 8;
  for (size_t i = 0; i < last; i += 8) {
    negate_at(i);
  }
  negate_at(last);
  const auto [head, _] = std::bit_cast<std::array<uint64_t, 2>>(value.data);
  return FromWords(head ^ ~uint64_t{0} << 32, reinterpret_cast<uintptr_t>(out));
}

double LongMagnitude(const bignum_t& value) {
  using Limits = std::numeric_limits<double>;
  const auto payload = value.data.AsView().substr(kHeaderBytes);
  if (payload.size() > Limits::max_exponent / 8) {
    return Limits::infinity();
  }
  const auto sign = SignOf(value);
  const auto rest = payload.substr(sizeof(uint64_t));
  const bool is_inexact = absl::c_any_of(
    rest, [&](char byte) { return byte != static_cast<char>(sign); });
  const auto bits =
    (absl::big_endian::Load64(payload.data()) ^ sign) | uint64_t{is_inexact};
  const auto exponent = Limits::max_exponent - 1 + 8 * rest.size();
  return static_cast<double>(bits) *
         std::bit_cast<double>(uint64_t{exponent} << (Limits::digits - 1));
}

bool FromLongFloating(ArenaAllocator& arena, double value, bignum_t& result) {
  if (!std::isfinite(value)) {
    return false;
  }
  constexpr int kMantissaBits = 52;
  constexpr int kBias = 1023;
  const auto bits = std::bit_cast<uint64_t>(std::abs(value));
  const auto exponent =
    static_cast<int>(bits >> kMantissaBits) - kBias - kMantissaBits;
  const auto mantissa = (bits & ((uint64_t{1} << kMantissaBits) - 1)) |
                        uint64_t{1} << kMantissaBits;
  std::array<uint64_t, 17> magnitude{};
  const auto word = static_cast<size_t>(exponent / 64);
  const auto shift = exponent % 64;
  magnitude[word] = mantissa << shift;
  magnitude[word + 1] = mantissa >> 1 >> (63 - shift);
  result = FromLimbs(arena, std::span{magnitude}.first(word + 2),
                     value < 0 ? ~uint64_t{0} : 0);
  return true;
}

char* Text::WriteLong(const bignum_t& value, char* out) {
  const Stored stored{value};
  const auto size = stored.Size();
  auto* const number = irs::RoomFor(_limbs, size);
  stored.Load(number, stored.Sign());
  auto* const parts = irs::RoomFor(_parts, limbs::DecimalParts(size));
  const auto count = _converter.Split(parts, {number, size});
  static_assert(NumberText::PART_DIGITS == limbs::kDecimalDigits);
  *out = '-';
  return NumberText::WriteParts({parts, count}, out + (stored.Sign() & 1));
}

TextFailure Text::Read(const string_t& text, ArenaAllocator& arena,
                       bignum_t& result) {
  int64_t value;
  if (FastInteger(text.GetData(), text.GetSize(), TextParse::Limit(text),
                  value)) [[likely]] {
    result = FromSmall(ToSmall(value));
    return TextFailure::NONE;
  }
  return ReadLong(text.AsView(), arena, result);
}

TextFailure Text::ReadLong(std::string_view text, ArenaAllocator& arena,
                           bignum_t& result) {
  auto number = text;
  const bool is_negative = absl::ConsumePrefix(&number, "-");
  if (!is_negative) {
    absl::ConsumePrefix(&number, "+");
  }
  const auto digits = WithoutLeadingZeros(number);
  const auto integral = LeadingDigits(digits);
  if (integral == digits.size()) {
    if (!number.empty()) {
      return ReadDigits(digits, false, is_negative, arena, result);
    }
  } else if (digits[integral] == '.' && number.size() > 1) {
    const auto fraction = digits.substr(integral + 1);
    if (LeadingDigits(fraction) == fraction.size()) {
      const bool round_up = !fraction.empty() && fraction.front() >= '5';
      return ReadDigits(digits.substr(0, integral), round_up, is_negative,
                        arena, result);
    }
  }
  ScaledDigits scaled;
  if (!TextParse::ScanNumberText<ScaledDigitsScan>(text.data(), text.size(),
                                                   '.', true, scaled)) {
    return TextFailure::SYNTAX;
  }
  const auto kept = static_cast<size_t>(std::max<int64_t>(scaled.integral, 0));
  const bool round_up = scaled.integral >= 0 && kept < scaled.digits.size() &&
                        scaled.digits[kept] >= '5';
  scaled.digits.resize(kept, '0');
  return ReadDigits(WithoutLeadingZeros(scaled.digits), round_up,
                    scaled.is_negative, arena, result);
}

TextFailure Text::ReadDigits(std::string_view digits, bool round_up,
                             bool is_negative, ArenaAllocator& arena,
                             bignum_t& result) {
  constexpr auto kPartDigits = limbs::kDecimalDigits;
  const auto sign = uint64_t{0} - is_negative;
  if (digits.size() <= 2 * kPartDigits) {
    const auto low = std::min(digits.size(), kPartDigits);
    const auto high = digits.size() - low;
    const auto magnitude = uhugeint_t::FromUint128(
      absl::uint128{ReadPart(digits.data(), high)} * limbs::kDecimalBase +
      ReadPart(digits.data() + high, low) + round_up);
    result = FromSmall(arena, {magnitude, magnitude ? sign : 0});
    return TextFailure::NONE;
  }
  if (digits.size() > kMaxDigits) {
    return TextFailure::RANGE;
  }
  const auto count = irs::math::DivCeil64(digits.size(), kPartDigits);
  auto* const parts = irs::RoomFor(_parts, count + 1);
  const auto* at = digits.data() + digits.size();
  for (size_t i = 0; i != count - 1; ++i) {
    at -= kPartDigits;
    parts[i] = ReadPart(at, kPartDigits);
  }
  parts[count - 1] =
    ReadPart(digits.data(), static_cast<size_t>(at - digits.data()));
  parts[count] = 0;
  if (round_up) {
    auto* part = parts;
    while (++*part == limbs::kDecimalBase) {
      *part++ = 0;
    }
  }
  auto* const number = irs::RoomFor(_limbs, count + 1);
  const auto size =
    _converter.Join(number, {parts, count + (parts[count] != 0)});
  if (8 * (size - 1) + SignificantBytes(number[size - 1]) > kMaxBytes) {
    return TextFailure::RANGE;
  }
  result = FromLimbs(arena, {number, size}, sign);
  return TextFailure::NONE;
}

std::string ToString(const bignum_t& value) {
  std::string text;
  text.resize_and_overwrite(Text::Bound(value), [&](char* out, size_t) {
    return static_cast<size_t>(Text{nullptr}.Write(value, out) - out);
  });
  return text;
}

bignum_t Arithmetic::Add(const bignum_t& left, const bignum_t& right,
                         bool is_subtract) {
  if (left.data.GetSize() < right.data.GetSize()) {
    return is_subtract ? Add(Negate(_arena, right), left, false)
                       : Add(right, left, false);
  }
  const Stored longer{left};
  const Stored shorter{right};
  const auto size = longer.Size() + 1;
  const auto last = shorter.Size() - 1;
  const auto sign = shorter.Sign();
  _budget.Spend(size);
  const auto room = kHeaderBytes + 8 * size;
  auto* const end = char_ptr_cast(_arena.Allocate(room)) + room;
  longer.CopyFrom(last, end);
  irs::Resolve(is_subtract, [&]<bool IsSubtract> {
    const auto add = [&](size_t i, uint64_t to, uint64_t limb,
                         unsigned long long& carry) IRS_FORCE_INLINE {
      if constexpr (IsSubtract) {
        PutLimb(end, i, __builtin_subcll(to, limb, carry, &carry));
      } else {
        PutLimb(end, i, __builtin_addcll(to, limb, carry, &carry));
      }
    };
    unsigned long long carry = limbs::WithCarry(
      last, 0, [&](size_t i, unsigned long long& carry) IRS_FORCE_INLINE {
        add(i, longer.Limb(i), shorter.Limb(i), carry);
      });
    add(last, LimbAt(end, last), shorter.Top(), carry);
    add(last + 1, LimbAt(end, last + 1), sign, carry);
    for (auto i = last + 2; i != size && carry != (sign & 1); ++i) {
      add(i, LimbAt(end, i), sign, carry);
    }
    add(0, LimbAt(end, 0), 0, carry);
    for (size_t i = 1; carry != 0; ++i) {
      add(i, LimbAt(end, i), 0, carry);
    }
  });
  const auto stored = [&](size_t i) IRS_FORCE_INLINE { return LimbAt(end, i); };
  return Encode(_arena, size, SignOfTop(stored(size - 1)), stored, end);
}

bignum_t Arithmetic::Multiply(const bignum_t& left, const bignum_t& right) {
  const Stored first{left};
  const Stored second{right};
  const auto sign = first.Sign() ^ second.Sign();
  const auto bytes = first.Bytes() + second.Bytes() - 1;
  if (bytes > kMaxBytes) [[unlikely]] {
    ThrowTooLong(bytes, sign);
  }
  const auto first_size = first.Size();
  const auto second_size = second.Size();
  const auto size = first_size + second_size;
  const auto room = limbs::MultiplyRoom(size);
  auto* const factors = irs::RoomFor(_room, 2 * size + room);
  first.Load(factors, first.Sign());
  second.Load(factors + first_size, second.Sign());
  auto* const product = factors + size;
  limbs::Multiply(product, {factors, first_size},
                  {factors + first_size, second_size}, {product + size, room},
                  _budget);
  return FromLimbs(_arena, {product, size}, sign);
}

bignum_t Arithmetic::Divide(const bignum_t& left, const bignum_t& right,
                            bool is_modulo) {
  SDB_ASSERT(!IsZero(right));
  const Stored number{left};
  const Stored by{right};
  const auto size = number.Size();
  if (number.Bytes() < by.Bytes()) {
    return is_modulo ? bignum_t{_arena.CopyString(left.data)}
                     : FromSmall({0, 0});
  }
  if (const auto quotient = SmallQuotient(number, by)) {
    if (!is_modulo) {
      return FromSmall(
        {*quotient, *quotient != 0 ? number.Sign() ^ by.Sign() : 0});
    }
    auto* const rest = irs::RoomFor(_room, size + by.Size());
    const std::span<uint64_t> multiplied{rest + size, by.Size()};
    number.Load(rest, number.Sign());
    by.Load(multiplied.data(), by.Sign());
    limbs::SubtractRow(rest, multiplied, *quotient);
    return FromLimbs(_arena, {rest, by.Size()}, number.Sign());
  }
  const auto& divisor = DivisorOf(right);
  const auto quotient_size = size - divisor.Size() + 1;
  const auto room = divisor.DivideRoom(size);
  auto* const magnitude =
    irs::RoomFor(_room, size + quotient_size + divisor.Size() + room);
  number.Load(magnitude, number.Sign());
  auto* const quotient = magnitude + size;
  auto* const remainder = quotient + quotient_size;
  divisor.Divide(quotient, is_modulo ? remainder : nullptr, {magnitude, size},
                 {remainder + divisor.Size(), room}, _budget);
  return is_modulo
           ? FromLimbs(_arena, {remainder, divisor.Size()}, number.Sign())
           : FromLimbs(_arena, {quotient, quotient_size},
                       number.Sign() ^ by.Sign());
}

const limbs::Divisor& Arithmetic::DivisorOf(const bignum_t& value) {
  const auto words = std::bit_cast<std::array<uint64_t, 2>>(value.data);
  if (!_divisor || words != _divided_by) {
    const Stored stored{value};
    const auto size = stored.Size();
    auto* const magnitude = irs::RoomFor(_divisor_limbs, 2 * size);
    stored.Load(magnitude, stored.Sign());
    _divisor.emplace(std::span<const uint64_t>{magnitude, size},
                     magnitude + size);
    _divided_by = words;
  }
  return *_divisor;
}

void AddLong(ArenaAllocator& arena, Sum& sum, const bignum_t& value) {
  const Stored stored{value};
  const auto last = stored.Size() - 1;
  const auto sign = stored.Sign();
  Reserve(arena, sum, last + 2);
  auto* const to = sum.limbs;
  unsigned long long carry = limbs::WithCarry(
    last, sign & 1, [&](size_t i, unsigned long long& carry) IRS_FORCE_INLINE {
      to[i] = __builtin_addcll(to[i], stored.Limb(i), carry, &carry);
    });
  to[last] = __builtin_addcll(to[last], stored.Top(), carry, &carry);
  to[last + 1] = __builtin_addcll(to[last + 1], sign, carry, &carry);
  ExtendCarry(to, last + 2, sum.size, sign, carry);
}

void AddRepeated(ArenaAllocator& arena, Sum& sum, const bignum_t& value,
                 uint64_t count) {
  SDB_ASSERT(std::in_range<int64_t>(count));
  const Stored stored{value};
  const auto last = stored.Size() - 1;
  const auto sign = stored.Sign();
  if (last > 1) {
    Reserve(arena, sum, last + 2);
  }
  sum.is_set = true;
  auto* const to = DataOf(sum);
  uint64_t high = 0;
  unsigned long long carry = sign & 1;
  const auto add = [&](size_t i, uint64_t limb) IRS_FORCE_INLINE {
    const auto product = absl::uint128{limb ^ sign} * count + high;
    high = absl::Uint128High64(product);
    to[i] = __builtin_addcll(to[i], absl::Uint128Low64(product) ^ sign, carry,
                             &carry);
  };
  for (size_t i = 0; i != last; ++i) {
    add(i, stored.Limb(i));
  }
  add(last, stored.Top());
  to[last + 1] = __builtin_addcll(to[last + 1], high ^ sign, carry, &carry);
  ExtendCarry(to, last + 2, LimbsOf(sum).size(), sign, carry);
}

void Merge(ArenaAllocator& arena, Sum& target, const Sum& source) {
  if (!source.is_set) {
    return;
  }
  target.is_set = true;
  const auto from = LimbsOf(source);
  if (source.size != 0) {
    Reserve(arena, target, from.size());
  }
  auto* const to = DataOf(target);
  unsigned long long carry = limbs::WithCarry(
    from.size(), 0, [&](size_t i, unsigned long long& carry) IRS_FORCE_INLINE {
      to[i] = __builtin_addcll(to[i], from[i], carry, &carry);
    });
  ExtendCarry(to, from.size(), LimbsOf(target).size(), SignOfTop(from.back()),
              carry);
}

bignum_t Total(ArenaAllocator& arena, const Sum& sum) {
  const auto number = LimbsOf(sum);
  const auto sign = SignOfTop(number.back());
  const auto borrowed =
    sign == 0
      ? 0
      : absl::c_find_if(number, [](uint64_t limb) { return limb != 0; }) -
          number.begin() + 1;
  return Encode(arena, number.size(), sign, [&](size_t i) IRS_FORCE_INLINE {
    return number[i] - (static_cast<ptrdiff_t>(i) < borrowed);
  });
}

}  // namespace duckdb::bignum
