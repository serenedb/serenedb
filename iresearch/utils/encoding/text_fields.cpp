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

#include "iresearch/utils/encoding/text_fields.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/encoding/text_pages.hpp"

namespace irs::encoding {
namespace {

inline constexpr size_t kLongestShape = 255;
inline constexpr size_t kSampledTexts = 128;
inline constexpr size_t kScatter = 2654435761;
inline constexpr size_t kMostFields = 12;
inline constexpr size_t kLargestGap = 4;
inline constexpr size_t kWordChars = 8;
inline constexpr size_t kFrameStep = 32;
inline constexpr uint8_t kNoDigit = 0x80;

using Digits = std::array<uint8_t, 256>;

constexpr uint64_t Bytes(uint8_t byte) noexcept {
  return 0x0101010101010101 * uint64_t{byte};
}

constexpr uint64_t WhereSet(uint64_t ones) noexcept {
  return (ones << 8) - ones;
}

template<FieldKind K>
struct Digit;

template<>
struct Digit<FieldKind::Decimal> {
  static constexpr size_t kMost = 9;
  static constexpr size_t kNarrow = 9;

  static constexpr uint8_t Of(uint8_t c) noexcept {
    return c >= '0' && c <= '9' ? c - '0' : kNoDigit;
  }

  static constexpr uint64_t Next(uint64_t value, uint8_t digit) noexcept {
    return value * 10 + digit;
  }

  static IRS_FORCE_INLINE uint32_t Front(uint32_t value, size_t) noexcept {
    return value / 100'000'000;
  }

  static IRS_FORCE_INLINE uint32_t Back(uint32_t value) noexcept {
    return value % 100'000'000;
  }

  static IRS_FORCE_INLINE uint64_t FrontChars(uint32_t value) noexcept {
    return uint64_t{value} + '0';
  }

  static IRS_FORCE_INLINE uint64_t Chars(uint32_t value) noexcept {
    const uint32_t high = value / 10'000;
    return uint64_t{Four(value - high * 10'000)} << 32 | Four(high);
  }

 private:
  static IRS_FORCE_INLINE uint32_t Four(uint32_t value) noexcept {
    const uint32_t top = value * 10486 >> 20;
    const uint32_t twos = (value - 100 * top) << 16 | top;
    const uint32_t tens = twos * 103 >> 10 & 0x000F000F;
    return (tens | (twos - 10 * tens) << 8) + 0x30303030;
  }
};

template<uint8_t kLetter>
struct HexDigit {
  static constexpr size_t kMost = 16;
  static constexpr size_t kNarrow = 8;

  static constexpr uint8_t Of(uint8_t c) noexcept {
    return c >= '0' && c <= '9'               ? c - '0'
           : c >= kLetter && c <= kLetter + 5 ? c - kLetter + 10
                                              : kNoDigit;
  }

  static constexpr uint64_t Next(uint64_t value, uint8_t digit) noexcept {
    return value << 4 | digit;
  }

  static constexpr uint64_t Front(uint64_t value, size_t behind) noexcept {
    return value >> 4 * behind;
  }

  static constexpr uint64_t Back(uint64_t value) noexcept {
    return value & 0xFFFFFFFF;
  }

  static constexpr uint64_t FrontChars(uint64_t value) noexcept {
    return Chars(value);
  }

  static constexpr uint64_t Chars(uint64_t value) noexcept {
    uint64_t x = (value | value << 16) & 0x0000FFFF0000FFFF;
    x = (x | x << 8) & 0x00FF00FF00FF00FF;
    x = (x | x << 4) & 0x0F0F0F0F0F0F0F0F;
    const uint64_t letters = (x + Bytes(6)) >> 4 & Bytes(1);
    return std::byteswap(x + Bytes('0') +
                         (WhereSet(letters) & Bytes(kLetter - '0' - 10)));
  }
};

template<>
struct Digit<FieldKind::LowerHex> : HexDigit<'a'> {};

template<>
struct Digit<FieldKind::UpperHex> : HexDigit<'A'> {};

template<>
struct Digit<FieldKind::Base32> {
  static constexpr size_t kMost = 12;
  static constexpr size_t kNarrow = 6;
  static constexpr uint8_t kNumbers = 6;

  static constexpr uint8_t Of(uint8_t c) noexcept {
    return c >= '2' && c <= '7'   ? c - '2'
           : c >= 'a' && c <= 'z' ? c - 'a' + kNumbers
                                  : kNoDigit;
  }

  static constexpr uint64_t Next(uint64_t value, uint8_t digit) noexcept {
    return value << 5 | digit;
  }

  static constexpr uint64_t Front(uint64_t value, size_t behind) noexcept {
    return value >> 5 * behind;
  }

  static constexpr uint64_t Back(uint64_t value) noexcept {
    return value & 0xFFFFFFFFFF;
  }

  static constexpr uint64_t FrontChars(uint64_t value) noexcept {
    return Chars(value);
  }

  static constexpr uint64_t Chars(uint64_t value) noexcept {
    uint64_t x = (value & 0xFFFFF00000) << 12 | (value & 0x00000FFFFF);
    x = (x & 0x000FFC00000FFC00) << 6 | (x & 0x000003FF000003FF);
    x = (x & 0x03E003E003E003E0) << 3 | (x & 0x001F001F001F001F);
    const uint64_t letters = (x + Bytes(0x80 - kNumbers)) >> 7 & Bytes(1);
    return std::byteswap(x + Bytes('2') +
                         (WhereSet(letters) & Bytes('a' - kNumbers - '2')));
  }
};

template<typename F>
IRS_FORCE_INLINE decltype(auto) WithKind(FieldKind kind, F&& f) {
  switch (kind) {
    case FieldKind::Decimal:
      return f.template operator()<FieldKind::Decimal>();
    case FieldKind::LowerHex:
      return f.template operator()<FieldKind::LowerHex>();
    case FieldKind::UpperHex:
      return f.template operator()<FieldKind::UpperHex>();
    case FieldKind::Base32:
      return f.template operator()<FieldKind::Base32>();
  }
  SDB_UNREACHABLE();
}

template<FieldKind K>
inline constexpr Digits kDigits = [] {
  Digits digits{};
  for (size_t c = 0; c != digits.size(); ++c) {
    digits[c] = Digit<K>::Of(static_cast<uint8_t>(c));
  }
  return digits;
}();

constexpr unsigned BitOf(FieldKind kind) noexcept {
  return 1U << static_cast<unsigned>(kind);
}

inline constexpr auto kKindsOf = [] {
  std::array<uint8_t, 256> kinds{};
  for (size_t c = 0; c != kinds.size(); ++c) {
    const auto add = [&]<FieldKind K> {
      kinds[c] |= kDigits<K>[c] != kNoDigit ? BitOf(K) : 0;
    };
    add.template operator()<FieldKind::Decimal>();
    add.template operator()<FieldKind::LowerHex>();
    add.template operator()<FieldKind::UpperHex>();
    add.template operator()<FieldKind::Base32>();
  }
  return kinds;
}();

struct Places {
  explicit Places(std::string_view first)
    : text{first}, kinds(first.size(), 0xFF), varies(first.size()) {}

  void Add(std::string_view other) {
    for (size_t at = 0; at != text.size(); ++at) {
      kinds[at] &= kKindsOf[static_cast<uint8_t>(other[at])];
      varies[at] |= other[at] != text[at] ? 1 : 0;
    }
  }

  std::string_view text;
  std::vector<uint8_t> kinds;
  std::vector<uint8_t> varies;
};

size_t WidestOf(FieldKind kind) noexcept {
  return WithKind(kind, []<FieldKind K> { return Digit<K>::kMost; });
}

void AddField(size_t begin, size_t end, unsigned kinds, TextShape& shape) {
  const auto kind = static_cast<FieldKind>(std::countr_zero(kinds));
  const size_t most = WidestOf(kind);
  const size_t rest = (end - begin) % most;
  size_t width = kind == FieldKind::Decimal && rest != 0 ? rest : most;
  while (begin != end) {
    width = std::min(width, end - begin);
    shape.fields.push_back({
      .begin = static_cast<uint8_t>(begin),
      .width = static_cast<uint8_t>(width),
      .kind = kind,
    });
    begin += width;
    width = most;
  }
}

bool FindFields(const Places& places, TextShape& shape) {
  const size_t size = places.text.size();
  size_t done = 0;
  for (size_t at = 0; at != size;) {
    if (places.varies[at] == 0) {
      ++at;
      continue;
    }
    unsigned kinds = places.kinds[at];
    if (kinds == 0) {
      return false;
    }
    size_t begin = at;
    size_t end = at + 1;
    for (size_t next = end; next != size && next - end < kLargestGap &&
                            (kinds & places.kinds[next]) != 0;
         ++next) {
      kinds &= places.kinds[next];
      end = places.varies[next] != 0 ? next + 1 : end;
    }
    if ((kinds & BitOf(FieldKind::Decimal)) != 0) {
      while (begin != done && (places.kinds[begin - 1] &
                               BitOf(FieldKind::Decimal)) != 0) {
        --begin;
      }
    }
    AddField(begin, end, kinds, shape);
    at = done = end;
  }
  return !shape.fields.empty() && shape.fields.size() <= kMostFields;
}

template<FieldKind K>
bool Parse(const char* from, size_t width, uint64_t& value) noexcept {
  uint8_t all = 0;
  uint64_t number = 0;
  for (size_t i = 0; i != width; ++i) {
    const uint8_t digit = kDigits<K>[static_cast<uint8_t>(from[i])];
    all |= digit;
    number = Digit<K>::Next(number, digit);
  }
  value = number;
  return (all & kNoDigit) == 0;
}

IRS_FORCE_INLINE inline void PutWord(char* to, uint64_t chars) noexcept {
  std::memcpy(to, &chars, sizeof(chars));
}

template<FieldKind K, typename U>
void PutField(const U* values, size_t count, size_t width, size_t stride,
              char* out) noexcept {
  std::array<uint64_t, kPageTexts> words;
  if (width < kWordChars) {
    const auto unused = static_cast<unsigned>(8 * (kWordChars - width));
    const uint64_t kept = ~uint64_t{0} << (64 - unused);
    for (size_t i = 0; i != count; ++i) {
      words[i] = Digit<K>::Chars(values[i]) >> unused;
    }
    for (size_t i = 0; i != count; ++i) {
      auto* const to = out + i * stride;
      uint64_t chars;
      std::memcpy(&chars, to, sizeof(chars));
      PutWord(to, (chars & kept) | words[i]);
    }
    return;
  }
  const size_t behind = width - kWordChars;
  if (behind != 0) {
    for (size_t i = 0; i != count; ++i) {
      words[i] = Digit<K>::FrontChars(Digit<K>::Front(values[i], behind));
    }
    for (size_t i = 0; i != count; ++i) {
      PutWord(out + i * stride, words[i]);
    }
  }
  for (size_t i = 0; i != count; ++i) {
    words[i] = Digit<K>::Chars(Digit<K>::Back(values[i]));
  }
  for (size_t i = 0; i != count; ++i) {
    PutWord(out + i * stride + behind, words[i]);
  }
}

template<typename U>
void PutColumn(const TextField& field, const U* values, size_t count,
               size_t stride, char* out) noexcept {
  WithKind(field.kind, [&]<FieldKind K> {
    if constexpr (K != FieldKind::Decimal || sizeof(U) == sizeof(uint32_t)) {
      PutField<K>(values, count, field.width, stride, out + field.begin);
    } else {
      SDB_UNREACHABLE();
    }
  });
}

}  // namespace

bool TextField::Narrow() const noexcept {
  return width <=
         WithKind(kind, []<FieldKind K> { return Digit<K>::kNarrow; });
}

std::optional<TextShape> ShapeOf(std::span<const std::string_view> texts) {
  const size_t taken = std::min(texts.size(), kSampledTexts);
  const size_t stride = texts.size() / std::max<size_t>(taken, 1);
  const auto sampled = [&](size_t i) {
    return texts[i * stride + i * kScatter % stride];
  };
  std::array<uint16_t, kLongestShape + 1> sizes{};
  for (size_t i = 0; i != taken; ++i) {
    ++sizes[std::min(sampled(i).size(), kLongestShape)];
  }
  const auto usual = static_cast<size_t>(
    std::max_element(sizes.begin(), sizes.end()) - sizes.begin());
  if (usual == 0 || usual == kLongestShape ||
      size_t{sizes[usual]} * 4 < taken * 3) {
    return std::nullopt;
  }
  std::optional<Places> places;
  for (size_t i = 0; i != taken; ++i) {
    const auto text = sampled(i);
    if (text.size() == usual) {
      if (!places) {
        places.emplace(text);
      }
      places->Add(text);
    }
  }
  TextShape shape{.frame = std::string{places->text}, .fields = {}};
  if (!FindFields(*places, shape)) {
    return std::nullopt;
  }
  return shape;
}

bool ReadFields(const TextShape& shape, std::span<const std::string_view> texts,
                size_t most_others, FieldValues& values) {
  const size_t size = shape.frame.size();
  std::string care(size, '\xFF');
  for (const auto& field : shape.fields) {
    std::fill_n(care.begin() + field.begin, field.width, '\0');
  }
  values.others.clear();
  values.fields.resize(shape.fields.size());
  for (auto& field : values.fields) {
    field.assign(texts.size(), 0);
  }
  for (size_t i = 0; i != texts.size(); ++i) {
    const auto text = texts[i];
    bool fits = text.size() == size;
    if (fits) {
      uint8_t differs = 0;
      for (size_t at = 0; at != size; ++at) {
        differs |= (text[at] ^ shape.frame[at]) & care[at];
      }
      fits = differs == 0;
    }
    for (size_t f = 0; fits && f != shape.fields.size(); ++f) {
      const auto& field = shape.fields[f];
      fits = WithKind(field.kind, [&]<FieldKind K> {
        return Parse<K>(text.data() + field.begin, field.width,
                        values.fields[f][i]);
      });
    }
    if (!fits) {
      values.others.push_back(static_cast<uint32_t>(i));
      if (values.others.size() > most_others) {
        return false;
      }
    }
  }
  return true;
}

void WriteShape(const TextShape& shape, Buffer& out) {
  out.push_back(static_cast<byte_type>(shape.frame.size()));
  out.push_back(static_cast<byte_type>(shape.fields.size()));
  for (const auto& field : shape.fields) {
    out.push_back(field.begin);
    out.push_back(field.width);
    out.push_back(static_cast<byte_type>(field.kind));
  }
  auto* const frame = Grow(out, shape.frame.size());
  std::memcpy(frame, shape.frame.data(), shape.frame.size());
}

void FieldTexts::Open(PartCursor& in, size_t texts) {
  const size_t size = in.ReadByte();
  std::vector<TextField> found(in.ReadByte());
  size_t covered = 0;
  for (auto& field : found) {
    field.begin = in.ReadByte();
    field.width = in.ReadByte();
    field.kind = static_cast<FieldKind>(in.ReadByte());
    CheckPart(field.kind <= FieldKind::Base32 &&
              field.width <= WidestOf(field.kind) &&
              size_t{field.begin} + field.width <= size);
    covered += field.width;
  }
  _frame = in.ReadBytes(size);
  _framed = covered != size;
  for (const auto& field : found) {
    if (field.Narrow()) {
      _narrow.push_back(
        {field, NumberCursor<uint32_t>{OpenNumbers<uint32_t>(in, texts)}});
    } else {
      _wide.push_back(
        {field, NumberCursor<uint64_t>{OpenNumbers<uint64_t>(in, texts)}});
    }
  }
}

size_t FieldTexts::BeginningFor(size_t bytes) noexcept {
  size_t end = std::min(bytes, _frame.size());
  ForEachColumn([&](const auto& column) {
    const size_t begin = column.field.begin;
    const size_t behind = begin + column.field.width;
    end = begin < bytes && behind > end ? behind : end;
  });
  return end;
}

void FieldTexts::Read(size_t first, size_t count, size_t beginning,
                      char* out) {
  SDB_ASSERT(count <= kPageTexts);
  if (_framed) {
    for (size_t i = 0; i != count; ++i) {
      for (size_t at = 0; at < beginning; at += kFrameStep) {
        std::memcpy(out + i * beginning + at, _frame.data() + at, kFrameStep);
      }
    }
  }
  ForEachColumn([&](auto& column) {
    if (column.field.begin < beginning) {
      const auto* const from =
        column.values.Block(first / kBlockRows) + first % kBlockRows;
      PutColumn(column.field, from, count, beginning, out);
    }
  });
}

void FieldTexts::ReadOne(size_t text, char* out) {
  const size_t size = _frame.size();
  std::memcpy(out, _frame.data(), size);
  ForEachColumn([&](auto& column) {
    const auto value = column.values->At(text);
    PutColumn(column.field, &value, 1, size, out);
  });
}

void FieldTexts::Describe(std::string& out) {
  absl::StrAppend(&out, "fields", _narrow.size() + _wide.size());
  std::string_view before = "(";
  ForEachColumn([&](auto& column) {
    out += std::exchange(before, ", ");
    column.values->Describe(out);
  });
  out += ")";
}

}  // namespace irs::encoding
