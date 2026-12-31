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

#include "iresearch/utils/icu/normalizer.hpp"

#include <absl/algorithm/container.h>
#include <absl/container/inlined_vector.h>
#include <absl/strings/ascii.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <span>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/icu/data.hpp"
#include "iresearch/utils/icu/segment/block_masks.hpp"
#include "iresearch/utils/icu/segment/case.hpp"
#include "iresearch/utils/icu/text_tables.hpp"
#include "iresearch/utils/icu/utf8_character_utils.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/memory/tracked.hpp"

namespace duckdb::text {

namespace classify = irs::analysis::classify;

constexpr std::array<classify::NibbleClasses, STRIP_MODE + 1>
  UNSAFE_LEAD_CLASSES = [] {
    static_assert(std::size(normalization_unsafe_leads) == STRIP_MODE + 1);
    std::array<classify::NibbleClasses, STRIP_MODE + 1> result;
    for (size_t mode = 0; mode < result.size(); mode++) {
      result[mode] =
        classify::NibbleClasses::FromBits(normalization_unsafe_leads[mode]);
    }
    return result;
  }();
static_assert(absl::c_all_of(UNSAFE_LEAD_CLASSES,
                             [](const classify::NibbleClasses& leads) {
                               return leads.Blockable();
                             }));

namespace {

constexpr uint32_t HANGUL_S_BASE = Normalizer::FIRST_HANGUL_SYLLABLE;
constexpr uint32_t HANGUL_L_BASE = 0x1100;
constexpr uint32_t HANGUL_V_BASE = 0x1161;
constexpr uint32_t HANGUL_T_BASE = 0x11A7;
constexpr uint32_t HANGUL_L_COUNT = 19;
constexpr uint32_t HANGUL_V_COUNT = 21;
constexpr uint32_t HANGUL_T_COUNT = 28;
constexpr uint32_t HANGUL_N_COUNT = HANGUL_V_COUNT * HANGUL_T_COUNT;
static_assert(HANGUL_S_BASE + HANGUL_L_COUNT * HANGUL_N_COUNT ==
              Normalizer::LAST_HANGUL_SYLLABLE + 1);

constexpr uint32_t HAS_CANONICAL = 1;
constexpr uint32_t HAS_COMPATIBILITY = 2;
constexpr uint32_t HAS_CASEFOLD = 4;
constexpr uint32_t PASSES_SHIFT = 16;

constexpr uint32_t NORMALIZATION_ARRAY_COUNT = 7;

struct NormalizationEntry {
  uint32_t canonical;
  uint32_t compatibility;
  uint32_t casefold;
  uint32_t ccc_and_flags;
};

struct NormalizationData {
  const NormalizationEntry* entries;
  const uint32_t* chars;
  const uint32_t* composition_first;
  const uint32_t* composition_second;
  const uint32_t* composition_result;
  uint32_t composition_count;
  CodePointTable table;

  const NormalizationEntry& Get(uint32_t c) const {
    return entries[table.Get(c)];
  }
};

template<size_t N>
constexpr bool HasBit(const uint64_t (&bits)[N], uint32_t c) {
  return (bits[c / 64] >> (c % 64)) & 1;
}

bool IsComposing(NormalizationForm form) {
  return form == NormalizationForm::NFC || form == NormalizationForm::NFKC ||
         form == NormalizationForm::NFKC_CF;
}

bool IsMark(uint32_t c) {
  return irs::utf8_utils::CharPrimaryCategory(c) == 'M';
}

const NormalizationData& GetData() {
  static const NormalizationData data = [] {
    TextUnitReader reader(LoadUnit(text_units[text_normalization_unit]),
                          NORMALIZATION_ARRAY_COUNT);
    NormalizationData result{};
    result.entries =
      reinterpret_cast<const NormalizationEntry*>(reader.Read<uint32_t>());
    result.chars = reader.Read<uint32_t>();
    result.composition_first = reader.Read<uint32_t>(result.composition_count);
    result.composition_second = reader.Read<uint32_t>();
    result.composition_result = reader.Read<uint32_t>();
    result.table.stage1 = reader.Read<uint16_t>();
    result.table.stage2 = reader.Read<uint16_t>();
    return result;
  }();
  return data;
}

template<bool STRIP, typename Buffer>
void AppendMapping(const NormalizationData& data, uint32_t mapping,
                   Buffer& output) {
  auto offset = mapping & 0xFFFFFF;
  auto length = mapping >> 24;
  if (length == 1) {
    auto c = data.chars[offset];
    if (!STRIP || !IsMark(c)) {
      output.push_back(c);
    }
    return;
  }
  if constexpr (STRIP) {
    for (auto c : std::span{data.chars + offset, length}) {
      if (!IsMark(c)) {
        output.push_back(c);
      }
    }
  } else {
    output.insert(output.end(), data.chars + offset,
                  data.chars + offset + length);
  }
}

bool PassesThrough(const NormalizationData& data, size_t mode, uint32_t c) {
  if (c < 0x10000) {
    return HasBit(normalization_bmp_passes[mode], c);
  }
  return c > 0x10FFFF ||
         ((data.Get(c).ccc_and_flags >> (PASSES_SHIFT + mode)) & 1);
}

uint32_t PassThroughValue(NormalizationForm form, uint32_t c) {
  return form == NormalizationForm::NFKC_CF && c >= 'A' && c <= 'Z'
           ? c + ('a' - 'A')
           : c;
}

template<typename Buffer>
void AppendJamo(uint32_t syllable, Buffer& output) {
  const auto index = syllable - HANGUL_S_BASE;
  output.push_back(HANGUL_L_BASE + index / HANGUL_N_COUNT);
  output.push_back(HANGUL_V_BASE + (index % HANGUL_N_COUNT) / HANGUL_T_COUNT);
  if (index % HANGUL_T_COUNT != 0) {
    output.push_back(HANGUL_T_BASE + index % HANGUL_T_COUNT);
  }
}

template<bool STRIP, typename Buffer>
void Decompose(const NormalizationData& data, NormalizationForm form,
               const uint32_t* input, size_t size, Buffer& output) {
  for (size_t i = 0; i < size; i++) {
    auto c = input[i];
    if (c < 0x80) {
      output.push_back(PassThroughValue(form, c));
      continue;
    }
    if (Normalizer::IsHangulSyllable(c)) {
      AppendJamo(c, output);
      continue;
    }
    if (c > 0x10FFFF) {
      output.push_back(c);
      continue;
    }
    if (STRIP && IsMark(c)) {
      continue;
    }
    auto& entry = data.Get(c);
    auto flags = entry.ccc_and_flags >> 8;
    switch (form) {
      case NormalizationForm::NFC:
      case NormalizationForm::NFD:
        if (flags & HAS_CANONICAL) {
          AppendMapping<STRIP>(data, entry.canonical, output);
          continue;
        }
        break;
      case NormalizationForm::NFKC:
      case NormalizationForm::NFKD:
        if (flags & HAS_COMPATIBILITY) {
          AppendMapping<STRIP>(data, entry.compatibility, output);
          continue;
        }
        break;
      case NormalizationForm::NFKC_CF:
        if (flags & HAS_CASEFOLD) {
          AppendMapping<STRIP>(data, entry.casefold, output);
          continue;
        }
        if (flags & HAS_CANONICAL) {
          AppendMapping<STRIP>(data, entry.canonical, output);
          continue;
        }
        break;
    }
    output.push_back(c);
  }
}

uint8_t GetCombiningClass(const NormalizationData& data, uint32_t c) {
  if (c < 0x300 || c > 0x10FFFF) {
    return 0;
  }
  return static_cast<uint8_t>(data.Get(c).ccc_and_flags & 0xFF);
}

template<typename Buffer>
void CanonicalOrder(const NormalizationData& data, Buffer& text, size_t begin) {
  for (size_t i = begin + 1; i < text.size(); i++) {
    auto current = GetCombiningClass(data, text[i]);
    if (current == 0) {
      continue;
    }
    for (size_t j = i; j > begin; j--) {
      auto previous = GetCombiningClass(data, text[j - 1]);
      if (previous == 0 || previous <= current) {
        break;
      }
      std::swap(text[j - 1], text[j]);
    }
  }
}

uint32_t ComposePair(const NormalizationData& data, uint32_t first,
                     uint32_t second) {
  if (first >= HANGUL_L_BASE && first < HANGUL_L_BASE + HANGUL_L_COUNT &&
      second >= HANGUL_V_BASE && second < HANGUL_V_BASE + HANGUL_V_COUNT) {
    return HANGUL_S_BASE + ((first - HANGUL_L_BASE) * HANGUL_V_COUNT +
                            (second - HANGUL_V_BASE)) *
                             HANGUL_T_COUNT;
  }
  if (Normalizer::IsHangulSyllable(first) &&
      (first - HANGUL_S_BASE) % HANGUL_T_COUNT == 0 && second > HANGUL_T_BASE &&
      second < HANGUL_T_BASE + HANGUL_T_COUNT) {
    return first + (second - HANGUL_T_BASE);
  }
  uint32_t lower = 0;
  uint32_t upper = data.composition_count;
  while (lower < upper) {
    auto middle = (lower + upper) / 2;
    auto f = data.composition_first[middle];
    auto s = data.composition_second[middle];
    if (first < f || (first == f && second < s)) {
      upper = middle;
    } else if (first > f || second > s) {
      lower = middle + 1;
    } else {
      return data.composition_result[middle];
    }
  }
  return 0;
}

template<typename Buffer>
void Compose(const NormalizationData& data, Buffer& text, size_t begin) {
  if (begin == text.size()) {
    return;
  }
  size_t starter_position = begin;
  uint32_t starter = text[begin];
  uint32_t last_class = GetCombiningClass(data, starter);
  if (last_class != 0) {
    last_class = 256;
  }
  size_t composed_position = begin + 1;
  for (size_t i = begin + 1; i < text.size(); i++) {
    auto c = text[i];
    uint32_t c_class = GetCombiningClass(data, c);
    const bool second =
      c >= 0x10000 || HasBit(normalization_composition_seconds, c);
    auto composite = c >= normalization_composition_min_second && second
                       ? ComposePair(data, starter, c)
                       : 0;
    if (composite != 0 && (last_class < c_class || last_class == 0)) {
      text[starter_position] = composite;
      starter = composite;
      continue;
    }
    if (c_class == 0) {
      starter_position = composed_position;
      starter = c;
    }
    last_class = c_class;
    text[composed_position++] = c;
  }
  text.resize(composed_position);
}

template<bool STRIP, typename Buffer>
void AppendSegment(const NormalizationData& data, NormalizationForm form,
                   const uint32_t* input, size_t size, Buffer& output) {
  auto begin = output.size();
  Decompose<STRIP>(data, form, input, size, output);
  CanonicalOrder(data, output, begin);
  if (IsComposing(form)) {
    Compose(data, output, begin);
  }
}

constexpr uint8_t FIRST_LEAD = 0xC0;
static_assert(absl::c_all_of(normalization_unsafe_leads,
                             [](const uint64_t (&bits)[4]) {
                               return bits[0] == 0 && bits[1] == 0 &&
                                      bits[2] == 0 && (bits[3] & 0b11) == 0 &&
                                      (bits[3] >> (0xF5 - FIRST_LEAD)) == 0;
                             }));

IRS_FORCE_INLINE inline size_t SkipPassing(classify::ByteFinder<true>& finder,
                                           size_t mode, const uint8_t* bytes,
                                           size_t size, size_t position) {
  using irs::utf8_utils::IsContinuation;
  const auto unsafe_leads = normalization_unsafe_leads[mode][FIRST_LEAD / 64];
  while ((position = finder.Next(position)) < size) {
    auto lead = bytes[position];
    for (;;) {
      const auto remaining = size - position;
      if (lead < 0xE0) {
        if (remaining < 2 || !IsContinuation(bytes[position + 1]) ||
            !HasBit(normalization_bmp_passes[mode],
                    (lead & 0x1Fu) << 6 | (bytes[position + 1] & 0x3Fu))) {
          return position;
        }
        position += 2;
      } else if (lead < 0xF0) {
        if (remaining < 3 || !IsContinuation(bytes[position + 1]) ||
            !IsContinuation(bytes[position + 2]) ||
            !HasBit(normalization_bmp_passes[mode],
                    (lead & 0x0Fu) << 12 | (bytes[position + 1] & 0x3Fu) << 6 |
                      (bytes[position + 2] & 0x3Fu))) {
          return position;
        }
        position += 3;
      } else {
        if (remaining < 4 || !IsContinuation(bytes[position + 1]) ||
            !IsContinuation(bytes[position + 2]) ||
            !IsContinuation(bytes[position + 3]) ||
            ((normalization_four_byte_unsafe[mode][lead & 0x07] >>
              (bytes[position + 1] & 0x3F)) &
             1)) {
          return position;
        }
        position += 4;
      }
      if (position == size) {
        return size;
      }
      lead = bytes[position];
      if (lead < FIRST_LEAD || ((unsafe_leads >> (lead % 64)) & 1) == 0) {
        break;
      }
    }
  }
  return size;
}

template<bool STRIP, typename OnSegment>
Normality ScanSegments(const NormalizationData& data, NormalizationForm form,
                       std::string_view input, size_t start,
                       OnSegment&& on_segment) {
  using irs::utf8_utils::DecodeReplacing;
  using irs::utf8_utils::kReplacementChar32;
  const auto bytes = reinterpret_cast<const uint8_t*>(input.data());
  const auto size = input.size();
  const auto mode = STRIP ? STRIP_MODE : static_cast<size_t>(form);
  const auto passes = [&](uint32_t c) {
    return c == kReplacementChar32 || PassesThrough(data, mode, c);
  };
  absl::InlinedVector<uint32_t, 16> segment;
  absl::InlinedVector<uint32_t, 32> normalized;
  size_t safe = 0;
  size_t position = start;
  bool clean = true;
  const bool decomposing = !STRIP && (form == NormalizationForm::NFD ||
                                      form == NormalizationForm::NFKD);
  const auto decomposition =
    form == NormalizationForm::NFD ? HAS_CANONICAL : HAS_COMPATIBILITY;
  size_t marks_begin = 0;
  size_t marks_end = ~size_t{0};
  uint32_t marks_class = 0;
  classify::ByteFinder<true> finder{bytes, size, UNSAFE_LEAD_CLASSES[mode]};
  while ((position = SkipPassing(finder, mode, bytes, size, position)) < size) {
    auto next = position;
    auto c = DecodeReplacing(bytes, size, next);
    if (passes(c)) {
      clean &= c != kReplacementChar32;
      position = next;
      continue;
    }
    clean = false;
    if (decomposing) {
      const auto ccc_and_flags =
        Normalizer::IsHangulSyllable(c) ? 0 : data.Get(c).ccc_and_flags;
      const auto ccc = ccc_and_flags & 0xFF;
      if (ccc != 0 && ((ccc_and_flags >> 8) & decomposition) == 0) {
        if (position != marks_end) {
          marks_begin = position;
          marks_class = 0;
        }
        if (ccc >= marks_class) {
          marks_end = position = next;
          marks_class = ccc;
          continue;
        }
      }
      if (position == marks_end) {
        next = position = marks_begin;
        c = DecodeReplacing(bytes, size, next);
      }
    }
    segment.clear();
    auto begin = position;
    if (position > safe) {
      auto start = position - 1;
      while (start > safe && irs::utf8_utils::IsContinuation(bytes[start])) {
        start--;
      }
      auto cursor = start;
      const auto starter = DecodeReplacing(bytes, position, cursor);
      if (cursor == position && starter != kReplacementChar32) {
        segment.push_back(starter);
        begin = start;
      }
    }
    segment.push_back(c);
    while (next < size) {
      auto after = next;
      c = DecodeReplacing(bytes, size, after);
      if (passes(c)) {
        break;
      }
      segment.push_back(c);
      next = after;
    }
    normalized.clear();
    AppendSegment<STRIP>(data, form, segment.data(), segment.size(),
                         normalized);
    if (!on_segment(begin, next, normalized)) {
      return Normality::DENORMALIZED;
    }
    safe = position = next;
  }
  return clean ? Normality::CLEAN : Normality::NORMALIZED;
}

template<bool STRIP>
size_t NormalizeUtf8(NormalizationForm form, std::string_view input,
                     char* output) {
  constexpr size_t BLOCK = 2 * classify::kClassifyBlock;
  const bool fold_ascii = !STRIP && form == NormalizationForm::NFKC_CF;
  const auto bytes = reinterpret_cast<const uint8_t*>(input.data());
  size_t prefix = 0;
  for (; input.size() - prefix >= BLOCK; prefix += BLOCK) {
    auto first = classify::Load(bytes + prefix);
    auto second = classify::Load(bytes + prefix + classify::kClassifyBlock);
    if (irs::simd::AnyHighBit(first | second)) {
      break;
    }
    if (fold_ascii) {
      first = irs::analysis::casing::CaseConvertAscii<true>(first);
      second = irs::analysis::casing::CaseConvertAscii<true>(second);
    }
    std::memcpy(output + prefix, &first, sizeof(first));
    std::memcpy(output + prefix + classify::kClassifyBlock, &second,
                sizeof(second));
  }
  if (prefix != 0) {
    --prefix;
    return prefix +
           NormalizeUtf8<STRIP>(form, input.substr(prefix), output + prefix);
  }
  auto& data = GetData();
  size_t length = 0;
  size_t copied = 0;
  const auto flush = [&](size_t end) {
    if (fold_ascii) {
      absl::ascii_internal::AsciiStrToLower(
        output + length, {input.data() + copied, end - copied});
    } else {
      std::memcpy(output + length, input.data() + copied, end - copied);
    }
    length += end - copied;
  };
  ScanSegments<STRIP>(data, form, input, 0,
                      [&](size_t begin, size_t end, const auto& normalized) {
                        flush(begin);
                        for (auto mapped : normalized) {
                          length += irs::utf8_utils::FromChar32(
                            mapped, output + length);
                        }
                        copied = end;
                        return true;
                      });
  flush(input.size());
  return length;
}

IRS_NO_INLINE Normality CheckSegments(NormalizationForm form,
                                      std::string_view input, size_t start) {
  return ScanSegments<false>(
    GetData(), form, input, start,
    [&](size_t begin, size_t end, const auto& normalized) {
      uint8_t encoded[irs::utf8_utils::kMaxCharSize];
      for (auto mapped : normalized) {
        const auto length = irs::utf8_utils::FromChar32(mapped, encoded);
        if (begin + length > end ||
            std::memcmp(input.data() + begin, encoded, length) != 0) {
          return false;
        }
        begin += length;
      }
      return begin == end;
    });
}

}  // namespace

void Normalizer::Normalize(NormalizationForm form, const uint32_t* input,
                           size_t size, irs::TrackedVector<uint32_t>& output) {
  auto& data = GetData();
  const auto mode = static_cast<size_t>(form);
  output.clear();
  output.reserve(size);
  size_t starter = size;
  size_t position = 0;
  while (position < size) {
    auto c = input[position];
    if (PassesThrough(data, mode, c)) {
      starter = position++;
      output.push_back(PassThroughValue(form, c));
      continue;
    }
    size_t begin = position;
    if (starter == position - 1) {
      begin = starter;
      output.pop_back();
    }
    size_t end = position + 1;
    while (end < size && !PassesThrough(data, mode, input[end])) {
      end++;
    }
    AppendSegment<false>(data, form, input + begin, end - begin, output);
    position = end;
  }
}

bool Normalizer::IsNormalized(NormalizationForm form, const uint32_t* input,
                              size_t size,
                              irs::TrackedVector<uint32_t>& scratch) {
  bool ascii = form != NormalizationForm::NFKC_CF;
  for (size_t i = 0; ascii && i < size; i++) {
    ascii = input[i] < 0x80;
  }
  if (ascii) {
    return true;
  }
  Normalize(form, input, size, scratch);
  return absl::c_equal(scratch, std::span{input, size});
}

size_t Normalizer::Normalize(NormalizationForm form, std::string_view input,
                             char* output) {
  return NormalizeUtf8<false>(form, input, output);
}

Normality Normalizer::GetNormalityFrom(NormalizationForm form,
                                       std::string_view input, size_t first) {
  if (form == NormalizationForm::NFKC_CF &&
      absl::c_any_of(input, absl::ascii_isupper)) {
    return Normality::DENORMALIZED;
  }
  const auto mode = static_cast<size_t>(form);
  const auto bytes = reinterpret_cast<const uint8_t*>(input.data());
  classify::ByteFinder<true> finder{bytes, input.size(),
                                    UNSAFE_LEAD_CLASSES[mode]};
  first = SkipPassing(finder, mode, bytes, input.size(), first);
  return first == input.size() ? Normality::CLEAN
                               : CheckSegments(form, input, first);
}

bool Normalizer::IsCanonicallyOrdered(std::span<const uint32_t> text) {
  constexpr auto mode = static_cast<size_t>(NormalizationForm::NFD);
  auto& data = GetData();
  uint8_t previous = 0;
  for (const auto c : text) {
    if (PassesThrough(data, mode, c) || Normalizer::IsHangulSyllable(c)) {
      previous = 0;
      continue;
    }
    auto& entry = data.Get(c);
    auto leading = static_cast<uint8_t>(entry.ccc_and_flags);
    auto trailing = leading;
    if ((entry.ccc_and_flags >> 8) & HAS_CANONICAL) {
      const auto mapping = data.chars + (entry.canonical & 0xFFFFFF);
      leading = GetCombiningClass(data, mapping[0]);
      trailing = GetCombiningClass(data, mapping[(entry.canonical >> 24) - 1]);
    }
    if (leading != 0 && previous > leading) {
      return false;
    }
    previous = trailing;
  }
  return true;
}

void Normalizer::DecomposeHangul(std::span<const uint32_t> text,
                                 irs::TrackedVector<uint32_t>& output) {
  output.clear();
  output.reserve(text.size() + 2);
  for (const auto c : text) {
    if (Normalizer::IsHangulSyllable(c)) {
      AppendJamo(c, output);
    } else {
      output.push_back(c);
    }
  }
}

size_t Normalizer::StripMarks(std::string_view input, char* output) {
  return NormalizeUtf8<true>(NormalizationForm::NFC, input, output);
}

bool Normalizer::IsInert(NormalizationForm form, uint32_t c) {
  return PassesThrough(GetData(), static_cast<size_t>(form), c);
}

bool Normalizer::IsNonspacingMark(uint32_t c) {
  if (c < 0x10000) {
    return HasBit(nonspacing_marks_bmp, c);
  }
  return RangesContain(nonspacing_marks, nonspacing_marks_count, c);
}

void Normalizer::RemoveNonspacingMarks(irs::TrackedVector<uint32_t>& text,
                                       std::span<const uint32_t> keep) {
  std::erase_if(text, [&](uint32_t c) {
    return IsNonspacingMark(c) && !absl::c_binary_search(keep, c);
  });
}

bool Normalizer::HasNfkcBoundaryBefore(uint32_t c) {
  return !RangesContain(nfkc_no_boundary_before, nfkc_no_boundary_before_count,
                        c);
}

uint8_t Normalizer::CombiningClass(uint32_t c) {
  return GetCombiningClass(GetData(), c);
}

}  // namespace duckdb::text
