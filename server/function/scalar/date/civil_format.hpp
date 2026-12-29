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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/icu/datetime/timestamp_tz_zone.hpp"
#include "iresearch/utils/icu/datetime/zone_lut.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/date/civil_rows.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"

namespace irs::civil {

inline constexpr int32_t kNumberSlack = 8;

inline char* WriteNumber(char* out, int64_t value, int32_t width) {
  using duckdb::NumberText;
  if (width == 2 && static_cast<uint64_t>(value) < 100) {
    return duckdb::WriteDigitPair(out, static_cast<uint32_t>(value));
  }
  if (width > 0 && width <= kNumberSlack &&
      static_cast<uint64_t>(value) < NumberText::POW10[width]) {
    const auto digits = duckdb::number_text_digits::EightDigitsText(
                          static_cast<uint64_t>(value)) >>
                        8 * (kNumberSlack - width);
    std::memcpy(out, &digits, sizeof digits);
    return out + width;
  }
  if (value < 0) {
    *out++ = '-';
    --width;
  }
  const auto magnitude = NumberText::Magnitude(value);
  const auto digits = NumberText::Digits(magnitude);
  out = std::fill_n(out, width - static_cast<int32_t>(digits), '0');
  return NumberText::Portable::WriteUnsignedExact(magnitude, digits, out);
}

struct DigitRun {
  Word word;
  uint8_t first;
  uint8_t count;
};

struct PartValues {
  Word word;
  uint8_t part;
  int32_t first;
  int32_t last;
};

struct WritePlan {
  std::vector<Segment> segments;
  std::vector<std::vector<Name>> tables;
  std::array<Word, 4> digit_words{};
  uint8_t digit_word_count = 0;
  WordSet words = 0;
  uint32_t size = 0;
  int64_t first = kFirstMicros;
  int64_t last = kLastMicros;
};

int64_t MicrosWith(const PartValues& values, int32_t value);

void AddText(WritePlan& plan, std::string_view text);
bool AddDigits(WritePlan& plan, const DigitRun& run);
void Finish(WritePlan& plan);

template<typename Write>
void AddNames(WritePlan& plan, const PartValues& values, Write&& write) {
  auto& table = plan.tables.emplace_back(values.last + 1);
  size_t longest = 0;
  for (int32_t value = values.first; value <= values.last; ++value) {
    auto& name = table[value];
    auto* const text = name.text.data();
    const auto size =
      static_cast<size_t>(write(MicrosWith(values, value), text) - text);
    SDB_ASSERT(size <= name.text.size());
    name.size = static_cast<uint8_t>(size);
    longest = std::max(longest, size);
  }
  plan.segments.push_back({
    .names = table.data(),
    .word = values.word,
    .part = values.part,
  });
  plan.words |= Only(values.word);
  plan.size += static_cast<uint32_t>(longest);
}

void FormatRows(const WritePlan& plan, RowWords& words, Moments& moments,
                size_t rows, duckdb::ArenaAllocator& heap,
                duckdb::string_t* out);

class OffsetPlans {
 public:
  template<typename Make>
  const WritePlan* Get(int64_t offset, Make&& make) {
    auto it = absl::c_find_if(
      _plans, [&](const OffsetPlan& known) { return known.offset == offset; });
    if (it == _plans.end()) {
      it = _plans.insert(it, {offset, make()});
    }
    return it->plan ? &*it->plan : nullptr;
  }

 private:
  struct OffsetPlan {
    int64_t offset;
    std::optional<WritePlan> plan;
  };

  std::vector<OffsetPlan> _plans;
};

template<typename Format>
class FormatCache {
 public:
  Format& Get(std::string_view text) {
    if (_last && text == _last->first) {
      return _last->second;
    }
    auto known = _formats.find(text);
    if (known == _formats.end()) {
      Format format{text};
      if (_formats.size() == kMaxFormats) {
        _last = nullptr;
        _formats.clear();
      }
      known = _formats.emplace(text, std::move(format)).first;
    }
    _last = &*known;
    return _last->second;
  }

 private:
  static constexpr size_t kMaxFormats = 256;

  containers::NodeHashMap<std::string, Format> _formats;
  std::pair<const std::string, Format>* _last = nullptr;
};

class WallClock {
 public:
  explicit WallClock(const duckdb::ICUDateFunc::BindData& info)
    : _zone{info.zone}, _lut{info.lut} {}

  int64_t Offset(int64_t instant) const {
    return _zone ? _zone->Offset(instant) : 0;
  }

  bool TryResolve(int64_t wall, int64_t& instant) const {
    return _lut && _lut->TryResolve(wall, instant);
  }

  std::optional<int64_t> CommonOffset(std::span<const int64_t> values) const;
  bool ToWalls(std::span<int64_t> instants, int64_t* offsets) const;

 private:
  std::shared_ptr<const duckdb::TimestampTzZone> _zone;
  std::shared_ptr<const duckdb::ZoneLUT> _lut;
};

using RowList = std::array<uint16_t, kMaxRows>;

inline constexpr RowList kAllRows = [] {
  RowList rows;
  std::iota(rows.begin(), rows.end(), uint16_t{0});
  return rows;
}();

size_t TakeIrregular(std::span<int64_t> micros, const WritePlan& plan,
                     RowList& irregular);

template<typename Same, typename Write>
void ForEachGroup(std::span<uint16_t> rows, Same&& same, Write&& write) {
  constexpr size_t kMaxSmallGroups = 4;
  RowList group;
  for (size_t small = 0; small < kMaxSmallGroups && !rows.empty();) {
    const auto first = rows.front();
    size_t size = 0;
    size_t rest = 0;
    for (const auto row : rows) {
      if (same(first, row)) {
        group[size++] = row;
      } else {
        rows[rest++] = row;
      }
    }
    write(std::span<const uint16_t>{group.data(), size});
    rows = rows.first(rest);
    small += size < kRowStep;
  }
  for (const auto& row : rows) {
    write(std::span<const uint16_t>{&row, 1});
  }
}

template<typename Write>
void WriteTexts(std::span<const uint16_t> rows, size_t max_size,
                duckdb::ArenaAllocator& heap, duckdb::string_t* texts,
                Write&& write) {
  constexpr size_t kRowsAtOnce = 32;
  std::array<uint32_t, kRowsAtOnce> sizes;
  while (!rows.empty()) {
    const auto part = rows.first(std::min(rows.size(), kRowsAtOnce));
    rows = rows.subspan(part.size());
    const auto capacity = part.size() * max_size;
    auto* const text = reinterpret_cast<char*>(heap.Allocate(capacity));
    char* end = text;
    uint32_t longest = 0;
    for (size_t i = 0; i < part.size(); ++i) {
      char* const next = write(part[i], end);
      sizes[i] = static_cast<uint32_t>(next - end);
      longest = std::max(longest, sizes[i]);
      end = next;
    }
    const auto size = static_cast<size_t>(end - text);
    SDB_ASSERT(size <= capacity);
    const bool inlined = longest <= duckdb::string_t::INLINE_LENGTH;
    heap.ShrinkHead(capacity - (inlined ? 0 : size));
    const char* begin = text;
    for (size_t i = 0; i < part.size(); ++i) {
      texts[part[i]] = duckdb::string_t{begin, sizes[i]};
      begin += sizes[i];
    }
  }
}

template<typename T, typename Writer>
void FormatVector(const Writer& writer, const duckdb::Vector& value_vector,
                  const duckdb::Vector& format_vector, size_t size,
                  duckdb::Vector& result) {
  constexpr size_t kMaxInfiniteSize = 9;
  auto& heap = duckdb::StringVector::GetStringAllocator(result);
  auto* const all_texts =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  duckdb::UnifiedVectorFormat value_rows;
  duckdb::UnifiedVectorFormat format_rows;
  value_vector.ToUnifiedFormat(value_rows);
  format_vector.ToUnifiedFormat(format_rows);
  const auto* const values =
    duckdb::UnifiedVectorFormat::GetData<T>(value_rows);
  const auto* const formats =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format_rows);
  auto* const one_format =
    format_vector.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR &&
        Writer::Takes(*formats)
      ? &writer.formats.Get(formats->AsView())
      : nullptr;
  RowWords words;
  Moments moments;
  Moments group_moments;
  auto& micros = moments.micros;
  std::array<int64_t, kMaxRows> offsets{};
  std::array<duckdb::string_t, kMaxRows> group_texts;
  for (size_t begin = 0; begin < size; begin += kMaxRows) {
    const auto count = std::min(kMaxRows, size - begin);
    auto* const texts = all_texts + begin;
    const auto value_of = [&](size_t row) -> const T& {
      return values[value_rows.sel->get_index(begin + row)];
    };
    const auto format_of = [&](size_t row) -> const duckdb::string_t& {
      return formats[format_rows.sel->get_index(begin + row)];
    };
    const auto write_infinite = [&](size_t row, char* out) {
      const std::string_view text = Writer::Infinite(value_of(row));
      if (text.empty()) {
        validity.SetInvalid(begin + row);
      }
      return absl::c_copy(text, out);
    };
    for (size_t row = 0; row < count; ++row) {
      micros[row] = Writer::MicrosOf(value_of(row));
      if constexpr (Writer::kNanos) {
        moments.nanos[row] = Writer::NanosOf(value_of(row));
      }
    }
    auto rows = kAllRows;
    size_t used = count;
    if (!one_format || !value_rows.validity.CannotHaveNull()) {
      used = 0;
      for (size_t row = 0; row < count; ++row) {
        const auto format_row = format_rows.sel->get_index(begin + row);
        if (!value_rows.validity.RowIsValid(
              value_rows.sel->get_index(begin + row)) ||
            !format_rows.validity.RowIsValid(format_row) ||
            !Writer::Takes(formats[format_row])) {
          validity.SetInvalid(begin + row);
        } else if (one_format || Writer::IsFinite(value_of(row))) {
          rows[used++] = static_cast<uint16_t>(row);
        } else {
          std::array<char, kMaxInfiniteSize> text;
          const auto* const end = write_infinite(row, text.data());
          texts[row] = duckdb::string_t{
            text.data(), static_cast<uint32_t>(end - text.data())};
        }
      }
      if (used == 0) {
        continue;
      }
      const auto filler = micros[rows.front()];
      for (size_t row = 0; used != count && row < count; ++row) {
        micros[row] = validity.RowIsValid(begin + row) ? micros[row] : filler;
      }
    }
    const bool one_offset =
      !writer.clock ||
      writer.clock->ToWalls({micros.data(), count}, offsets.data());
    const auto write_rows = [&](const auto& format,
                                std::span<const uint16_t> picked) {
      WriteTexts(picked, std::max(writer.MaxSize(format), kMaxInfiniteSize),
                 heap, texts, [&](size_t row, char* out) {
                   const auto& value = value_of(row);
                   if (!validity.RowIsValid(begin + row)) {
                     return out;
                   }
                   return Writer::IsFinite(value)
                            ? writer.Write(format, value, offsets[row], out)
                            : write_infinite(row, out);
                 });
    };
    const auto write_group = [&](std::span<const uint16_t> group) {
      auto& format = one_format
                       ? *one_format
                       : writer.formats.Get(format_of(group.front()).AsView());
      const WritePlan* plan = nullptr;
      if (group.size() >= kRowStep) {
        const int64_t offset = format.has_zone ? offsets[group.front()] : 0;
        plan =
          format.plans.Get(offset, [&] { return writer.Plan(format, offset); });
      }
      if (!plan) {
        write_rows(format, group);
        return;
      }
      auto* picked = &moments;
      auto* out = texts;
      if (group.size() != count) {
        picked = &group_moments;
        for (size_t i = 0; i < group.size(); ++i) {
          picked->micros[i] = micros[group[i]];
          if constexpr (Writer::kNanos) {
            picked->nanos[i] = moments.nanos[group[i]];
          }
        }
      }
      if (group.size() != count || count % kRowStep != 0) {
        out = group_texts.data();
      }
      RowList irregular;
      const auto irregular_count =
        TakeIrregular({picked->micros.data(), group.size()}, *plan, irregular);
      if (irregular_count < group.size()) {
        FormatRows(*plan, words, *picked, group.size(), heap, out);
        for (size_t i = 0; out != texts && i < group.size(); ++i) {
          texts[group[i]] = out[i];
        }
      }
      for (size_t i = 0; i < irregular_count; ++i) {
        irregular[i] = group[irregular[i]];
      }
      write_rows(format, std::span{irregular}.first(irregular_count));
    };
    if (one_format && (one_offset || !one_format->has_zone)) {
      write_group(std::span{kAllRows}.first(count));
      continue;
    }
    ForEachGroup(
      std::span{rows}.first(used),
      [&](size_t a, size_t b) {
        return offsets[a] == offsets[b] &&
               (one_format || format_of(a) == format_of(b));
      },
      write_group);
  }
}

}  // namespace irs::civil
