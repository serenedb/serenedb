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
#include <absl/hash/hash.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <forward_list>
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
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/icu/datetime/timestamp_tz_zone.hpp"
#include "iresearch/utils/icu/datetime/zone_lut.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/date/civil_rows.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"

namespace irs::civil {

inline char* WriteNumber(char* out, int64_t value, int32_t width) {
  using duckdb::NumberText;
  if (width == 2 && static_cast<uint64_t>(value) < 100) {
    return duckdb::WriteDigitPair(out, static_cast<uint32_t>(value));
  }
  if (value < 0) {
    *out++ = '-';
    --width;
  }
  const auto magnitude = NumberText::Magnitude(value);
  const auto digits = NumberText::Digits(magnitude);
  out = std::fill_n(out, width - static_cast<int32_t>(digits), '0');
  return NumberText::WriteUnsignedExact(magnitude, digits, out);
}

struct PartValues {
  Word word;
  uint8_t part;
  int32_t first;
  int32_t last;
};

struct NameTable {
  std::vector<Name> names;
  uint8_t longest = 0;
};

struct WritePlan {
  containers::SmallVector<Segment, 2> segments;
  Segment inlined;
  std::vector<NameTable> tables;
  std::array<Word, 4> digit_words{};
  uint8_t digit_word_count = 0;
  bool has_names = false;
  WordSet words = 0;
  uint32_t size = 0;
  int64_t first = kFirstMicros;
  int64_t last = kLastMicros;

  bool IsWide() const { return digit_word_count > 2; }
  bool IsInlined() const { return size <= duckdb::string_t::INLINE_LENGTH; }
  std::span<const Segment> FixedSegments() const {
    return IsInlined() ? std::span{&inlined, 1}
                       : std::span<const Segment>{segments};
  }
};

int64_t MicrosWith(const PartValues& values, int32_t value);

template<typename Write>
NameTable MakeNames(const PartValues& values, Write&& write) {
  NameTable table{.names = std::vector<Name>(values.last + 1)};
  for (int32_t value = values.first; value <= values.last; ++value) {
    auto& name = table.names[value];
    auto* const text = name.text.data();
    const auto size = write(MicrosWith(values, value), text) - text;
    SDB_ASSERT(static_cast<size_t>(size) <= name.text.size());
    name.size = static_cast<uint8_t>(size);
    table.longest = std::max(table.longest, name.size);
  }
  return table;
}

void AddText(WritePlan& plan, std::string_view text);
bool AddDigits(WritePlan& plan, const DigitRun& run);
void AddNames(WritePlan& plan, const PartValues& values,
              const NameTable& table);
void Finish(WritePlan& plan);

void FormatRows(const WritePlan& plan, RowWords& words, Moments& moments,
                size_t rows, duckdb::ArenaAllocator& heap,
                duckdb::string_t* out);

IRS_FORCE_INLINE inline std::array<simd::U8x16, 2> DigitsOf(
  const WritePlan& plan, const RowWords& words, size_t row) {
  const auto digits = [&](size_t vector) IRS_FORCE_INLINE {
    return DigitsOfRow(words[plan.digit_words[2 * vector]][row],
                       words[plan.digit_words[2 * vector + 1]][row]);
  };
  return {digits(0), plan.IsWide() ? digits(1) : simd::U8x16{}};
}

struct OffsetPlan {
  int64_t offset;
  std::optional<WritePlan> plan;
};

using OffsetPlans = std::forward_list<OffsetPlan>;

template<typename Format>
class FormatCache {
 public:
  Format& Get(const duckdb::string_t& text) {
    auto& recent = _recent[absl::HashOf(text) % _recent.size()];
    if (!recent.format || recent.text != text) [[unlikely]] {
      Find(text.AsView(), recent);
    }
    return *recent.format;
  }

  void Trim() {
    if (_formats.size() > kMaxFormats) {
      _recent.fill({});
      _formats.erase(_formats.begin(), _formats.end());
    }
  }

 private:
  static constexpr size_t kMaxFormats = 256;

  struct Recent {
    duckdb::string_t text;
    Format* format = nullptr;
  };

  IRS_NO_INLINE void Find(std::string_view text, Recent& recent) {
    auto known = _formats.find(text);
    if (known == _formats.end()) {
      Format format{text};
      known = _formats.emplace(text, std::move(format)).first;
    }
    recent.text = known->first;
    recent.format = &known->second;
  }

  std::array<Recent, 64> _recent{};
  containers::NodeHashMap<std::string, Format> _formats;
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

template<typename Write>
void WriteTexts(std::span<const uint16_t> rows, size_t max_size,
                duckdb::ArenaAllocator& heap, duckdb::string_t* texts,
                Write&& write) {
  constexpr size_t kRowsAtOnce = 32;
  std::array<uint32_t, kRowsAtOnce> sizes;
  while (!rows.empty()) {
    const auto part = rows.first(std::min(rows.size(), kRowsAtOnce));
    rows = rows.subspan(part.size());
    const auto capacity = part.size() * max_size + kSegmentBytes;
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

template<typename Writer>
class VectorFormatter {
  using Value = typename Writer::Value;
  using Format = typename Writer::Format;

 public:
  VectorFormatter(const Writer& writer, const duckdb::Vector& values,
                  const duckdb::Vector& formats, duckdb::Vector& result)
    : _writer{writer},
      _heap{duckdb::StringVector::GetStringAllocator(result)},
      _texts{duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result)},
      _validity{duckdb::FlatVector::ValidityMutable(result)} {
    values.ToUnifiedFormat(_values);
    formats.ToUnifiedFormat(_formats);
    _writer.formats.Trim();
    if (formats.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR &&
        TakesFormatOf(0)) {
      _one_format = &_writer.formats.Get(FormatOf(0));
    }
  }

  void Run(size_t size) {
    for (_begin = 0; _begin < size; _begin += kMaxRows) {
      _count = std::min(kMaxRows, size - _begin);
      const auto rows = PickRows();
      if (rows.empty()) {
        continue;
      }
      const bool one_offset =
        !_writer.clock || _writer.clock->ToWalls(
                            {_moments.micros.data(), _count}, _offsets.data());
      if (!_one_format) {
        WriteEach(rows);
      } else if (one_offset || !_one_format->has_zone) {
        WriteGroup(std::span{kAllRows}.first(_count));
      } else {
        WriteByOffset(rows);
      }
    }
  }

 private:
  static constexpr size_t kMaxInfiniteSize = 9;

  const Value& ValueOf(size_t row) const {
    return duckdb::UnifiedVectorFormat::GetData<Value>(
      _values)[_values.sel->get_index(_begin + row)];
  }

  const duckdb::string_t& FormatOf(size_t row) const {
    return duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(
      _formats)[_formats.sel->get_index(_begin + row)];
  }

  bool TakesFormatOf(size_t row) const {
    return _formats.validity.RowIsValid(
             _formats.sel->get_index(_begin + row)) &&
           Writer::Takes(FormatOf(row));
  }

  IRS_FORCE_INLINE void ReadMoment(size_t row) {
    const auto& value = ValueOf(row);
    _moments.micros[row] = Writer::MicrosOf(value);
    if constexpr (Writer::kNanos) {
      _moments.nanos[row] = Writer::NanosOf(value);
    }
  }

  std::span<const uint16_t> PickRows() {
    if (_one_format && _values.validity.CannotHaveNull()) {
      for (size_t row = 0; row < _count; ++row) {
        ReadMoment(row);
      }
      return std::span{kAllRows}.first(_count);
    }
    size_t used = 0;
    for (size_t row = 0; row < _count; ++row) {
      if (_values.validity.RowIsValid(_values.sel->get_index(_begin + row)) &&
          (_one_format || TakesFormatOf(row))) {
        ReadMoment(row);
        _rows[used++] = static_cast<uint16_t>(row);
      } else {
        _validity.SetInvalid(_begin + row);
      }
    }
    if (used != 0 && used != _count) {
      FillGaps(_moments.micros);
      if constexpr (Writer::kNanos) {
        FillGaps(_moments.nanos);
      }
    }
    return {_rows.data(), used};
  }

  void FillGaps(auto& parts) const {
    const auto filler = parts[_rows.front()];
    for (size_t row = 0; row < _count; ++row) {
      parts[row] = _validity.RowIsValid(_begin + row) ? parts[row] : filler;
    }
  }

  void WriteByOffset(std::span<const uint16_t> rows) {
    RowList order;
    absl::c_copy(rows, order.begin());
    for (auto left = std::span{order}.first(rows.size()); !left.empty();) {
      const auto offset = _offsets[left.front()];
      const auto others = absl::c_partition(
        left, [&](size_t row) { return _offsets[row] == offset; });
      const auto taken = static_cast<size_t>(others - left.begin());
      WriteGroup(left.first(taken));
      left = left.subspan(taken);
    }
  }

  void WriteGroup(std::span<const uint16_t> rows) {
    auto* const texts = _texts + _begin;
    const auto* const plan = PlanOf(*_one_format, _offsets[rows.front()]);
    auto irregular = kAllRows;
    size_t irregular_count = rows.size();
    if (plan) {
      auto* moments = &_moments;
      if (rows.size() != _count) {
        moments = &_picked;
        for (size_t i = 0; i < rows.size(); ++i) {
          _picked.micros[i] = _moments.micros[rows[i]];
          if constexpr (Writer::kNanos) {
            _picked.nanos[i] = _moments.nanos[rows[i]];
          }
        }
      }
      irregular_count =
        TakeIrregular({moments->micros.data(), rows.size()}, *plan, irregular);
      if (irregular_count < rows.size()) {
        const bool in_place = rows.size() == _count && _count % kRowStep == 0;
        auto* const out = in_place ? texts : _spare_texts.data();
        FormatRows(*plan, _words, *moments, rows.size(), _heap, out);
        for (size_t i = 0; !in_place && i < rows.size(); ++i) {
          texts[rows[i]] = out[i];
        }
      }
    }
    for (size_t i = 0; i < irregular_count; ++i) {
      irregular[i] = rows[irregular[i]];
    }
    WriteTexts(std::span{irregular}.first(irregular_count),
               MaxSize(*_one_format), _heap, texts, [&](size_t row, char* out) {
                 return _validity.RowIsValid(_begin + row)
                          ? WriteByHand(_one_format, row, out)
                          : out;
               });
  }

  void WriteEach(std::span<const uint16_t> rows) {
    std::array<Format*, kMaxRows> formats{};
    std::array<const WritePlan*, kMaxRows> plans{};
    RowList fixed;
    RowList varying;
    size_t fixed_count = 0;
    size_t varying_count = 0;
    size_t bytes = kSegmentBytes;
    size_t longest = kMaxInfiniteSize;
    WordSet words = 0;
    _writer.formats.Trim();
    for (const auto row : rows) {
      const auto* const plan = plans[row] = ChoosePlan(row, formats[row]);
      words |= plan ? plan->words : 0;
      if (plan && !plan->has_names) {
        fixed[fixed_count++] = row;
        bytes += plan->IsInlined() ? 0 : plan->size;
        continue;
      }
      varying[varying_count++] = row;
      longest = std::max(longest, plan           ? plan->size
                                  : formats[row] ? MaxSize(*formats[row])
                                                 : 0);
    }
    for (size_t row = 0; row < _count; ++row) {
      auto& micros = _moments.micros[row];
      micros = plans[row] ? micros : 0;
    }
    _words.Fill(_moments, _count, words);
    auto* const texts = _texts + _begin;
    auto* heap = reinterpret_cast<char*>(_heap.Allocate(bytes));
    for (const auto row : std::span{fixed}.first(fixed_count)) {
      const auto& plan = *plans[row];
      heap = WriteFixedRow(DigitsOf(plan, _words, row), plan.IsWide(),
                           plan.FixedSegments(), plan.size, heap, texts[row]);
    }
    _heap.ShrinkHead(kSegmentBytes);
    WriteTexts(std::span{varying}.first(varying_count), longest, _heap, texts,
               [&](size_t row, char* out) {
                 const auto* const plan = plans[row];
                 return plan ? WriteRow(DigitsOf(*plan, _words, row),
                                        plan->IsWide(), _words, row,
                                        plan->segments, out)
                             : WriteByHand(formats[row], row, out);
               });
  }

  const WritePlan* ChoosePlan(size_t row, Format*& format) {
    const auto micros = _moments.micros[row];
    if (!IsWithin(micros, kFirstMicros, kLastMicros) &&
        !Writer::IsFinite(ValueOf(row))) {
      return nullptr;
    }
    format = &_writer.formats.Get(FormatOf(row));
    const auto* const plan = PlanOf(*format, _offsets[row]);
    return plan && IsWithin(micros, plan->first, plan->last) ? plan : nullptr;
  }

  const WritePlan* PlanOf(Format& format, int64_t offset) const {
    const int64_t zone = format.has_zone ? offset : 0;
    for (const auto& known : format.plans) {
      if (known.offset == zone) {
        return known.plan ? &*known.plan : nullptr;
      }
    }
    return AddPlan(format, zone);
  }

  IRS_NO_INLINE const WritePlan* AddPlan(Format& format, int64_t zone) const {
    OffsetPlans added;
    auto& plan = added.emplace_front(zone).plan;
    if (!_writer.Plan(format, zone, plan.emplace())) {
      plan.reset();
    }
    format.plans.splice_after(format.plans.before_begin(), added);
    return plan ? &*plan : nullptr;
  }

  size_t MaxSize(const Format& format) const {
    return std::max(_writer.MaxSize(format), kMaxInfiniteSize);
  }

  char* WriteByHand(const Format* format, size_t row, char* out) {
    const auto& value = ValueOf(row);
    if (Writer::IsFinite(value)) {
      return _writer.Write(*format, value, _offsets[row], out);
    }
    const std::string_view text = Writer::Infinite(value);
    if (text.empty()) {
      _validity.SetInvalid(_begin + row);
    }
    return absl::c_copy(text, out);
  }

  const Writer& _writer;
  duckdb::ArenaAllocator& _heap;
  duckdb::string_t* _texts;
  duckdb::ValidityMask& _validity;
  duckdb::UnifiedVectorFormat _values;
  duckdb::UnifiedVectorFormat _formats;
  Format* _one_format = nullptr;
  size_t _begin = 0;
  size_t _count = 0;
  RowWords _words;
  Moments _moments;
  Moments _picked;
  RowList _rows;
  std::array<int64_t, kMaxRows> _offsets{};
  std::array<duckdb::string_t, kMaxRows> _spare_texts;
};

}  // namespace irs::civil
