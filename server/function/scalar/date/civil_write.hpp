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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <forward_list>
#include <numeric>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/types/date.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/scalar/date/civil_days.hpp"
#include "server/function/scalar/date/civil_rows.hpp"
#include "server/function/scalar/string/format_cache.hpp"

namespace irs::civil {

struct WritePlan {
  WritePlan() = default;
  WritePlan(WritePlan&&) = default;
  WritePlan& operator=(WritePlan&&) = default;

  bool IsWide() const { return digit_word_count > 2; }
  bool IsInlined() const { return size <= duckdb::string_t::INLINE_LENGTH; }

  std::vector<Segment> segments;
  std::vector<std::vector<Name>> tables;
  std::array<Word, 4> digit_words{};
  uint8_t digit_word_count = 0;
  WordSet words = 0;
  uint32_t size = 0;
  int64_t first = kFirstMicros;
  int64_t last = kLastMicros;
};

struct PartValues {
  Word word;
  uint8_t part;
  int32_t first;
  int32_t last;
};

class WritePlanner {
 public:
  void AddText(std::string_view text);
  bool AddDigits(const DigitRun& run);

  template<typename WriteName>
  void AddNames(const PartValues& values, WriteName&& write_name) {
    auto& table = _plan.tables.emplace_back(values.last + 1);
    size_t longest = 0;
    for (int32_t value = values.first; value <= values.last; ++value) {
      auto& name = table[value];
      auto* const text = name.text.data();
      const auto size = static_cast<size_t>(write_name(value, text) - text);
      SDB_ASSERT(size <= name.text.size());
      name.size = static_cast<uint8_t>(size);
      longest = std::max(longest, size);
    }
    _plan.segments.push_back({
      .names = table.data(),
      .word = values.word,
      .shift = static_cast<uint8_t>(8 * values.part),
      .mask = static_cast<uint16_t>(values.last > 0xFF ? 0xFFFF : 0xFF),
    });
    _plan.words |= Only(values.word);
    _plan.size += static_cast<uint32_t>(longest);
  }

  void StartAt(int64_t first) { _plan.first = first; }

  std::optional<WritePlan> Plan() &&;

 private:
  Segment& OpenSegment();

  WritePlan _plan;
};

inline bool NeedsNanos(const WritePlan* plan) {
  return plan && (plan->words & Only(Word::kNano));
}

class PlansByOffset {
 public:
  template<typename MakePlan>
  const WritePlan* Get(int64_t offset, MakePlan&& make_plan) {
    auto it = absl::c_find_if(
      _plans, [&](const OffsetPlan& known) { return known.offset == offset; });
    if (it == _plans.end()) {
      _plans.push_front({offset, make_plan()});
      it = _plans.begin();
    }
    return it->plan ? &*it->plan : nullptr;
  }

 private:
  struct OffsetPlan {
    int64_t offset;
    std::optional<WritePlan> plan;
  };

  std::forward_list<OffsetPlan> _plans;
};

using RowList = std::array<uint16_t, kMaxRows>;

inline constexpr RowList kAllRows = [] {
  RowList rows;
  std::iota(rows.begin(), rows.end(), uint16_t{0});
  return rows;
}();

template<typename Same, typename Write>
void ForEachGroup(std::span<uint16_t> rows, Same&& same, Write&& write) {
  RowList group;
  while (!rows.empty()) {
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
  }
}

class RowWriter {
 public:
  explicit RowWriter(duckdb::ArenaAllocator& heap) : _heap{heap} {}

  template<typename WriteRow>
  void Write(const WritePlan* plan, size_t rows, duckdb::string_t* out,
             WriteRow&& write_row) {
    WriteMoments(plan, moments, rows, out, write_row);
  }

  template<typename WriteRow>
  void WriteGroup(const WritePlan* plan, size_t rows,
                  std::span<const uint16_t> group, duckdb::string_t* out,
                  WriteRow&& write_row) {
    if (group.size() == rows) {
      Write(plan, rows, out, write_row);
      return;
    }
    for (size_t i = 0; i < group.size(); ++i) {
      _group.micros[i] = moments.micros[group[i]];
    }
    if (NeedsNanos(plan)) {
      for (size_t i = 0; i < group.size(); ++i) {
        _group.nanos[i] = moments.nanos[group[i]];
      }
    }
    WriteMoments(plan, _group, group.size(), _group_texts.data(),
                 [&](size_t i) { return write_row(group[i]); });
    for (size_t i = 0; i < group.size(); ++i) {
      out[group[i]] = _group_texts[i];
    }
  }

  void WriteEach(std::span<const WritePlan* const> plans, const RowList& rows,
                 duckdb::string_t* out);

  Moments moments;

 private:
  template<typename WriteRow>
  void WriteMoments(const WritePlan* plan, Moments& times, size_t rows,
                    duckdb::string_t* out, WriteRow&& write_row) {
    auto irregular = kAllRows;
    size_t irregular_count = rows;
    if (plan) {
      irregular_count =
        TakeIrregular(*plan, std::span{times.micros.data(), rows}, irregular);
      WriteRegular(*plan, times, rows, out);
    }
    for (const auto row : std::span{irregular}.first(irregular_count)) {
      out[row] = write_row(row);
    }
  }

  static size_t TakeIrregular(const WritePlan& plan, std::span<int64_t> walls,
                              RowList& irregular);
  void WriteRegular(const WritePlan& plan, Moments& times, size_t rows,
                    duckdb::string_t* out);

  duckdb::ArenaAllocator& _heap;
  RowWords _words;
  Moments _group;
  std::array<duckdb::string_t, kMaxRows> _group_texts;
};

template<typename T>
IRS_FORCE_INLINE inline int64_t MicrosOf(T value) {
  if constexpr (std::is_same_v<T, duckdb::date_t>) {
    return IsDayOfFourDigitYear(value.days) ? value.days * kMicrosPerDay
                                            : kLastMicros + 1;
  } else if constexpr (std::is_same_v<T, duckdb::interval_t>) {
    return value.micros;
  } else if constexpr (std::is_same_v<T, duckdb::dtime_t>) {
    return value.value;
  } else if constexpr (T::PRECISION == kMicrosPerSecond) {
    return value.value;
  } else {
    return value.IsFinite() ? duckdb::DateTrunc::ToMicros(value).value
                            : value.value;
  }
}

template<typename T>
inline constexpr bool kHasNanos = std::is_same_v<T, duckdb::timestamp_ns_t> ||
                                  std::is_same_v<T, duckdb::timestamp_tz_ns_t>;

template<typename T>
IRS_FORCE_INLINE inline uint32_t NanosOf(T value) {
  return value.IsFinite()
           ? static_cast<uint32_t>(
               static_cast<uint64_t>(value.value) -
               static_cast<uint64_t>(duckdb::DateTrunc::ToMicros(value).value) *
                 1000)
           : 0;
}

struct BatchRows {
  size_t operator[](size_t i) const { return picked ? picked[i] : first + i; }

  size_t count = 0;
  size_t first = 0;
  const uint32_t* picked = nullptr;
};

template<typename T, typename WriteBatch>
void WriteVector(const duckdb::Vector& source, size_t rows,
                 duckdb::Vector& result, bool needs_nanos,
                 WriteBatch&& write_batch,
                 const duckdb::UnifiedVectorFormat* formats = nullptr) {
  static constexpr size_t kMaskRows = duckdb::ValidityMask::BITS_PER_VALUE;
  duckdb::UnifiedVectorFormat input;
  source.ToUnifiedFormat(input);
  const auto* const values = duckdb::UnifiedVectorFormat::GetData<T>(input);
  auto* const out =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  validity.CopySel(input.validity, *input.sel, 0, 0, rows);
  if (formats && !formats->validity.CannotHaveNull()) {
    for (size_t row = 0; row < rows; ++row) {
      if (!formats->validity.RowIsValid(formats->sel->get_index(row))) {
        validity.SetInvalid(row);
      }
    }
  }
  const bool is_dense = validity.CannotHaveNull();
  const auto* const picked = input.sel->data();
  RowWriter writer{duckdb::StringVector::GetStringAllocator(result)};
  auto& [micros, nanos] = writer.moments;
  if (!kHasNanos<T> && needs_nanos) {
    nanos.fill(0);
  }
  std::array<T, kMaxRows> packed;
  std::array<uint32_t, kMaxRows> packed_rows;
  std::array<duckdb::string_t, kMaxRows> packed_texts;
  for (size_t begin = 0; begin < rows;) {
    BatchRows batch{.first = begin};
    if (is_dense) {
      batch.count = std::min(kMaxRows, rows - begin);
      for (size_t i = 0; picked && i < batch.count; ++i) {
        packed[i] = values[picked[begin + i]];
      }
      begin += batch.count;
    } else {
      batch.picked = packed_rows.data();
      for (; begin < rows && batch.count + kMaskRows <= kMaxRows;
           begin += kMaskRows) {
        auto valid = validity.GetValidityEntry(begin / kMaskRows);
        if (rows - begin < kMaskRows) {
          valid &= (uint64_t{1} << (rows - begin)) - 1;
        }
        for (; valid != 0; valid &= valid - 1) {
          const size_t row = begin + std::countr_zero(valid);
          packed[batch.count] = values[picked ? picked[row] : row];
          packed_rows[batch.count++] = static_cast<uint32_t>(row);
        }
      }
      if (batch.count == 0) {
        return;
      }
    }
    const auto* const batch_values =
      is_dense && !picked ? values + batch.first : packed.data();
    for (size_t i = 0; i < batch.count; ++i) {
      micros[i] = MicrosOf(batch_values[i]);
    }
    if constexpr (kHasNanos<T>) {
      for (size_t i = 0; needs_nanos && i < batch.count; ++i) {
        nanos[i] = NanosOf(batch_values[i]);
      }
    }
    write_batch(writer, batch_values, batch,
                is_dense ? out + batch.first : packed_texts.data());
    for (size_t i = 0; !is_dense && i < batch.count; ++i) {
      out[packed_rows[i]] = packed_texts[i];
    }
  }
}

template<typename T, typename Format, typename ToLocal, typename PlanOf,
         typename WriteRow>
void WriteByFormats(const duckdb::Vector& source, const duckdb::Vector& formats,
                    size_t rows, duckdb::Vector& result,
                    FormatCache<Format>& cache, ToLocal&& to_local,
                    PlanOf&& plan_of, WriteRow&& write_row) {
  duckdb::UnifiedVectorFormat texts;
  formats.ToUnifiedFormat(texts);
  const auto* const all_texts =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(texts);
  auto chunk = cache.StartChunk();
  auto* const constant =
    formats.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR &&
        !duckdb::ConstantVector::IsNull(formats)
      ? chunk.Get(*all_texts).format
      : nullptr;
  const bool needs_nanos = !constant || constant->has_nanos;
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  std::array<int64_t, kMaxRows> offsets{};
  const auto write_batch = [&](RowWriter& writer, const T* values,
                               BatchRows batch, duckdb::string_t* out) {
    const auto count = batch.count;
    auto& [micros, nanos] = writer.moments;
    const bool one_offset =
      to_local(std::span{micros.data(), count}, offsets.data());
    const auto write = [&](size_t i, const Format* format) {
      const std::optional<duckdb::string_t> text = write_row(
        values[i], duckdb::Value::IsFinite(values[i]) ? format : nullptr,
        offsets[i]);
      if (!text) {
        validity.SetInvalid(batch[i]);
      }
      return text.value_or(duckdb::string_t{});
    };
    auto row_list = kAllRows;
    const auto all_rows = std::span{row_list}.first(count);
    auto* only_format = constant;
    std::array<const duckdb::string_t*, kMaxRows> batch_texts;
    if (!constant) {
      for (size_t i = 0; i < count; ++i) {
        batch_texts[i] = all_texts + texts.sel->get_index(batch[i]);
      }
      const auto& first = *batch_texts[0];
      if (count > 1 && duckdb::Value::IsFinite(values[0]) &&
          absl::c_all_of(std::span{batch_texts}.first(count),
                         [&](const auto* text) { return *text == first; })) {
        only_format = chunk.Get(first).format;
      }
    }
    if (only_format) {
      const auto write_group = [&](std::span<const uint16_t> group) {
        writer.WriteGroup(plan_of(*only_format, offsets[group.front()]), count,
                          group, out,
                          [&](size_t i) { return write(i, only_format); });
      };
      if (one_offset || !only_format->has_offset) {
        write_group(all_rows);
        return;
      }
      ForEachGroup(
        all_rows, [&](size_t a, size_t b) { return offsets[a] == offsets[b]; },
        write_group);
      return;
    }
    std::array<const WritePlan*, kMaxRows> plans;
    size_t planned = 0;
    for (size_t i = 0; i < count; ++i) {
      const auto wall = micros[i];
      typename FormatCache<Format>::Found found;
      const WritePlan* plan = nullptr;
      if (IsWithin(wall, kFirstMicros, kLastMicros) ||
          duckdb::Value::IsFinite(values[i])) {
        found = chunk.Get(*batch_texts[i]);
        plan = found.is_kept ? plan_of(*found.format, offsets[i]) : nullptr;
      }
      if (plan && IsWithin(wall, plan->first, plan->last)) {
        micros[planned] = wall;
        nanos[planned] = nanos[i];
        plans[planned] = plan;
        row_list[planned++] = static_cast<uint16_t>(i);
        continue;
      }
      out[i] = write(i, found.format);
    }
    writer.WriteEach(std::span{plans}.first(planned), row_list, out);
  };
  WriteVector<T>(source, rows, result, needs_nanos, write_batch, &texts);
}

}  // namespace irs::civil
