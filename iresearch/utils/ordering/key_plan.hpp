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

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/utils/ordering/key_bits.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/text_words.hpp"
#include "iresearch/utils/ordering/tuning.hpp"

namespace irs::ordering {

template<typename Source>
struct KeyPart {
  Source source;
  WordRange range;
  uint64_t flip = 0;
  size_t shared = 0;
  bool is_text = false;
  bool nulls_first = false;
};

template<typename Values>
class KeyPlan {
 public:
  using Source = typename Values::Source;

  KeyPlan(Values values, std::span<const KeyPart<Source>> parts)
    : _values{std::move(values)} {
    std::vector<WordRange> ranges;
    std::vector<Source> sources;
    for (const KeyPart<Source>& part : parts) {
      if (!part.is_text) {
        ranges.push_back(part.range);
        sources.push_back(part.source);
        continue;
      }
      AddPacked(ranges, sources);
      _steps.push_back({
        .text = part.source,
        .flip = part.flip,
        .null_word = part.nulls_first ? 0 : ~uint64_t{0},
        .shared = part.shared,
        .is_text = true,
      });
    }
    AddPacked(ranges, sources);
    if (_steps.empty()) {
      _steps.push_back({});
    }
  }

  class Rows {
   public:
    explicit Rows(const KeyPlan& plan) : _plan{&plan} {}

    void Load(WordRow* items, size_t n, size_t depth) const {
      _plan->LoadWords(items, n, depth);
    }

    bool Prefetches(size_t depth) const {
      return _plan->_steps[StepOf(depth)].is_text;
    }

    void Prefetch(const WordRow* items, size_t n, size_t depth) const {
      _plan->PrefetchWords(items, n, depth);
    }

    uint64_t Word(uint64_t row, size_t depth) const {
      WordRow item{0, row};
      Load(&item, 1, depth);
      return item.word;
    }

    size_t Next(const WordRow& item, size_t depth) const {
      return _plan->GoesOn(item.word, depth) ? depth + kTextStep
                                             : DepthOf(StepOf(depth) + 1);
    }

    bool LastForAll(size_t depth) const {
      return IsLastStep(depth) && !_plan->_steps.back().is_text;
    }

    bool Last(const WordRow& item, size_t depth) const {
      return IsLastStep(depth) && !_plan->GoesOn(item.word, depth);
    }

    size_t SharedDepth(const WordRow* items, size_t n, size_t depth) const {
      const Step& step = _plan->_steps[StepOf(depth)];
      if (!step.is_text) {
        return depth;
      }
      const size_t known = step.BytesAt(depth);
      const std::string_view first = _plan->TextOf(step, items[0].row);
      size_t shared = first.size();
      for (size_t i = 1; i < n && shared > known; ++i) {
        const std::string_view text = _plan->TextOf(step, items[i].row);
        shared = SharedBytes(first, text, known, std::min(shared, text.size()));
      }
      return shared > known ? depth + shared - known : depth;
    }

    size_t CloserDepth(const WordRow& item, uint64_t varying, size_t n,
                       size_t depth) const {
      if (std::bit_width(varying) >=
            tuning::kTextBitsPerRowBit * std::bit_width(n) ||
          !_plan->GoesOn(item.word, depth)) {
        return depth;
      }
      const size_t shared = static_cast<size_t>(std::countl_zero(varying)) / 8;
      const uint64_t word = item.word ^ _plan->_steps[StepOf(depth)].flip;
      return depth + std::min(shared, BytesBeforeZero(word));
    }

    std::string_view Text(uint64_t row, size_t depth) const {
      return _plan->TextOf(_plan->_steps[StepOf(depth)], row);
    }

    bool Less(const WordRow& lhs, const WordRow& rhs, size_t depth) const {
      return Less(lhs, *this, rhs, depth);
    }

    template<typename Other>
    bool Less(WordRow lhs, const Other& other, WordRow rhs,
              size_t depth) const {
      while (true) {
        if (_plan->GoesOn(lhs.word, depth)) {
          const size_t known =
            _plan->_steps[StepOf(depth)].BytesAt(depth) + kTextStep;
          const int order =
            Text(lhs.row, depth)
              .substr(known)
              .compare(other.Text(rhs.row, depth).substr(known));
          if (order != 0) {
            return (order < 0) != (_plan->_steps[StepOf(depth)].flip != 0);
          }
        }
        if (IsLastStep(depth)) {
          return false;
        }
        depth = DepthOf(StepOf(depth) + 1);
        Load(&lhs, 1, depth);
        other.Load(&rhs, 1, depth);
        if (lhs.word != rhs.word) {
          return lhs.word < rhs.word;
        }
      }
    }

   private:
    bool IsLastStep(size_t depth) const {
      return StepOf(depth) + 1 == _plan->_steps.size();
    }

    const KeyPlan* _plan;
  };

  using Keys = CachedWord<Rows>;

  Keys SortKeys() const { return Keys{Rows{*this}}; }

  bool StartsPacked() const { return !_steps.front().is_text; }
  const Source& StartText() const { return _steps.front().text; }
  size_t SharedStart() const { return _steps.front().shared; }

  template<typename Visit>
  void VisitStart(Visit visit) const {
    const Step& step = _steps.front();
    for (size_t at = step.begin; at < step.end; ++at) {
      visit(_fields[at].source, _fields[at].bits);
    }
  }

  template<typename WordsOf>
  void LoadPacked(WordRow* items, size_t n, WordsOf words_of) const {
    LoadFields(_steps.front(), items, n, words_of);
  }

  void LoadFromMemory(WordRow* items, size_t n) const {
    constexpr size_t kAtOnce = 64;
    if (!_steps.front().is_text) {
      return LoadWords(items, n, 0);
    }
    for (size_t begin = 0; begin < n; begin += kAtOnce) {
      const size_t count = std::min(n - begin, kAtOnce);
      PrefetchWords(items + begin, count, 0);
      LoadWords(items + begin, count, 0);
    }
  }

  void PrefetchWords(const WordRow* items, size_t n, size_t depth) const {
    const Step& step = _steps[StepOf(depth)];
    if (!step.is_text) {
      return;
    }
    constexpr size_t kLine = 64;
    const size_t at = step.BytesAt(depth);
    for (size_t i = 0; i < n; ++i) {
      const std::string_view text = TextOf(step, items[i].row);
      __builtin_prefetch(text.data() + std::min(at, text.size()));
      __builtin_prefetch(text.data() + std::min(at + kLine, text.size()));
    }
  }

 private:
  static constexpr uint32_t kShift = 32;
  static constexpr size_t kWithin = (size_t{1} << kShift) - 1;

  struct Field {
    KeyBits::Field bits;
    Source source;
  };

  struct Step {
    Source text{};
    uint64_t flip = 0;
    uint64_t null_word = 0;
    size_t shared = 0;
    size_t begin = 0;
    size_t end = 0;
    bool is_text = false;

    size_t BytesAt(size_t depth) const { return shared + (depth & kWithin); }
  };

  static size_t StepOf(size_t depth) { return depth >> kShift; }
  static size_t DepthOf(size_t step) { return step << kShift; }

  void AddPacked(std::vector<WordRange>& ranges, std::vector<Source>& sources) {
    const KeyBits bits{ranges, 64};
    for (size_t level = 0; level < bits.Levels(); ++level) {
      const size_t begin = _fields.size();
      for (const KeyBits::Field& field : bits.Level(level)) {
        _fields.push_back({field, sources[field.word]});
      }
      if (_fields.size() != begin) {
        _steps.push_back({.begin = begin, .end = _fields.size()});
      }
    }
    ranges.clear();
    sources.clear();
  }

  void LoadWords(WordRow* items, size_t n, size_t depth) const {
    const Step& step = _steps[StepOf(depth)];
    if (step.is_text) {
      const size_t at = step.BytesAt(depth);
      if (at == 0) {
        LoadTexts(step, items, n, FirstTextWord);
      } else {
        LoadTexts(step, items, n, [at](const void* string) {
          return TextWord(TextAt(string), at);
        });
      }
      return;
    }
    LoadFields(step, items, n, [&](const Source& source, auto use) {
      _values.With(source, [&](auto word_of) {
        use([&, word_of](size_t i) { return word_of(items[i].row); });
      });
    });
  }

  template<typename WordsOf>
  void LoadFields(const Step& step, WordRow* items, size_t n,
                  WordsOf words_of) const {
    if (step.begin == step.end) {
      for (size_t i = 0; i < n; ++i) {
        items[i].word = 0;
      }
      return;
    }
    const auto load = [&](size_t at, auto start) {
      const Field& field = _fields[at];
      words_of(field.source, [=, bits = field.bits](auto word_at) {
        for (size_t i = 0; i < n; ++i) {
          items[i].word = start(i) | bits.Of(word_at(i));
        }
      });
    };
    load(step.begin, [](size_t) { return uint64_t{0}; });
    for (size_t at = step.begin + 1; at < step.end; ++at) {
      load(at, [items](size_t i) { return items[i].word; });
    }
  }

  template<typename WordOf>
  void LoadTexts(const Step& step, WordRow* items, size_t n,
                 WordOf word_of) const {
    for (size_t i = 0; i < n; ++i) {
      const void* const string = _values.Text(step.text, items[i].row);
      items[i].word = string ? word_of(string) ^ step.flip : step.null_word;
    }
  }

  std::string_view TextOf(const Step& step, uint64_t row) const {
    const void* const string = _values.Text(step.text, row);
    return string ? TextAt(string) : std::string_view{};
  }

  bool GoesOn(uint64_t word, size_t depth) const {
    const Step& step = _steps[StepOf(depth)];
    return step.is_text && ((word ^ step.flip) & 0xFF) == kTextGoesOn;
  }

  Values _values;
  std::vector<Field> _fields;
  std::vector<Step> _steps;
};

}  // namespace irs::ordering
