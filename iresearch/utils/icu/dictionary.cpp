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

// The tries and the dictionary break engines are ports of ICU 78.3
// (bytestrie.cpp, ucharstrie.cpp, dictionarydata.cpp, dictbe.cpp,
// rbbi_cache.cpp). Copyright (C) 2016 and later: Unicode, Inc. and others.
// License & terms of use: http://www.unicode.org/copyright.html

#include "iresearch/utils/icu/dictionary.hpp"

#include <algorithm>
#include <limits>

#include "iresearch/utils/icu/normalizer.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/sync/lazy.hpp"

namespace duckdb {
namespace text {
namespace {

struct BytesEncoding {
  using Unit = uint8_t;
  static constexpr int32_t MIN_LINEAR_MATCH = 0x10;
  static constexpr int32_t MIN_VALUE_LEAD = 0x20;
  static constexpr int32_t VALUE_IS_FINAL = 1;

  //! A number of one to five bytes, whose first one says how many follow it
  template<int32_t ONE, int32_t TWO, int32_t THREE, int32_t FOUR>
  static int32_t ReadNumber(const uint8_t*& pos, int32_t lead) {
    if (lead < TWO) {
      return lead - ONE;
    }
    if (lead < THREE) {
      return ((lead - TWO) << 8) | *pos++;
    }
    auto number = static_cast<uint32_t>(lead < FOUR ? lead - THREE : *pos++);
    for (auto more = lead > FOUR ? 3 : 2; more > 0; more--) {
      number = (number << 8) | *pos++;
    }
    return static_cast<int32_t>(number);
  }
  static int32_t ReadValue(const uint8_t*& pos) {
    const int32_t lead = *pos++ >> 1;
    return ReadNumber<0x10, 0x51, 0x6C, 0x7E>(pos, lead);
  }
  static int32_t ReadDelta(const uint8_t*& pos) {
    const int32_t lead = *pos++;
    return ReadNumber<0, 0xC0, 0xF0, 0xFE>(pos, lead);
  }
  static int32_t GetValue(const uint8_t* pos) { return ReadValue(pos); }
  //! The node behind a value
  static int32_t SkipValue(const uint8_t*& pos) {
    ReadValue(pos);
    return *pos++;
  }
};

struct UCharsEncoding {
  using Unit = uint16_t;
  static constexpr int32_t MIN_LINEAR_MATCH = 0x30;
  static constexpr int32_t MIN_VALUE_LEAD = 0x40;
  static constexpr int32_t VALUE_IS_FINAL = 0x8000;

  //! A number of one to three units, whose first one says how many follow it
  template<int32_t TWO, int32_t THREE>
  static int32_t ReadNumber(const uint16_t*& pos, int32_t lead) {
    if (lead < TWO) {
      return lead;
    }
    const int32_t high = lead < THREE ? lead - TWO : *pos++;
    return (high << 16) | *pos++;
  }
  static int32_t ReadValue(const uint16_t*& pos) {
    const int32_t lead = *pos++ & 0x7FFF;
    return ReadNumber<0x4000, 0x7FFF>(pos, lead);
  }
  static int32_t ReadDelta(const uint16_t*& pos) {
    const int32_t lead = *pos++;
    return ReadNumber<0xFC00, 0xFFFF>(pos, lead);
  }
  //! A value that is not final shares its first unit with the node behind it
  static int32_t ReadNodeValue(const uint16_t*& pos) {
    const int32_t lead = *pos++;
    if (lead < 0x4040) {
      return (lead >> 6) - 1;
    }
    const int32_t high =
      lead < 0x7FC0 ? ((lead & 0x7FC0) - 0x4040) >> 6 : *pos++;
    return (high << 16) | *pos++;
  }
  static int32_t GetValue(const uint16_t* pos) {
    return *pos & VALUE_IS_FINAL ? ReadValue(pos) : ReadNodeValue(pos);
  }
  static int32_t SkipValue(const uint16_t*& pos) {
    const int32_t node = *pos & (MIN_VALUE_LEAD - 1);
    ReadNodeValue(pos);
    return node;
  }
};

//! A position in a trie whose nodes are branches, runs of units that follow one
//! another, and values in front of both
template<typename ENCODING>
class DictionaryTrie {
 public:
  using Unit = typename ENCODING::Unit;

  explicit DictionaryTrie(const Unit* units) : position(units) {}

  //! Moves on by a unit, which is possible until a result says that nothing
  //! follows
  TrieResult Next(int32_t unit) {
    if (run_length >= 0) {
      return MatchRun(position, run_length, unit);
    }
    auto pos = position;
    int32_t node = *pos;
    if (node >= ENCODING::MIN_VALUE_LEAD) {
      node = ENCODING::SkipValue(pos);
    } else {
      ++pos;
    }
    return node < ENCODING::MIN_LINEAR_MATCH
             ? MatchBranch(pos, node, unit)
             : MatchRun(pos, node - ENCODING::MIN_LINEAR_MATCH, unit);
  }
  int32_t GetValue() const { return ENCODING::GetValue(position); }

 private:
  static constexpr int32_t MAX_LINEAR_BRANCH = 5;

  TrieResult StopAt(const Unit* pos) {
    position = pos;
    const int32_t node = *pos;
    if (node < ENCODING::MIN_VALUE_LEAD) {
      return TrieResult::NO_VALUE;
    }
    return node & ENCODING::VALUE_IS_FINAL ? TrieResult::FINAL_VALUE
                                           : TrieResult::INTERMEDIATE_VALUE;
  }
  //! The run goes on for the given number of units after the one that is
  //! matched
  TrieResult MatchRun(const Unit* pos, int32_t length, int32_t unit) {
    if (unit != *pos++) {
      return TrieResult::NO_MATCH;
    }
    run_length = length - 1;
    if (length == 0) {
      return StopAt(pos);
    }
    position = pos;
    return TrieResult::NO_VALUE;
  }
  TrieResult MatchBranch(const Unit* pos, int32_t length, int32_t unit) {
    if (length == 0) {
      length = *pos++;
    }
    ++length;
    while (length > MAX_LINEAR_BRANCH) {
      if (unit < *pos++) {
        length >>= 1;
        const auto delta = ENCODING::ReadDelta(pos);
        pos += delta;
      } else {
        length -= length >> 1;
        ENCODING::ReadDelta(pos);
      }
    }
    for (; length > 1; --length) {
      if (unit == *pos++) {
        if (!(*pos & ENCODING::VALUE_IS_FINAL)) {
          const auto delta = ENCODING::ReadValue(pos);
          pos += delta;
        }
        return StopAt(pos);
      }
      ENCODING::ReadValue(pos);
    }
    return unit == *pos ? StopAt(pos + 1) : TrieResult::NO_MATCH;
  }

  const Unit* position;
  //! How many units of a run are left, or a negative number at a node
  int32_t run_length = -1;
};

//! Follows a text through a dictionary for as long as a word can still match,
//! and returns how many code points that took. `next` provides the unit of the
//! next one until the text ends, and `found` gets the trie and the code points
//! of every word on the way.
template<typename ENCODING, typename NEXT, typename FOUND>
int32_t MatchWords(const uint8_t* dictionary, NEXT&& next, FOUND&& found) {
  DictionaryTrie<ENCODING> trie(
    reinterpret_cast<const typename ENCODING::Unit*>(dictionary));
  int32_t code_points = 0;
  int32_t unit;
  while (next(unit)) {
    const auto result = trie.Next(unit);
    ++code_points;
    if (TrieHasValue(result)) {
      found(trie, code_points);
    }
    if (!TrieHasNext(result)) {
      break;
    }
  }
  return code_points;
}

}  // namespace

void EngineText::Load(const uint8_t* data, size_t size, size_t start,
                      size_t end, BreakUnits units) {
  chars.clear();
  native.clear();
  bytes.clear();
  size_t position = start;
  int32_t current = 0;
  auto decode = [&] {
    bytes.push_back(position);
    native.push_back(current);
    auto before = position;
    auto c = irs::utf8_utils::DecodeReplacing(data, size, position);
    chars.push_back(c);
    current +=
      units == BreakUnits::UTF8
        ? static_cast<int32_t>(position - before)
        : static_cast<int32_t>(irs::utf8_utils::Utf16LengthFromChar32(c));
  };
  while (position < end) {
    decode();
  }
  limit = chars.size();
  if (position < size) {
    decode();
  }
  count = chars.size();
  bytes.push_back(position);
  native.push_back(current);
  index = 0;
}

size_t EngineText::Find(int32_t position) const {
  auto entry = std::upper_bound(
    native.begin(), native.begin() + static_cast<int64_t>(count) + 1, position);
  if (entry == native.begin()) {
    return 0;
  }
  return static_cast<size_t>(entry - native.begin()) - 1;
}

void EngineText::SetNativeIndex(int32_t position) { index = Find(position); }

void EngineText::MoveIndex32(int32_t delta) {
  auto target = static_cast<int64_t>(index) + delta;
  index = static_cast<size_t>(std::max<int64_t>(
    0, std::min<int64_t>(target, static_cast<int64_t>(count))));
}

size_t EngineText::ByteOffset(int32_t position) const {
  return bytes[Find(position)];
}

namespace {

constexpr uint32_t DICTIONARY_BLOCK_MASK = 0x1FFFFF;

const uint8_t* LoadDictionary(BreakDictionaryId id) {
  static irs::Lazy<const uint8_t*> loaded[5];
  const auto index = static_cast<size_t>(id);
  return loaded[index].Get(
    [&] { return LoadUnit(text_units[break_dictionaries[index].unit]).data; });
}

//! The dictionary of a script that has a block of its own, in which every code
//! point is a byte: its offset in the block
struct BlockDictionary {
  explicit BlockDictionary(BreakDictionaryId id)
    : trie(LoadDictionary(id)),
      block_start(static_cast<int32_t>(
        break_dictionaries[static_cast<size_t>(id)].transform &
        DICTIONARY_BLOCK_MASK)) {}

  int32_t UnitOf(int32_t c) const {
    if (c == 0x200C) {
      return 0xFE;
    }
    const auto offset = c - block_start;
    return c == 0x200D || offset < 0 || offset > 0xFD ? 0xFF : offset;
  }

  const uint8_t* trie;
  int32_t block_start;
};

struct CodePointSet {
  const CodePointRange* ranges;
  uint32_t count;

  bool Contains(int32_t c) const {
    return c >= 0 && RangesContain(ranges, count, static_cast<uint32_t>(c));
  }
};

struct SoutheastAsianEngine {
  BreakDictionaryId dictionary;
  CodePointSet word;
  CodePointSet marks;
  CodePointSet end_word;
  CodePointSet begin_word;
  bool thai;
};

const SoutheastAsianEngine& GetEngine(BreakDictionaryId id) {
  static const SoutheastAsianEngine engines[] = {
    {BreakDictionaryId::CJ, {}, {}, {}, {}, false},
    {BreakDictionaryId::THAI,
     {break_engine_thai_word, break_engine_thai_word_count},
     {break_engine_thai_marks, break_engine_thai_marks_count},
     {break_engine_thai_end_word, break_engine_thai_end_word_count},
     {break_engine_thai_begin_word, break_engine_thai_begin_word_count},
     true},
    {BreakDictionaryId::LAO,
     {break_engine_lao_word, break_engine_lao_word_count},
     {break_engine_lao_marks, break_engine_lao_marks_count},
     {break_engine_lao_end_word, break_engine_lao_end_word_count},
     {break_engine_lao_begin_word, break_engine_lao_begin_word_count},
     false},
    {BreakDictionaryId::BURMESE,
     {break_engine_burmese_word, break_engine_burmese_word_count},
     {break_engine_burmese_marks, break_engine_burmese_marks_count},
     {break_engine_burmese_end_word, break_engine_burmese_end_word_count},
     {break_engine_burmese_begin_word, break_engine_burmese_begin_word_count},
     false},
    {BreakDictionaryId::KHMER,
     {break_engine_khmer_word, break_engine_khmer_word_count},
     {break_engine_khmer_marks, break_engine_khmer_marks_count},
     {break_engine_khmer_end_word, break_engine_khmer_end_word_count},
     {break_engine_khmer_begin_word, break_engine_khmer_begin_word_count},
     false},
  };
  return engines[static_cast<size_t>(id)];
}

constexpr int32_t LOOKAHEAD = 3;
constexpr int32_t ROOT_COMBINE_THRESHOLD = 3;
constexpr int32_t PREFIX_COMBINE_THRESHOLD = 3;
constexpr int32_t MIN_WORD_SPAN = 4;
constexpr int32_t POSSIBLE_WORD_LIST_MAX = 20;
constexpr int32_t THAI_PAIYANNOI = 0x0E2F;
constexpr int32_t THAI_MAIYAMOK = 0x0E46;

bool IsThaiSuffix(int32_t c) {
  return c == THAI_PAIYANNOI || c == THAI_MAIYAMOK;
}

class PossibleWord {
 public:
  int32_t Candidates(EngineText& text, const BlockDictionary& dictionary,
                     int32_t range_end) {
    int32_t start = text.NativeIndex();
    if (start != offset) {
      offset = start;
      count = 0;
      prefix = MatchWords<BytesEncoding>(
        dictionary.trie,
        [&](int32_t& unit) {
          if (text.NativeIndex() >= range_end) {
            return false;
          }
          const auto c = text.Next32();
          unit = dictionary.UnitOf(c);
          return c >= 0;
        },
        [&](const auto&, int32_t code_points) {
          if (count < POSSIBLE_WORD_LIST_MAX) {
            cu_lengths[count] = text.NativeIndex() - start;
            cp_lengths[count] = code_points;
            count++;
          }
        });
      if (count <= 0) {
        text.SetNativeIndex(start);
      }
    }
    if (count > 0) {
      text.SetNativeIndex(start + cu_lengths[count - 1]);
    }
    current = count - 1;
    mark = current;
    return count;
  }
  int32_t AcceptMarked(EngineText& text) {
    text.SetNativeIndex(offset + cu_lengths[mark]);
    return cu_lengths[mark];
  }
  bool BackUp(EngineText& text) {
    if (current > 0) {
      text.SetNativeIndex(offset + cu_lengths[--current]);
      return true;
    }
    return false;
  }
  int32_t LongestPrefix() const { return prefix; }
  void MarkCurrent() { mark = current; }
  int32_t MarkedCpLength() const { return cp_lengths[mark]; }

 private:
  int32_t count = 0;
  int32_t prefix = 0;
  int32_t offset = -1;
  int32_t mark = 0;
  int32_t current = 0;
  int32_t cu_lengths[POSSIBLE_WORD_LIST_MAX] = {};
  int32_t cp_lengths[POSSIBLE_WORD_LIST_MAX] = {};
};

}  // namespace

int32_t DictionaryEngines::DivideSoutheastAsian(BreakDictionaryId id,
                                                EngineText& text,
                                                int32_t range_start,
                                                int32_t range_end,
                                                std::vector<int32_t>& breaks) {
  auto& engine = GetEngine(id);
  BlockDictionary dictionary(id);
  if (engine.thai) {
    text.SetNativeIndex(range_start);
    text.MoveIndex32(MIN_WORD_SPAN);
    if (text.NativeIndex() >= range_end) {
      return 0;
    }
    text.SetNativeIndex(range_start);
  } else if (range_end - range_start < MIN_WORD_SPAN) {
    return 0;
  }

  uint32_t words_found = 0;
  int32_t cp_word_length = 0;
  int32_t cu_word_length = 0;
  int32_t current;
  PossibleWord words[LOOKAHEAD];

  text.SetNativeIndex(range_start);
  while ((current = text.NativeIndex()) < range_end) {
    cp_word_length = 0;
    cu_word_length = 0;

    auto& word = words[words_found % LOOKAHEAD];
    int32_t candidates = word.Candidates(text, dictionary, range_end);
    if (candidates == 1) {
      cu_word_length = word.AcceptMarked(text);
      cp_word_length = word.MarkedCpLength();
      words_found += 1;
    } else if (candidates > 1) {
      bool found_best = text.NativeIndex() >= range_end;
      while (!found_best) {
        auto& second = words[(words_found + 1) % LOOKAHEAD];
        if (second.Candidates(text, dictionary, range_end) > 0) {
          word.MarkCurrent();
          if (text.NativeIndex() >= range_end) {
            break;
          }
          do {
            if (words[(words_found + 2) % LOOKAHEAD].Candidates(
                  text, dictionary, range_end)) {
              word.MarkCurrent();
              found_best = true;
              break;
            }
          } while (second.BackUp(text));
          if (found_best) {
            break;
          }
        }
        if (!word.BackUp(text)) {
          break;
        }
      }
      cu_word_length = word.AcceptMarked(text);
      cp_word_length = word.MarkedCpLength();
      words_found += 1;
    }

    int32_t uc = 0;
    if (text.NativeIndex() < range_end &&
        cp_word_length < ROOT_COMBINE_THRESHOLD) {
      auto& next = words[words_found % LOOKAHEAD];
      if (next.Candidates(text, dictionary, range_end) <= 0 &&
          (cu_word_length == 0 ||
           next.LongestPrefix() < PREFIX_COMBINE_THRESHOLD)) {
        int32_t remaining = range_end - (current + cu_word_length);
        int32_t chars = 0;
        for (;;) {
          int32_t pc_index = text.NativeIndex();
          int32_t pc = text.Next32();
          int32_t pc_size = text.NativeIndex() - pc_index;
          chars += pc_size;
          remaining -= pc_size;
          if (remaining <= 0) {
            break;
          }
          uc = text.Current32();
          if (engine.end_word.Contains(pc) && engine.begin_word.Contains(uc)) {
            int32_t candidate_count =
              words[(words_found + 1) % LOOKAHEAD].Candidates(text, dictionary,
                                                              range_end);
            text.SetNativeIndex(current + cu_word_length + chars);
            if (candidate_count > 0) {
              break;
            }
          }
        }
        if (cu_word_length <= 0) {
          words_found += 1;
        }
        cu_word_length += chars;
      } else {
        text.SetNativeIndex(current + cu_word_length);
      }
    }

    int32_t position;
    while ((position = text.NativeIndex()) < range_end &&
           engine.marks.Contains(text.Current32())) {
      text.Next32();
      cu_word_length += text.NativeIndex() - position;
    }

    if (engine.thai && text.NativeIndex() < range_end && cu_word_length > 0) {
      if (words[words_found % LOOKAHEAD].Candidates(text, dictionary,
                                                    range_end) <= 0 &&
          IsThaiSuffix(uc = text.Current32())) {
        if (uc == THAI_PAIYANNOI) {
          if (!IsThaiSuffix(text.Previous32())) {
            text.Next32();
            int32_t paiyannoi_index = text.NativeIndex();
            text.Next32();
            cu_word_length += text.NativeIndex() - paiyannoi_index;
            uc = text.Current32();
          } else {
            text.Next32();
          }
        }
        if (uc == THAI_MAIYAMOK) {
          if (text.Previous32() != THAI_MAIYAMOK) {
            text.Next32();
            int32_t maiyamok_index = text.NativeIndex();
            text.Next32();
            cu_word_length += text.NativeIndex() - maiyamok_index;
          } else {
            text.Next32();
          }
        }
      } else {
        text.SetNativeIndex(current + cu_word_length);
      }
    }

    if (cu_word_length > 0) {
      breaks.push_back(current + cu_word_length);
    }
  }

  if (!breaks.empty() && breaks.back() >= range_end) {
    breaks.pop_back();
    words_found -= 1;
  }
  return static_cast<int32_t>(words_found);
}

namespace {

constexpr uint32_t MAX_SNLP = 255;
constexpr int32_t MAX_KATAKANA_LENGTH = 8;
constexpr int32_t MAX_KATAKANA_GROUP_LENGTH = 20;
constexpr int32_t MAX_WORD_SIZE = 20;

uint32_t KatakanaCost(int32_t word_length) {
  static constexpr uint32_t COSTS[MAX_KATAKANA_LENGTH + 1] = {
    8192, 984, 408, 240, 204, 252, 300, 372, 480};
  return word_length > MAX_KATAKANA_LENGTH ? 8192 : COSTS[word_length];
}

bool IsKatakana(uint32_t c) {
  return (c >= 0x30A1 && c <= 0x30FE && c != 0x30FB) ||
         (c >= 0xFF66 && c <= 0xFF9F);
}

}  // namespace

int32_t DictionaryEngines::DivideCj(EngineText& text, int32_t range_start,
                                    int32_t range_end,
                                    std::vector<int32_t>& breaks) {
  if (range_start >= range_end) {
    return 0;
  }
  cj_chars.clear();
  cj_map.clear();
  text.SetNativeIndex(range_start);
  while (text.NativeIndex() < range_end) {
    auto position = text.NativeIndex();
    auto c = text.Next32();
    if (c < 0) {
      break;
    }
    cj_chars.push_back(static_cast<uint32_t>(c));
    cj_map.push_back(position);
  }
  cj_map.push_back(range_end);

  if (!Normalizer::IsNormalized(NormalizationForm::NFKC, cj_chars.data(),
                                cj_chars.size(), cj_normalized)) {
    cj_normalized.clear();
    cj_normalized_map.clear();
    size_t source = 0;
    while (source < cj_chars.size()) {
      auto fragment_start = source;
      cj_fragment.clear();
      for (;;) {
        cj_fragment.push_back(cj_chars[source]);
        source++;
        if (source == cj_chars.size() ||
            Normalizer::HasNfkcBoundaryBefore(cj_chars[source])) {
          break;
        }
      }
      Normalizer::Normalize(NormalizationForm::NFKC, cj_fragment.data(),
                            cj_fragment.size(), cj_fragment_normalized);
      cj_normalized.insert(cj_normalized.end(), cj_fragment_normalized.begin(),
                           cj_fragment_normalized.end());
      cj_normalized_map.resize(cj_normalized.size(), cj_map[fragment_start]);
    }
    cj_normalized_map.push_back(cj_map[cj_chars.size()]);
    std::swap(cj_chars, cj_normalized);
    std::swap(cj_map, cj_normalized_map);
  }

  auto code_points = static_cast<int32_t>(cj_chars.size());
  constexpr auto UNREACHED = std::numeric_limits<uint32_t>::max();
  cj_best.assign(static_cast<size_t>(code_points) + 1, UNREACHED);
  cj_best[0] = 0;
  cj_previous.assign(static_cast<size_t>(code_points) + 1, -1);
  cj_values.assign(static_cast<size_t>(code_points) + 1, 0);
  cj_lengths.assign(static_cast<size_t>(code_points) + 1, 0);
  const auto dictionary = LoadDictionary(BreakDictionaryId::CJ);

  bool previous_katakana = false;
  for (int32_t i = 0; i < code_points; ++i) {
    if (cj_best[i] == UNREACHED) {
      continue;
    }
    int32_t count = 0;
    int32_t next = i;
    int32_t word_size = 0;
    MatchWords<UCharsEncoding>(
      dictionary,
      [&](int32_t& unit) {
        if (next == code_points || word_size >= MAX_WORD_SIZE) {
          return false;
        }
        const auto c = cj_chars[next++];
        word_size +=
          static_cast<int32_t>(irs::utf8_utils::Utf16LengthFromChar32(c));
        unit = static_cast<int32_t>(c);
        return true;
      },
      [&](const auto& trie, int32_t length) {
        cj_values[count] = trie.GetValue();
        cj_lengths[count] = length;
        count++;
      });
    if ((count == 0 || cj_lengths[0] != 1) &&
        !Normalizer::IsHangulSyllable(cj_chars[i])) {
      cj_values[count] = MAX_SNLP;
      cj_lengths[count] = 1;
      count++;
    }
    for (int32_t j = 0; j < count; j++) {
      uint32_t cost = cj_best[i] + static_cast<uint32_t>(cj_values[j]);
      int32_t end = cj_lengths[j] + i;
      if (cost < cj_best[end]) {
        cj_best[end] = cost;
        cj_previous[end] = i;
      }
    }
    bool katakana = IsKatakana(cj_chars[i]);
    int32_t run_length = 1;
    if (!previous_katakana && katakana) {
      int32_t j = i + 1;
      while (j < code_points && run_length < MAX_KATAKANA_GROUP_LENGTH &&
             IsKatakana(cj_chars[j])) {
        j++;
        run_length++;
      }
      if (run_length < MAX_KATAKANA_GROUP_LENGTH) {
        uint32_t cost = cj_best[i] + KatakanaCost(run_length);
        if (cost < cj_best[i + run_length]) {
          cj_best[i + run_length] = cost;
          cj_previous[i + run_length] = i;
        }
      }
    }
    previous_katakana = katakana;
  }

  cj_boundaries.clear();
  if (cj_best[code_points] == UNREACHED) {
    cj_boundaries.push_back(code_points);
  } else {
    for (int32_t i = code_points; i > 0; i = cj_previous[i]) {
      cj_boundaries.push_back(i);
    }
  }
  if (breaks.empty() || breaks.back() < range_start) {
    cj_boundaries.push_back(0);
  }

  int32_t previous_position = -1;
  int32_t corrected = 0;
  for (auto boundary = cj_boundaries.rbegin(); boundary != cj_boundaries.rend();
       ++boundary) {
    int32_t position = cj_map[static_cast<size_t>(*boundary)];
    if (position > previous_position) {
      if (position != range_start) {
        breaks.push_back(position);
        corrected++;
      }
    }
    previous_position = position;
  }
  if (!breaks.empty() && breaks.back() == range_end) {
    breaks.pop_back();
    corrected--;
  }
  return corrected;
}

int32_t DictionaryEngines::FindBreaks(EngineText& text,
                                      const BreakCategoryTrie& categories,
                                      uint32_t dictionary_categories_start,
                                      std::vector<int32_t>& breaks) {
  static const CodePointSet cj{break_engine_cj_word,
                               break_engine_cj_word_count};
  static const BreakDictionaryId southeast_asian[] = {
    BreakDictionaryId::THAI, BreakDictionaryId::LAO, BreakDictionaryId::BURMESE,
    BreakDictionaryId::KHMER};

  auto category_of = [&](int32_t c) -> uint32_t {
    return c < 0 ? 0 : categories.Get(static_cast<uint32_t>(c));
  };
  int32_t range_end = text.NativeLimit();
  text.SetNativeIndex(0);
  int32_t c = text.Current32();
  uint32_t category = category_of(c);
  int32_t found = 0;

  for (;;) {
    int32_t current;
    while ((current = text.NativeIndex()) < range_end &&
           category < dictionary_categories_start) {
      text.Next32();
      c = text.Current32();
      category = category_of(c);
    }
    if (current >= range_end) {
      break;
    }

    auto span = [&](const CodePointSet& set) {
      int32_t end = text.NativeIndex();
      int32_t ch = text.Current32();
      while ((end = text.NativeIndex()) < range_end && set.Contains(ch)) {
        text.Next32();
        ch = text.Current32();
      }
      return end;
    };
    bool handled = false;
    for (auto id : southeast_asian) {
      auto& engine = GetEngine(id);
      if (engine.word.Contains(c)) {
        int32_t end = span(engine.word);
        found += DivideSoutheastAsian(id, text, current, end, breaks);
        text.SetNativeIndex(end);
        handled = true;
        break;
      }
    }
    if (!handled && cj.Contains(c)) {
      int32_t end = span(cj);
      found += DivideCj(text, current, end, breaks);
      text.SetNativeIndex(end);
      handled = true;
    }
    if (!handled) {
      auto script =
        FindScript(break_engine_unhandled, break_engine_unhandled_count,
                   static_cast<uint32_t>(c));
      text.Next32();
      int32_t ch = text.Current32();
      while (text.NativeIndex() < range_end && ch >= 0 &&
             FindScript(break_engine_unhandled, break_engine_unhandled_count,
                        static_cast<uint32_t>(ch)) == script) {
        text.Next32();
        ch = text.Current32();
      }
    }
    c = text.Current32();
    category = category_of(c);
  }
  return found;
}

}  // namespace text
}  // namespace duckdb
