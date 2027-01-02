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

#include "iresearch/utils/encoding/number_writer.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <numeric>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/encoding/best_width.hpp"
#include "iresearch/utils/encoding/bin_table.hpp"
#include "iresearch/utils/encoding/expand_runs.hpp"
#include "iresearch/utils/encoding/lane_bits.hpp"
#include "iresearch/utils/encoding/number_estimate.hpp"
#include "iresearch/utils/encoding/packed_block.hpp"
#include "iresearch/utils/encoding/sampling.hpp"
#include "iresearch/utils/hash/scatter.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::encoding {
namespace {

inline constexpr unsigned kDeepest = 4;
inline constexpr double kMissed = 1.1;
inline constexpr double kLeastGain = 1.03;

constexpr uint32_t Bit(NumberKind kind) noexcept {
  return 1U << static_cast<unsigned>(kind);
}

constexpr unsigned WidthOf(uint64_t value) noexcept {
  return static_cast<unsigned>(std::bit_width(value));
}

constexpr unsigned WordFor(unsigned bits) noexcept {
  return bits <= 8 ? 0 : bits <= 16 ? 1 : bits <= 32 ? 2 : 3;
}

template<typename U>
constexpr unsigned kWordOf = std::countr_zero(sizeof(U));

void PutVar(Buffer& out, uint64_t value) {
  WriteVarint(value, [&](byte_type b) { out.push_back(b); });
}

void PutHead(Buffer& out, NumberKind kind, unsigned word = 0,
             unsigned other = 0) {
  out.push_back(static_cast<byte_type>(static_cast<unsigned>(kind) | word << 4 |
                                       other << 6));
}

template<typename F>
IRS_FORCE_INLINE decltype(auto) WithWord(unsigned log2, F&& f) {
  switch (log2) {
    case 0:
      return f.template operator()<uint8_t>();
    case 1:
      return f.template operator()<uint16_t>();
    case 2:
      return f.template operator()<uint32_t>();
    default:
      return f.template operator()<uint64_t>();
  }
}

bool IsAny(AnyRows any, size_t row) noexcept {
  return !any.empty() && any[row] != 0;
}

template<typename U>
struct Facts {
  std::vector<U> least;
  std::vector<U> most;
  std::vector<uint32_t> changes_in;
  U all_least = std::numeric_limits<U>::max();
  U all_most = 0;
  size_t changes = 0;
};

template<typename U>
struct BlockFacts {
  U least;
  U most;
  uint32_t changes;
};

template<typename U>
BlockFacts<U> FactsIn(const U* from, size_t rows, bool follows) noexcept {
  return WithAvx512([=] IRS_FORCE_INLINE {
    using Count = std::conditional_t<sizeof(U) == 1, uint16_t, U>;
    const size_t n = rows;
    const U* const values = from;
    U least = values[0];
    U most = values[0];
    for (size_t i = 0; i != n; ++i) {
      least = std::min(least, values[i]);
      most = std::max(most, values[i]);
    }
    const size_t first = follows ? 0 : 1;
    const U* const here = values + first;
    const U* const before = here - 1;
    Count changes = 0;
    for (size_t i = 0; i != n - first; ++i) {
      changes = static_cast<Count>(changes + (here[i] != before[i] ? 1 : 0));
    }
    return BlockFacts<U>{least, most, static_cast<uint32_t>(changes)};
  });
}

template<typename U>
Facts<U> FactsOf(std::span<const U> values) {
  Facts<U> facts;
  const size_t blocks = BlocksOf(values.size());
  facts.least.resize(blocks);
  facts.most.resize(blocks);
  facts.changes_in.resize(blocks);
  for (size_t block = 0; block != blocks; ++block) {
    const auto [least, most, changes] =
      FactsIn(values.data() + block * kBlockRows, RowsOf(block, values.size()),
              block != 0);
    facts.least[block] = least;
    facts.most[block] = most;
    facts.all_least = std::min(facts.all_least, least);
    facts.all_most = std::max(facts.all_most, most);
    facts.changes_in[block] = changes;
    facts.changes += changes;
  }
  return facts;
}

template<typename Word>
ScratchVector<uint32_t> ListRows(uint32_t first, size_t rows, Word&& word_at) {
  std::vector<uint64_t> words((rows + 63) / 64);
  size_t count = 0;
  for (size_t w = 0; w != words.size(); ++w) {
    words[w] = word_at(w * 64, std::min<size_t>(64, rows - w * 64));
    count += static_cast<size_t>(std::popcount(words[w]));
  }
  constexpr size_t kPastEnd = 16;
  ScratchVector<uint32_t> found(count + kPastEnd);
  MaterializeRange(first, words.data(), words.size(), found.data());
  found.resize(count);
  return found;
}

template<typename U>
ScratchVector<uint32_t> RowsThatChange(std::span<const U> values) {
  return ListRows(1, values.size() - 1, [&](size_t at, size_t count) {
    return Differences(values.data() + at + 1, values.data() + at, count);
  });
}

template<typename U>
ScratchVector<uint32_t> RowsBeside(std::span<const U> values, U usual) {
  std::array<U, 64> same;
  same.fill(usual);
  return ListRows(0, values.size(), [&](size_t at, size_t count) {
    return Differences(values.data() + at, same.data(), count);
  });
}

template<typename U>
ScratchVector<U> ValuesAt(std::span<const U> values,
                          std::span<const uint32_t> rows) {
  ScratchVector<U> found(rows.size());
  for (size_t i = 0; i != rows.size(); ++i) {
    found[i] = values[rows[i]];
  }
  return found;
}

template<typename U>
bool NeverFalls(std::span<const U> values) noexcept {
  for (size_t from = 1; from < values.size(); from += kBlockRows) {
    const size_t rows = std::min(kBlockRows, values.size() - from);
    U falls = 0;
    for (size_t i = from; i != from + rows; ++i) {
      falls = static_cast<U>(falls | (values[i] < values[i - 1] ? 1 : 0));
    }
    if (falls != 0) {
      return false;
    }
  }
  return true;
}

template<typename U>
bool IsLine(std::span<const U> values, const Facts<U>& facts) noexcept {
  if (facts.changes == 0) {
    return true;
  }
  if (facts.changes + 1 != values.size() || values.back() < values.front()) {
    return false;
  }
  const uint64_t rise = values.back() - values.front();
  const uint64_t step = rise / (values.size() - 1);
  if (step * (values.size() - 1) != rise) {
    return false;
  }
  for (size_t i = 1; i < values.size(); ++i) {
    if (static_cast<U>(values[i] - values[i - 1]) != step) {
      return false;
    }
  }
  return true;
}

struct Drawn {
  Sample sample;
  Outlook outlook;
};

template<typename U>
Drawn Draw(std::span<const U> values, const Facts<U>& facts, size_t pieces) {
  Drawn drawn{.outlook = {.type_bits = 8 * sizeof(U)}};
  auto& sample = drawn.sample;
  std::vector<uint32_t> busy;
  size_t rows = 0;
  size_t changes = 0;
  for (size_t block = 0; block != facts.least.size(); ++block) {
    if (facts.least[block] != facts.most[block]) {
      busy.push_back(static_cast<uint32_t>(block));
      rows += RowsOf(block, values.size());
      changes += facts.changes_in[block];
    }
  }
  if (busy.empty()) {
    busy.resize(facts.least.size());
    absl::c_iota(busy, 0U);
    rows = values.size();
    changes = facts.changes;
  }
  drawn.outlook.size = rows;
  drawn.outlook.changes =
    static_cast<double>(changes) / static_cast<double>(rows);
  sample.idle =
    static_cast<double>(values.size() - rows) / static_cast<double>(rows);
  const size_t blocks = busy.size();
  const auto take = [&](size_t block) {
    const auto part =
      values.subspan(block * kBlockRows, RowsOf(block, values.size()));
    sample.values.insert(sample.values.end(), part.begin(), part.end());
    sample.ends.push_back(static_cast<uint32_t>(sample.values.size()));
  };
  if (blocks <= pieces) {
    absl::c_for_each(busy, take);
    return drawn;
  }
  absl::c_stable_sort(busy, [&](uint32_t a, uint32_t b) {
    return facts.changes_in[a] < facts.changes_in[b];
  });
  std::vector<uint32_t> chosen(pieces);
  for (size_t i = 0; i != pieces; ++i) {
    chosen[i] = busy[(2 * i + 1) * blocks / (2 * pieces)];
  }
  absl::c_sort(chosen);
  for (const uint32_t block : chosen) {
    take(block);
  }
  sample.share =
    static_cast<double>(sample.values.size()) / static_cast<double>(rows);
  return drawn;
}

template<typename U>
double CountDifferent(std::span<const U> values) {
  const size_t slots = std::bit_ceil(2 * values.size() + 64);
  std::vector<uint64_t> taken(slots / 64);
  for (const U value : values) {
    const size_t slot = RandomPlace(value, slots);
    taken[slot / 64] |= uint64_t{1} << slot % 64;
  }
  const auto free = static_cast<double>(
    slots - absl::c_accumulate(taken, size_t{0}, [](size_t sum, uint64_t word) {
      return sum + static_cast<size_t>(std::popcount(word));
    }));
  const auto all = static_cast<double>(slots);
  return all * std::log(all / free);
}

using ClassCounts = std::array<uint16_t, kMostBins>;

template<typename W>
void ClassesOf(const W* values, size_t count, std::span<const W> lows,
               uint8_t* classes, W* tops) noexcept {
  W above[kBlockRows]{};
  for (size_t at = 1; at < lows.size(); ++at) {
    const W low = lows[at];
    W top = tops[at - 1];
    for (size_t i = 0; i != count; ++i) {
      const bool is_above = values[i] >= low;
      above[i] = static_cast<W>(above[i] + (is_above ? 1 : 0));
      top = std::max(top, is_above ? W{0} : values[i]);
    }
    tops[at - 1] = top;
  }
  W top = tops[lows.size() - 1];
  for (size_t i = 0; i != count; ++i) {
    top = std::max(top, values[i]);
    classes[i] = static_cast<uint8_t>(above[i]);
  }
  tops[lows.size() - 1] = top;
}

ClassCounts CountClasses(std::span<const uint8_t> classes) noexcept {
  std::array<ClassCounts, 4> apart{};
  size_t i = 0;
  for (; i + 4 <= classes.size(); i += 4) {
    ++apart[0][classes[i]];
    ++apart[1][classes[i + 1]];
    ++apart[2][classes[i + 2]];
    ++apart[3][classes[i + 3]];
  }
  for (; i != classes.size(); ++i) {
    ++apart[0][classes[i]];
  }
  for (size_t at = 1; at != apart.size(); ++at) {
    for (size_t bin = 0; bin != kMostBins; ++bin) {
      apart[0][bin] = static_cast<uint16_t>(apart[0][bin] + apart[at][bin]);
    }
  }
  return apart[0];
}

template<typename U>
class BlockEntries {
 public:
  size_t Find(const U* values, const uint8_t* any, size_t rows,
              std::vector<U>& entries, uint16_t* places) {
    U room[kBlockRows];
    if (any) {
      values = FillFree(values, any, rows, room);
    }
    U least = values[0];
    U most = values[0];
    for (size_t i = 1; i != rows; ++i) {
      least = std::min(least, values[i]);
      most = std::max(most, values[i]);
    }
    const uint64_t range = static_cast<U>(most - least);
    return range < kMarks ? Mark(values, rows, least, range, entries, places)
                          : Count(values, rows, entries, places);
  }

 private:
  static constexpr uint64_t kMarks = uint64_t{1} << 15;
  static constexpr size_t kSlots = 4 * kBlockRows;
  static constexpr uint16_t kNone = 0xFFFF;

  static const U* FillFree(const U* values, const uint8_t* any, size_t rows,
                           U* filled) noexcept {
    const size_t first =
      static_cast<size_t>(std::find(any, any + rows, 0) - any);
    U last = values[first == rows ? 0 : first];
    for (size_t i = 0; i != rows; ++i) {
      last = any[i] != 0 ? last : values[i];
      filled[i] = last;
    }
    return filled;
  }

  size_t Mark(const U* values, size_t rows, U least, uint64_t range,
              std::vector<U>& entries, uint16_t* places) {
    const size_t words = range / 64 + 1;
    std::fill_n(_marks.data(), words, 0);
    for (size_t i = 0; i != rows; ++i) {
      const auto at = static_cast<U>(values[i] - least);
      _marks[at / 64] |= uint64_t{1} << at % 64;
    }
    uint16_t rank = 0;
    for (size_t word = 0; word != words; ++word) {
      _before[word] = rank;
      for (uint64_t left = _marks[word]; left != 0; left &= left - 1) {
        entries.push_back(static_cast<U>(
          least + word * 64 + static_cast<size_t>(std::countr_zero(left))));
        ++rank;
      }
    }
    for (size_t i = 0; i != rows; ++i) {
      const auto at = static_cast<U>(values[i] - least);
      const uint64_t below = (uint64_t{1} << at % 64) - 1;
      places[i] = static_cast<uint16_t>(_before[at / 64] +
                                        std::popcount(_marks[at / 64] & below));
    }
    return rank;
  }

  size_t Count(const U* values, size_t rows, std::vector<U>& entries,
               uint16_t* places) {
    _slots.fill(kNone);
    std::array<U, kBlockRows> found;
    uint16_t size = 0;
    const auto slot_of = [&](U value) {
      auto slot = static_cast<size_t>(
        (uint64_t{value} ^ uint64_t{value} >> 32) * 0x9E3779B97F4A7C15 >> 52);
      while (_slots[slot] != kNone && found[_slots[slot]] != value) {
        slot = (slot + 1) % kSlots;
      }
      return slot;
    };
    for (size_t i = 0; i != rows; ++i) {
      const auto slot = slot_of(values[i]);
      if (_slots[slot] == kNone) {
        found[size] = values[i];
        _slots[slot] = size++;
      }
      places[i] = _slots[slot];
    }
    const size_t first = entries.size();
    entries.insert(entries.end(), found.begin(), found.begin() + size);
    std::sort(entries.begin() + static_cast<ptrdiff_t>(first), entries.end());
    std::array<uint16_t, kBlockRows> ranks;
    for (uint16_t rank = 0; rank != size; ++rank) {
      ranks[_slots[slot_of(entries[first + rank])]] = rank;
    }
    for (size_t i = 0; i != rows; ++i) {
      places[i] = ranks[places[i]];
    }
    return size;
  }

  std::array<uint64_t, kMarks / 64> _marks;
  std::array<uint16_t, kMarks / 64> _before;
  std::array<uint16_t, kSlots> _slots;
};

class Outside {
 public:
  bool Empty() const noexcept { return _rows.empty(); }

  size_t Size() const noexcept { return _rows.size(); }

  template<typename U>
  void Add(const U* rests, size_t first, size_t count,
           const PackedRange<U>& range) {
    const unsigned bits = range.width.bits;
    const uint64_t below = ~uint64_t{0} << (8 * sizeof(U) - bits - 1) << 1;
    const size_t before = _rows.size();
    _rows.resize(before + count);
    _highs.resize(before + count);
    auto* const to_rows = _rows.data() + before;
    auto* const to_highs = _highs.data() + before;
    size_t found = 0;
    for (size_t i = 0; i != count; ++i) {
      const uint64_t high = uint64_t{rests[i]} >> bits;
      to_rows[found] = static_cast<uint32_t>(first + i);
      to_highs[found] = rests[i] > range.most ? high | below : high;
      found += high != 0 ? 1 : 0;
    }
    _rows.resize(before + found);
    _highs.resize(before + found);
  }

  void Finish(size_t size) {
    if (_rows.empty()) {
      return;
    }
    _least = *absl::c_min_element(_highs, [](uint64_t a, uint64_t b) {
      return static_cast<int64_t>(a) < static_cast<int64_t>(b);
    });
    for (auto& high : _highs) {
      high -= _least;
    }
    _ends.resize(BlocksOf(size) + 1);
    ForEachBlock([&](size_t block, std::span<const uint64_t> highs) {
      uint64_t any = 0;
      for (const uint64_t high : highs) {
        any |= high;
      }
      _ends[block + 1] = _ends[block] + highs.size() * WidthOf(any);
    });
  }

  size_t Bytes(size_t size) const {
    return _rows.empty() ? 0
                         : RowSetBytes(_rows, size) + PackedLineBytes(_ends) +
                             (_ends.back() + 7) / 8;
  }

  void Write(size_t size, Buffer& out) const {
    if (_rows.empty()) {
      return;
    }
    WriteRowSet(_rows, size, out);
    PutVar(out, _least << 1 ^ (_least >> 63 != 0 ? ~uint64_t{0} : 0));
    WritePackedLine(_ends, out);
    const size_t begin = out.size();
    out.resize(begin + _ends.back() / 8 + 16);
    BitSink sink{out.data() + begin, 0};
    ForEachBlock([&](size_t block, std::span<const uint64_t> highs) {
      if (highs.empty()) {
        return;
      }
      const auto width =
        static_cast<unsigned>((_ends[block + 1] - _ends[block]) / highs.size());
      for (const uint64_t high : highs) {
        sink.Put(high, width);
      }
    });
    out.resize(begin + (_ends.back() + 7) / 8);
  }

 private:
  template<typename F>
  void ForEachBlock(F&& f) const {
    size_t at = 0;
    for (size_t block = 0; block + 1 != _ends.size(); ++block) {
      const size_t from = at;
      while (at != _rows.size() && _rows[at] / kBlockRows == block) {
        ++at;
      }
      f(block, std::span{_highs}.subspan(from, at - from));
    }
  }

  std::vector<uint32_t> _rows;
  std::vector<uint64_t> _highs;
  std::vector<uint64_t> _ends;
  uint64_t _least = 0;
};

template<typename U>
PackedRange<U> RangeFor(U* rests, size_t rows, U most, ReadNanos::OfShare nanos,
                        double price) noexcept {
  return WithAvx512([&] IRS_FORCE_INLINE {
    return BestRange(rests, rows, most, [&](size_t outside) {
      return 8.0 * ShapeOf(outside, rows).bytes +
             ReadNanos::BitsOutside(nanos, price, outside, rows);
    });
  });
}

template<typename U, typename W>
void TakeLow(const U* from, size_t rows, U base, W mask, W* to) noexcept {
  WithAvx512([=] IRS_FORCE_INLINE {
    const U* IRS_RESTRICT in = from;
    W* IRS_RESTRICT out = to;
    const size_t n = rows;
    const U least = base;
    const W kept = mask;
    for (size_t i = 0; i != n; ++i) {
      out[i] = static_cast<W>(static_cast<W>(in[i] - least) & kept);
    }
  });
}

template<typename W>
void PackWords(const W* words, size_t rows, unsigned bits, Buffer& out) {
  bitpack::PackBlock<W>(words, rows, bits, 0,
                        Grow(out, bitpack::PackedBytes(rows, bits)));
}

class NumberTable {
 public:
  NumberTable() { Resize(kFirstSlots); }

  IRS_FORCE_INLINE uint32_t Add(uint64_t key) {
    size_t slot = SlotOf(key);
    if (_codes[slot] != kFree) {
      return _codes[slot];
    }
    if (_keys.size() * 2 == _codes.size()) [[unlikely]] {
      Grow();
      slot = SlotOf(key);
    }
    _codes[slot] = static_cast<uint32_t>(_keys.size());
    _keys.push_back(key);
    return _codes[slot];
  }

  size_t Size() const noexcept { return _keys.size(); }

 private:
  static constexpr uint32_t kFree = ~uint32_t{0};
  static constexpr size_t kFirstSlots = 1024;
  static constexpr size_t kGrowth = 4;

  IRS_FORCE_INLINE size_t SlotOf(uint64_t key) const noexcept {
    size_t slot = (key ^ key >> 32) * 0x9E3779B97F4A7C15 >> _shift;
    while (_codes[slot] != kFree && _keys[_codes[slot]] != key) {
      slot = (slot + 1) & (_codes.size() - 1);
    }
    return slot;
  }

  void Resize(size_t slots) {
    _codes.assign(slots, kFree);
    _shift = 64 - static_cast<unsigned>(std::countr_zero(slots));
  }

  IRS_NO_INLINE void Grow() {
    Resize(_codes.size() * kGrowth);
    for (uint32_t code = 0; code != _keys.size(); ++code) {
      _codes[SlotOf(_keys[code])] = code;
    }
  }

  std::vector<uint64_t> _keys;
  std::vector<uint32_t> _codes;
  unsigned _shift = 0;
};

}  // namespace

struct NumberWriter::State {
  NumberConfig config;
  std::vector<uint64_t> least;
  std::vector<uint64_t> most;
  bool traced = false;
  std::string trace;

  void Note(std::string_view what) {
    if (traced) {
      trace.append(what);
    }
  }

  template<typename U>
  Written Write(const NumberInput<U>& input, unsigned depth, uint32_t off,
                Buffer& out) {
    const auto values = input.values;
    if (values.empty()) {
      PutHead(out, NumberKind::Line);
      WritePackedLine({}, out);
      Note("none");
      return {};
    }
    const auto facts = FactsOf(values);
    if (depth == kDeepest) {
      least.assign(facts.least.begin(), facts.least.end());
      most.assign(facts.most.begin(), facts.most.end());
    }
    if (IsLine(values, facts)) {
      WriteLine(values, out);
      return {ReadNanos::kLine * static_cast<double>(values.size())};
    }
    auto inner = config;
    inner.off |= off;
    const auto count = [&] { return CountDifferent(values); };
    auto drawn = Draw(values, facts, config.sampled_blocks);
    drawn.outlook.floats = input.floats;
    drawn.outlook.dense = input.dense;
    drawn.outlook.count_different = count;
    const auto options = Estimate(drawn.sample, drawn.outlook, inner, depth);
    return config.looks_twice && depth == kDeepest
             ? WriteBest(input, facts, options, off, out)
             : WriteAs(input, facts, options, depth, off, out);
  }

  template<typename U>
  Written WriteBest(const NumberInput<U>& input, const Facts<U>& facts,
                    std::span<const Option> options, uint32_t off,
                    Buffer& out) {
    const size_t begin = out.size();
    const auto n = static_cast<double>(input.values.size());
    const auto score = [&](const Written& written) {
      return (8 * static_cast<double>(out.size() - begin) +
              written.nanos / config.bit_price) /
             n;
    };
    auto best = WriteAs(input, facts, options.first(1), kDeepest, off, out);
    double least = score(best);
    if (least < options.front().Score(config.bit_price) * kMissed) {
      return best;
    }
    for (size_t i = 1; i != options.size(); ++i) {
      if (options[i].Score(config.bit_price) * kLeastGain >= least) {
        break;
      }
      const Buffer kept(out.begin() + static_cast<ptrdiff_t>(begin), out.end());
      out.resize(begin);
      const auto written =
        WriteAs(input, facts, options.subspan(i, 1), kDeepest, off, out);
      if (const double found = score(written); found < least) {
        least = found;
        best = written;
      } else {
        out.resize(begin);
        out.insert(out.end(), kept.begin(), kept.end());
      }
    }
    return best;
  }

  template<typename U>
  Written WriteAs(const NumberInput<U>& input, const Facts<U>& facts,
                  std::span<const Option> options, unsigned depth, uint32_t off,
                  Buffer& out) {
    const auto n = static_cast<double>(input.values.size());
    const auto fits = [&](double bits) {
      return options.size() == 1 ||
             bits / n + options[0].nanos / config.bit_price <=
               options[1].Score(config.bit_price) * kLeastGain;
    };
    const auto note = [&](size_t begin) {
      if (traced) {
        absl::StrAppendFormat(
          &trace, "[%.2f/%.2f]", options[0].bits,
          8.0 * static_cast<double>(out.size() - begin) / n);
      }
    };
    const size_t begin = out.size();
    for (;; options = options.subspan(1)) {
      if (options[0].kind == NumberKind::Delta) {
        const auto plan = PlanDelta(input.values, facts);
        if (fits(plan.Bits(input.values.size()))) {
          const auto written = WriteDelta(input.values, plan, out);
          note(begin);
          return written;
        }
      } else if (options[0].kind == NumberKind::Packed) {
        const auto plan = PlanPacked(input.values, facts);
        if (fits(plan.Bits(input.values.size()))) {
          const auto written = WritePacked(input.values, plan, out);
          note(begin);
          return written;
        }
      } else {
        const auto written =
          WriteOption(input, facts, options[0], depth, off, out);
        note(begin);
        return written;
      }
    }
  }

  template<typename U>
  Written WriteOption(const NumberInput<U>& input, const Facts<U>& facts,
                      const Option& option, unsigned depth, uint32_t off,
                      Buffer& out) {
    switch (option.kind) {
      case NumberKind::Bins:
        return WriteBins<false>(input, facts, option.based, out);
      case NumberKind::DeltaBins:
        return WriteBins<true>(input, facts, false, out);
      case NumberKind::Runs:
      case NumberKind::RunsAt:
        return WriteRuns(input, option.kind, depth, off, out);
      case NumberKind::Dictionary:
        return WriteDictionary(input, facts, option.frequent, depth, off, out);
      case NumberKind::Lists:
        return WriteLists(input, depth, off, out);
      case NumberKind::Cut:
      case NumberKind::Scale:
        return WriteCut(input, BaseFor(facts.all_least, option), option.unit,
                        depth, off, out);
      case NumberKind::Patch:
        return WriteUsual(input, static_cast<U>(option.base), depth, off, out);
      case NumberKind::Stride:
        return WriteStride(input.values, option.stride, depth, off, out);
      case NumberKind::Tuples:
        return WriteTuples(input.values, facts, option.log2, depth, off, out);
      case NumberKind::Decimal:
        if constexpr (sizeof(U) >= sizeof(float)) {
          return WriteDecimal(input, option.step, depth, off, out);
        }
        [[fallthrough]];
      case NumberKind::Line:
      case NumberKind::Packed:
      case NumberKind::Delta:
      case NumberKind::Elsewhere:
        break;
    }
    SDB_UNREACHABLE();
  }

  template<typename U>
  void WriteLine(std::span<const U> values, Buffer& out) {
    PutHead(out, NumberKind::Line);
    const uint64_t first = values[0];
    const uint64_t step =
      values.size() == 1 ? 0 : uint64_t{values[1]} - uint64_t{values[0]};
    WriteExactLine(first, step, out);
    Note("line");
  }

  struct PackedPlan {
    std::vector<uint64_t> offsets;
    std::vector<uint64_t> bases;
    Outside outside;
    unsigned widest = 0;

    explicit PackedPlan(size_t blocks) : offsets(blocks + 1), bases(blocks) {}

    double Bits(size_t rows) const {
      const size_t last = bases.size() - 1;
      const auto bits =
        static_cast<unsigned>(offsets[last + 1] - offsets[last]);
      return 8.0 * static_cast<double>(
                     offsets[last] * (kBlockRows / 8) +
                     bitpack::PackedBytes(RowsOf(last, rows), bits) +
                     outside.Bytes(rows));
    }
  };

  template<typename U>
  PackedPlan PlanPacked(std::span<const U> values,
                        const Facts<U>& facts) const {
    const size_t blocks = facts.least.size();
    PackedPlan plan{blocks};
    auto& [offsets, bases, outside, widest] = plan;
    for (size_t block = 0; block != blocks; ++block) {
      const U* from = values.data() + block * kBlockRows;
      const size_t rows = RowsOf(block, values.size());
      const U base = facts.least[block];
      const auto most = static_cast<U>(facts.most[block] - base);
      unsigned bits = WidthOf(most);
      bases[block] = base;
      if (bits != 0) {
        U rests[kBlockRows];
        for (size_t i = 0; i != rows; ++i) {
          rests[i] = static_cast<U>(from[i] - base);
        }
        const auto range =
          RangeFor(rests, rows, most, ReadNanos::Packed, config.bit_price);
        bits = range.width.bits;
        bases[block] = static_cast<U>(base + range.low);
        if (range.width.outside != 0) {
          outside.Add(rests, block * kBlockRows, rows, range);
        }
      }
      widest = std::max(widest, bits);
      offsets[block + 1] = offsets[block] + bits;
    }
    outside.Finish(values.size());
    return plan;
  }

  template<typename U>
  Written WritePacked(std::span<const U> values, const PackedPlan& plan,
                      Buffer& out) {
    const auto& [offsets, bases, outside, widest] = plan;
    const size_t blocks = bases.size();
    const unsigned word = std::min(WordFor(widest), kWordOf<U>);
    PutHead(out, NumberKind::Packed, word, outside.Empty() ? 0 : 1);
    WritePackedLine(offsets, out);
    WritePackedLine(bases, out);
    outside.Write(values.size(), out);
    Align(out);
    WithWord(word, [&]<typename W> {
      for (size_t block = 0; block != blocks; ++block) {
        const U* from = values.data() + block * kBlockRows;
        const size_t rows = RowsOf(block, values.size());
        const auto bits =
          static_cast<unsigned>(offsets[block + 1] - offsets[block]);
        const auto base = static_cast<U>(bases[block]);
        const auto mask =
          static_cast<W>(bits == 0 ? 0 : ~uint64_t{0} >> (64 - bits));
        W words[kBlockRows];
        TakeLow(from, rows, base, mask, words);
        PackWords(words, rows, bits, out);
      }
    });
    Note(outside.Empty() ? "packed" : "packed+patch");
    return {ForAll(ReadNanos::Packed, outside.Size(), values.size())};
  }

  template<typename U>
  static unsigned ReachOf(std::span<const U> values, const Facts<U>& facts) {
    uint64_t reach = 0;
    for (size_t block = 0; block != facts.least.size(); ++block) {
      const U first = values[block * kBlockRows];
      reach =
        std::max({reach, uint64_t{static_cast<U>(facts.most[block] - first)},
                  uint64_t{static_cast<U>(first - facts.least[block])}});
    }
    return std::min(WordFor(WidthOf(reach) + 1), kWordOf<U>);
  }

  template<typename U>
  struct DeltaPlan : PackedPlan {
    std::vector<uint64_t> firsts;
    std::vector<U> smooth;
    uint64_t reach = 0;

    explicit DeltaPlan(size_t blocks) : PackedPlan{blocks}, firsts(blocks) {}
  };

  template<typename U>
  DeltaPlan<U> PlanDelta(std::span<const U> values,
                         const Facts<U>& facts) const {
    using Signed = std::make_signed_t<U>;
    const size_t blocks = facts.least.size();
    DeltaPlan<U> plan{blocks};
    auto& offsets = plan.offsets;
    auto& firsts = plan.firsts;
    auto& least = plan.bases;
    auto& smooth = plan.smooth;
    auto& outside = plan.outside;
    auto& widest = plan.widest;
    auto& reach = plan.reach;
    for (size_t block = 0; block != blocks; ++block) {
      const size_t begin = block * kBlockRows;
      const U* from = values.data() + begin;
      const size_t rows = RowsOf(block, values.size());
      firsts[block] = from[0];
      auto low = std::numeric_limits<Signed>::max();
      auto high = std::numeric_limits<Signed>::min();
      for (size_t i = 1; i != rows; ++i) {
        const auto step =
          static_cast<Signed>(static_cast<U>(from[i] - from[i - 1]));
        low = std::min(low, step);
        high = std::max(high, step);
      }
      if (rows == 1) {
        low = high = 0;
      }
      U rests[kBlockRows];
      for (size_t i = 1; i != rows; ++i) {
        rests[i] = static_cast<U>(from[i] - from[i - 1] - static_cast<U>(low));
      }
      const auto range =
        RangeFor(rests + 1, rows - 1,
                 static_cast<U>(static_cast<U>(high) - static_cast<U>(low)),
                 ReadNanos::Delta, config.bit_price);
      const unsigned bits = range.width.bits;
      least[block] = static_cast<uint64_t>(int64_t{
        static_cast<Signed>(static_cast<U>(static_cast<U>(low) + range.low))});
      if (range.width.outside != 0) {
        if (smooth.empty()) {
          smooth.assign(values.begin(), values.end());
        }
        outside.Add(rests + 1, begin + 1, rows - 1, range);
        U sunk = 0;
        for (size_t i = 1; i != rows; ++i) {
          sunk = static_cast<U>(sunk + (rests[i] >> bits << bits));
          smooth[begin + i] = static_cast<U>(from[i] - sunk);
          const auto away = static_cast<U>(smooth[begin + i] - from[0]);
          reach = std::max(
            reach, uint64_t{std::min(away, static_cast<U>(U{0} - away))});
        }
      } else {
        reach = std::max(
          {reach, uint64_t{static_cast<U>(facts.most[block] - from[0])},
           uint64_t{static_cast<U>(from[0] - facts.least[block])}});
      }
      widest = std::max(widest, bits);
      offsets[block + 1] = offsets[block] + bits;
    }
    outside.Finish(values.size());
    return plan;
  }

  template<typename U>
  Written WriteDelta(std::span<const U> values, const DeltaPlan<U>& plan,
                     Buffer& out) {
    const auto& offsets = plan.offsets;
    const auto& firsts = plan.firsts;
    const auto& least = plan.bases;
    const auto& smooth = plan.smooth;
    const auto& outside = plan.outside;
    const size_t blocks = firsts.size();
    const unsigned word =
      std::min(std::max(WordFor(plan.widest), WordFor(WidthOf(plan.reach) + 1)),
               kWordOf<U>);
    PutHead(out, NumberKind::Delta, word,
            (outside.Empty() ? 0 : 1) + (NeverFalls(values) ? 2 : 0));
    WritePackedLine(offsets, out);
    WritePackedLine(firsts, out);
    WritePackedLine(least, out);
    outside.Write(values.size(), out);
    Align(out);
    const U* all = smooth.empty() ? values.data() : smooth.data();
    WithWord(word, [&]<typename W> {
      for (size_t block = 0; block != blocks; ++block) {
        const U* from = all + block * kBlockRows;
        const size_t rows = RowsOf(block, values.size());
        const auto bits =
          static_cast<unsigned>(offsets[block + 1] - offsets[block]);
        W words[kBlockRows];
        for (size_t i = 0; i != rows; ++i) {
          words[i] = static_cast<W>(from[i] - from[0]);
        }
        bitpack::PackSteps<W>(words, rows, bits, static_cast<W>(least[block]),
                              Grow(out, bitpack::PackedBytes(rows, bits)));
      }
    });
    Note(outside.Empty() ? "delta" : "delta+patch");
    return {ForAll(ReadNanos::Delta, outside.Size(), values.size())};
  }

  template<bool kDelta, typename U>
  Written WriteBins(const NumberInput<U>& input, const Facts<U>& facts,
                    bool based, Buffer& out) {
    const unsigned word =
      kDelta
        ? ReachOf(input.values, facts)
        : std::min(
            WordFor(WidthOf(static_cast<U>(facts.all_most - facts.all_least))),
            kWordOf<U>);
    return WithWord(word, [&]<typename W> {
      if constexpr (sizeof(W) <= sizeof(U)) {
        return WriteBinsAs<kDelta, U, W>(input, facts, based, out);
      } else {
        SDB_UNREACHABLE();
        return Written{};
      }
    });
  }

  template<bool kDelta, typename U, typename W>
  Written WriteBinsAs(const NumberInput<U>& input, const Facts<U>& facts,
                      bool based, Buffer& out) {
    constexpr W kFlip = kDelta ? W{1} << (8 * sizeof(W) - 1) : W{0};
    const auto values = input.values;
    const size_t n = values.size();
    const size_t blocks = facts.least.size();
    std::vector<uint64_t> bases(blocks);
    ScratchVector<W> rests(n + kLaneBytes);
    W least = std::numeric_limits<W>::max();
    W most = 0;
    for (size_t block = 0; block != blocks; ++block) {
      const U* from = values.data() + block * kBlockRows;
      W* to = rests.data() + block * kBlockRows;
      const size_t rows = RowsOf(block, n);
      if constexpr (kDelta) {
        bases[block] = from[0];
        to[0] = kFlip;
        for (size_t i = 1; i != rows; ++i) {
          to[i] = static_cast<W>(static_cast<W>(from[i] - from[i - 1]) ^ kFlip);
        }
      } else {
        const U base = based ? facts.least[block] : facts.all_least;
        bases[block] = base;
        for (size_t i = 0; i != rows; ++i) {
          to[i] = static_cast<W>(from[i] - base);
        }
      }
      for (size_t i = 0; i != rows; ++i) {
        least = std::min(least, to[i]);
        most = std::max(most, to[i]);
      }
    }
    size_t free = 0;
    for (const uint8_t any : input.any) {
      free += any;
    }
    const bool holds = free != 0 && input.any_bits != 0;
    std::vector<uint64_t> picks;
    constexpr size_t kPicks = 4096;
    constexpr size_t kCuts = 128;
    const size_t stride = OddStep(n + kPicks - 1, kPicks);
    picks.reserve(n / stride + 3);
    for (size_t i = stride / 2; i < n; i += stride) {
      if (!IsAny(input.any, i)) {
        picks.push_back(rests[i]);
      }
    }
    picks.push_back(least);
    picks.push_back(most);
    SortNumbers(picks);
    const auto choice = SplitBins(picks, kMostBins - (holds ? 1 : 0), kCuts,
                                  BinPrice(picks.size(), n));
    const size_t ranges = choice.lows.size();
    const size_t bins = ranges + (holds ? 1 : 0);
    std::array<W, kMostBins> lows{};
    std::array<W, kMostBins> tops{};
    for (size_t bin = 0; bin != ranges; ++bin) {
      lows[bin] = static_cast<W>(choice.lows[bin]);
    }
    lows[0] = least;
    if (holds) {
      lows[ranges] = tops[ranges] = kFlip;
    }
    ScratchVector<uint8_t> ids(n + kLaneBytes);
    std::vector<ClassCounts> in_block(blocks);
    std::array<uint64_t, kMostBins> counts{};
    for (size_t block = 0; block != blocks; ++block) {
      const size_t begin = block * kBlockRows;
      const size_t rows = RowsOf(block, n);
      uint8_t* const id = ids.data() + begin;
      W* const rest = rests.data() + begin;
      const uint8_t* const any = holds ? input.any.data() + begin : nullptr;
      if (holds) {
        for (size_t i = 0; i != rows; ++i) {
          rest[i] = any[i] != 0 ? least : rest[i];
        }
      }
      ClassesOf<W>(rest, rows, {lows.data(), ranges}, id, tops.data());
      if (holds) {
        for (size_t i = 0; i != rows; ++i) {
          id[i] = any[i] != 0 ? static_cast<uint8_t>(ranges) : id[i];
          rest[i] = any[i] != 0 ? kFlip : rest[i];
        }
      }
      in_block[block] = CountClasses({id, rows});
      for (size_t bin = 0; bin != bins; ++bin) {
        counts[bin] += in_block[block][bin];
      }
    }
    std::array<uint8_t, kMostBins> widths{};
    for (size_t bin = 0; bin != bins; ++bin) {
      if (counts[bin] != 0) {
        widths[bin] =
          static_cast<uint8_t>(WidthOf(static_cast<W>(tops[bin] - lows[bin])));
      }
    }
    const auto depths = DepthsFor({counts.data(), bins});
    const unsigned id_bits = WidthOf(bins - 1);
    double tree_bits = 0;
    for (size_t bin = 0; bin != bins; ++bin) {
      tree_bits += static_cast<double>(counts[bin]) * depths[bin];
    }
    const double packed_bits = static_cast<double>(n) * id_bits;
    const bool coded =
      bins > 2 &&
      tree_bits + static_cast<double>(n) * ReadNanos::kTree / config.bit_price <
        0.98 * packed_bits;
    size_t thin = 0;
    for (size_t bin = 1; bin < ranges; ++bin) {
      const auto bits_of = [&](size_t at) {
        return widths[at] + (coded ? depths[at] : 0U);
      };
      thin = counts[bin] != 0 && bits_of(bin) < bits_of(thin) ? bin : thin;
    }
    if constexpr (kDelta) {
      for (size_t block = 0; block != blocks; ++block) {
        const size_t first = block * kBlockRows;
        if (!holds || !IsAny(input.any, first)) {
          --in_block[block][ids[first]];
          ++in_block[block][thin];
          ids[first] = static_cast<uint8_t>(thin);
          rests[first] = lows[thin];
        }
      }
    }
    PivotTree tree;
    tree.Build(depths, bins);
    std::vector<uint64_t> offsets(blocks + 1);
    for (size_t block = 0; block != blocks; ++block) {
      size_t bits =
        coded ? 0 : 8 * bitpack::PackedBytes(RowsOf(block, n), id_bits);
      for (size_t bin = 0; bin != bins; ++bin) {
        bits += size_t{in_block[block][bin]} *
                (widths[bin] + (coded ? depths[bin] : 0U));
      }
      offsets[block + 1] = offsets[block] + (bits + 7) / 8;
    }
    PutHead(out, kDelta ? NumberKind::DeltaBins : NumberKind::Bins, kWordOf<W>);
    out.push_back(
      static_cast<byte_type>(bins - 1 + (coded ? 16 : 0) + (holds ? 32 : 0)));
    if (coded) {
      tree.Write(out);
    }
    std::array<uint64_t, kMostBins> stored;
    for (size_t bin = 0; bin != bins; ++bin) {
      stored[bin] = static_cast<W>(lows[bin] ^ kFlip);
    }
    WritePackedLine({stored.data(), bins}, out);
    out.insert(out.end(), widths.begin(),
               widths.begin() + static_cast<ptrdiff_t>(bins));
    WritePackedLine(bases, out);
    WritePackedLine(offsets, out);
    const size_t begin = out.size();
    out.resize(begin + offsets.back() + 16);
    const auto sides = tree.Sides();
    BinTable<W> table;
    table.Set({lows.data(), bins}, {widths.data(), bins});
    for (size_t block = 0; block != blocks; ++block) {
      const size_t rows = RowsOf(block, n);
      const uint8_t* const id = ids.data() + block * kBlockRows;
      const W* const rest = rests.data() + block * kBlockRows;
      auto* const to = out.data() + begin + offsets[block];
      size_t bit = 0;
      if (coded) {
        bit = tree.Pack(sides, {id, rows}, to, 0);
      } else {
        bitpack::PackBlock<uint8_t>(id, rows, id_bits, 0, to);
        bit = 8 * bitpack::PackedBytes(rows, id_bits);
      }
      table.Pack(rest, id, rows, to, bit);
    }
    out.resize(begin + offsets.back());
    if (traced) {
      absl::StrAppend(&trace, kDelta ? "delta+" : "", coded ? "coded" : "bins",
                      bins, holds ? "+null" : "");
    }
    return {(ReadNanos::kPlain + (kDelta ? ReadNanos::kSum : 0) +
             (coded ? ReadNanos::kTree : 0)) *
              static_cast<double>(n),
            holds};
  }

  template<typename U>
  Written WriteRuns(const NumberInput<U>& input, NumberKind kind,
                    unsigned depth, uint32_t off, Buffer& out) {
    const auto values = input.values;
    const size_t n = values.size();
    auto starts = RowsThatChange(values);
    PutHead(out, kind);
    Note("runs(");
    double nanos = ForAll(ReadNanos::Runs, starts.size() + 1, n);
    if (kind == NumberKind::RunsAt) {
      std::vector<uint64_t> before(BlocksOf(n) + 1, starts.size());
      size_t run = 0;
      for (size_t block = 0; block != BlocksOf(n); ++block) {
        while (run != starts.size() && starts[run] <= block * kBlockRows) {
          ++run;
        }
        before[block] = run;
      }
      WritePackedLine(before, out);
      starts.insert(starts.begin(), 0);
      nanos += Write<uint32_t>({starts}, 0, 0, out).nanos;
      Note(": ");
    } else {
      WriteRowSet(starts, n, out);
      starts.insert(starts.begin(), 0);
    }
    const auto runs = ValuesAt(values, starts);
    nanos += Write<U>({.values = runs, .floats = input.floats}, Deeper(depth),
                      off | Bit(NumberKind::Runs), out)
               .nanos;
    Note(")");
    return {nanos};
  }

  static double ForAll(double (*each)(double), size_t some,
                       size_t size) noexcept {
    const auto n = static_cast<double>(size);
    return each(static_cast<double>(some) / n) * n;
  }

  static unsigned Deeper(unsigned depth) noexcept {
    return depth == 0 ? 0 : depth - 1;
  }

  template<typename U>
  Written WriteDictionary(const NumberInput<U>& input, const Facts<U>& facts,
                          bool frequent, unsigned depth, uint32_t off,
                          Buffer& out) {
    const auto values = input.values;
    const size_t n = values.size();
    ScratchVector<uint32_t> codes(n);
    std::vector<uint64_t> entries;
    NumberTable table;
    U last = values[0];
    uint32_t last_code = table.Add(last);
    entries.push_back(last);
    for (size_t i = 0; i != n; ++i) {
      if (values[i] != last) {
        last = values[i];
        last_code = table.Add(last);
        if (last_code == entries.size()) {
          entries.push_back(last);
        }
      }
      codes[i] = last_code;
    }
    const size_t size = entries.size();
    if (size * 5 > n * 3) {
      return WriteAgain(input, NumberKind::Dictionary, depth, off, out);
    }
    std::vector<uint32_t> order(size);
    if (frequent) {
      std::vector<uint32_t> counts(size);
      for (const uint32_t code : codes) {
        ++counts[code];
      }
      std::vector<std::pair<uint32_t, uint32_t>> ranked(size);
      for (uint32_t code = 0; code != size; ++code) {
        ranked[code] = {n - counts[code], code};
      }
      const size_t top = std::min<size_t>(size, 256);
      std::nth_element(
        ranked.begin(), ranked.begin() + static_cast<ptrdiff_t>(top - 1),
        ranked.end(), [&](const auto& a, const auto& b) {
          return a.first != b.first ? a.first < b.first
                                    : entries[a.second] < entries[b.second];
        });
      const auto by_value = [&](const auto& a, const auto& b) {
        return entries[a.second] < entries[b.second];
      };
      std::sort(ranked.begin(), ranked.begin() + static_cast<ptrdiff_t>(top),
                [&](const auto& a, const auto& b) {
                  return a.first != b.first ? a.first < b.first
                                            : by_value(a, b);
                });
      std::sort(ranked.begin() + static_cast<ptrdiff_t>(top), ranked.end(),
                by_value);
      std::vector<uint64_t> sorted(size);
      for (uint32_t rank = 0; rank != size; ++rank) {
        order[ranked[rank].second] = rank;
        sorted[rank] = entries[ranked[rank].second];
      }
      entries = std::move(sorted);
    } else {
      auto sorted = entries;
      SortNumbers(sorted);
      NumberTable places;
      for (const uint64_t entry : sorted) {
        places.Add(entry);
      }
      for (uint32_t code = 0; code != size; ++code) {
        order[code] = places.Add(entries[code]);
      }
      entries = std::move(sorted);
    }
    const unsigned word = WordFor(WidthOf(size - 1));
    PutHead(out, NumberKind::Dictionary, word, frequent ? 1 : 0);
    PutVar(out, size);
    if (traced) {
      absl::StrAppend(&trace, frequent ? "often" : "dict", size, "(");
    }
    const uint32_t inner = off | Bit(NumberKind::Dictionary) |
                           Bit(NumberKind::Cut) | Bit(NumberKind::Decimal);
    const auto written = WithWord(word, [&]<typename C> {
      ScratchVector<C> places(n);
      for (size_t i = 0; i != n; ++i) {
        places[i] = static_cast<C>(order[codes[i]]);
      }
      return Write<C>({places, input.any, input.any_bits}, Deeper(depth), inner,
                      out);
    });
    Note(", ");
    const std::vector<U> narrow(entries.begin(), entries.end());
    const double nanos =
      ReadNanos::kDictionary * static_cast<double>(n) +
      Write<U>({.values = narrow, .floats = input.floats}, Deeper(depth),
               off | Bit(NumberKind::Dictionary) | Bit(NumberKind::Runs), out)
        .nanos;
    Note(")");
    return {nanos + written.nanos, written.holds_any};
  }

  template<typename U>
  Written WriteAgain(const NumberInput<U>& input, NumberKind without,
                     unsigned depth, uint32_t off, Buffer& out) {
    return Write(input, depth, off | Bit(without), out);
  }

  template<typename U>
  Written WriteLists(const NumberInput<U>& input, unsigned depth, uint32_t off,
                     Buffer& out) {
    const auto values = input.values;
    const size_t n = values.size();
    std::vector<U> entries;
    ScratchVector<uint16_t> index(n);
    std::vector<uint64_t> ends{0};
    size_t most = 1;
    BlockEntries<U> block_entries;
    for (size_t block = 0; block != BlocksOf(n); ++block) {
      const size_t begin = block * kBlockRows;
      const size_t rows = RowsOf(block, n);
      const size_t here = block_entries.Find(
        values.data() + begin,
        input.any.empty() ? nullptr : input.any.data() + begin, rows, entries,
        index.data() + begin);
      most = std::max(most, here);
      ends.push_back(entries.size());
    }
    const unsigned word = WordFor(WidthOf(most - 1));
    PutHead(out, NumberKind::Lists, word);
    WritePackedLine(ends, out);
    if (traced) {
      absl::StrAppend(&trace, "lists", entries.size() / (ends.size() - 1), "(");
    }
    double nanos = ReadNanos::kLists * static_cast<double>(n) +
                   Write<U>({.values = entries, .floats = input.floats},
                            Deeper(depth), off | Bit(NumberKind::Lists), out)
                     .nanos;
    Note(", ");
    const uint32_t inner = off | Bit(NumberKind::Lists) |
                           Bit(NumberKind::Dictionary) | Bit(NumberKind::Cut);
    const auto written = WithWord(word, [&]<typename C> {
      const std::vector<C> places(index.begin(), index.end());
      return Write<C>({places, input.any, input.any_bits}, Deeper(depth), inner,
                      out);
    });
    Note(")");
    return {nanos + written.nanos, written.holds_any};
  }

  template<typename U>
  static U BaseFor(U least, const Option& option) noexcept {
    if (option.base == 0) {
      return 0;
    }
    const uint64_t rest =
      (least % option.unit + option.unit - option.base % option.unit) %
      option.unit;
    return rest <= least ? static_cast<U>(least - rest) : U{0};
  }

  template<typename U>
  Written WriteCut(const NumberInput<U>& input, U base, uint64_t unit,
                   unsigned depth, uint32_t off, Buffer& out) {
    const auto values = input.values;
    const size_t n = values.size();
    ScratchVector<U> high(n);
    ScratchVector<U> low(n);
    const auto by = static_cast<U>(unit);
    U most_high = 0;
    U most_low = 0;
    if (std::has_single_bit(unit)) {
      const auto shift = static_cast<unsigned>(std::countr_zero(unit));
      for (size_t i = 0; i != n; ++i) {
        const auto from = static_cast<U>(values[i] - base);
        high[i] = static_cast<U>(from >> shift);
        low[i] = static_cast<U>(from & (by - 1));
      }
    } else {
      using Wide = std::conditional_t<sizeof(U) == sizeof(uint64_t),
                                      unsigned __int128, uint64_t>;
      const auto inverse = static_cast<U>(static_cast<U>(~U{0}) / by);
      for (size_t i = 0; i != n; ++i) {
        const auto from = static_cast<U>(values[i] - base);
        const auto near =
          static_cast<U>(Wide{from} * inverse >> (8 * sizeof(U)));
        const auto rest = static_cast<U>(from - near * by);
        const bool more = rest >= by;
        high[i] = static_cast<U>(near + (more ? 1 : 0));
        low[i] = static_cast<U>(rest - (more ? by : U{0}));
      }
    }
    for (size_t i = 0; i != n; ++i) {
      most_high = std::max(most_high, high[i]);
      most_low = std::max(most_low, low[i]);
    }
    const unsigned high_word = WordFor(WidthOf(most_high));
    const unsigned low_word = WordFor(WidthOf(most_low));
    const bool whole = most_low == 0;
    PutHead(out, whole ? NumberKind::Scale : NumberKind::Cut, high_word,
            low_word);
    PutVar(out, whole ? base : unit);
    PutVar(out, whole ? unit : base);
    if (traced) {
      absl::StrAppend(&trace, whole ? "scale" : "cut", unit, "(");
    }
    const auto part = [&](std::span<const U> from, unsigned word,
                          double any_bits, uint32_t without) {
      return WithWord(word, [&]<typename C> {
        const std::vector<C> narrow(from.begin(), from.end());
        return Write<C>({narrow, input.any, any_bits}, Deeper(depth), without,
                        out);
      });
    };
    const uint32_t without = off | Bit(NumberKind::Cut);
    const auto a = part(high, high_word, input.any_bits, without);
    double nanos = ReadNanos::kCut * static_cast<double>(n) + a.nanos;
    if (!whole) {
      Note(", ");
      nanos += part(low, low_word, 0, without).nanos;
    }
    Note(")");
    return {nanos, a.holds_any};
  }

  template<typename U>
  Written WriteUsual(const NumberInput<U>& input, U usual, unsigned depth,
                     uint32_t off, Buffer& out) {
    const auto rows = RowsBeside(input.values, usual);
    const auto others = ValuesAt(input.values, rows);
    PutHead(out, NumberKind::Patch);
    WriteRowSet(rows, input.values.size(), out);
    Note("usual(");
    const auto written = Write<U>({.values = others, .floats = input.floats},
                                  Deeper(depth), off, out);
    Note(")");
    const bool was = std::exchange(traced, false);
    const std::array<U, 1> same{usual};
    WriteLine(std::span<const U>{same}, out);
    traced = was;
    return {ForAll(ReadNanos::Usual, rows.size(), input.values.size()) +
            written.nanos};
  }

  template<typename U>
  Option Best(const NumberInput<U>& input) {
    const auto values = input.values;
    const auto facts = values.size() < 2 ? Facts<U>{} : FactsOf(values);
    if (facts.changes == 0) {
      return {
        .kind = NumberKind::Line,
        .bits = 8.0 * sizeof(U) /
                static_cast<double>(std::max<size_t>(values.size(), 1)),
        .nanos = ReadNanos::kLine,
      };
    }
    const auto count = [&] { return CountDifferent(values); };
    auto drawn = Draw(values, facts, config.sampled_blocks);
    drawn.outlook.floats = input.floats;
    drawn.outlook.dense = input.dense;
    drawn.outlook.count_different = count;
    return Estimate(drawn.sample, drawn.outlook, config, kDeepest - 1).front();
  }

  template<typename U>
  double Bits(std::span<const U> values, bool floats) {
    return Best<U>({.values = values, .floats = floats}).bits *
           static_cast<double>(values.size());
  }

  template<typename U>
  double BitsAndReading(const NumberInput<U>& input) {
    return Best(input).Score(config.bit_price) *
           static_cast<double>(input.values.size());
  }

  template<typename U>
  void WriteGrouped(const GroupedValues<U>& grouped, const SharedIndex& index,
                    size_t rows, bool floats, Buffer& out) {
    if (!grouped.rows.empty()) {
      PutHead(out, NumberKind::Patch);
      WriteRowSet(grouped.rows, rows, out);
      Write<U>({.values = grouped.others, .floats = floats}, kDeepest - 1, 0,
               out);
    }
    for (const auto& level : index.levels) {
      if (level.kind != NumberKind::Dictionary) {
        PutHead(out, level.kind, 0, 1);
        PutVar(out, level.offset);
        continue;
      }
      PutHead(out, NumberKind::Dictionary, level.word, level.clamped ? 2 : 1);
      PutVar(out, level.size);
      PutHead(out, NumberKind::Elsewhere);
      PutVar(out, level.offset);
      PutVar(out, level.base);
    }
    Write<U>({.values = grouped.usual, .floats = floats}, kDeepest - 1, 0, out);
  }

  template<typename U>
  void WriteBeside(const SourceNumbers& source, const NumberInput<U>& distance,
                   Buffer& out) {
    PutHead(out, NumberKind::Elsewhere,
            static_cast<unsigned>(std::countr_zero(source.width)), 1);
    PutVar(out, source.offset);
    Write<U>(distance, kDeepest, 0, out);
  }

  template<typename U>
  Written WriteStride(std::span<const U> values, size_t stride, unsigned depth,
                      uint32_t off, Buffer& out) {
    using Signed = std::make_signed_t<U>;
    const size_t n = values.size();
    auto least = std::numeric_limits<Signed>::max();
    std::vector<uint64_t> firsts(BlocksOf(n) * stride, values.back());
    ScratchVector<U> steps(n);
    for (size_t block = 0; block != BlocksOf(n); ++block) {
      const U* const from = values.data() + block * kBlockRows;
      U* const to = steps.data() + block * kBlockRows;
      const size_t rows = RowsOf(block, n);
      for (size_t i = stride; i < rows; ++i) {
        const auto step = static_cast<U>(from[i] - from[i - stride]);
        to[i] = step;
        least = std::min(least, static_cast<Signed>(step));
      }
    }
    for (size_t block = 0; block != BlocksOf(n); ++block) {
      const U* const from = values.data() + block * kBlockRows;
      U* const to = steps.data() + block * kBlockRows;
      const size_t rows = RowsOf(block, n);
      for (size_t i = stride; i < rows; ++i) {
        to[i] = static_cast<U>(to[i] - static_cast<U>(least));
      }
      for (size_t i = 0; i != std::min(stride, rows); ++i) {
        firsts[block * stride + i] = from[i];
        to[i] = i + stride < rows ? to[i + stride] : U{0};
      }
    }
    PutHead(out, NumberKind::Stride, 0,
            stride == 1 && NeverFalls(values) ? 1 : 0);
    out.push_back(static_cast<byte_type>(stride - 1));
    PutVar(out, static_cast<U>(least));
    WritePackedLine(firsts, out);
    if (traced) {
      absl::StrAppend(&trace, "stride", stride, "(");
    }
    const auto written = Write<U>({.values = steps}, Deeper(depth),
                                  off | Bit(NumberKind::Stride), out);
    Note(")");
    return {ReadNanos::Stride(stride) * static_cast<double>(n) + written.nanos};
  }

  template<typename U>
  static bool NarrowCodes(std::span<const U> values, const Facts<U>& facts,
                          uint8_t* codes) {
    constexpr size_t kMostCodes = 256;
    const U least = facts.all_least;
    if (uint64_t{static_cast<U>(facts.all_most - least)} < kMostCodes) {
      for (size_t i = 0; i != values.size(); ++i) {
        codes[i] = static_cast<uint8_t>(values[i] - least);
      }
      return true;
    }
    NumberTable table;
    U last = values[0];
    uint32_t code = table.Add(last);
    for (size_t i = 0; i != values.size(); ++i) {
      if (values[i] != last) {
        last = values[i];
        code = table.Add(last);
        if (code == kMostCodes) {
          return false;
        }
      }
      codes[i] = static_cast<uint8_t>(code);
    }
    return true;
  }

  template<typename U>
  Written WriteTuples(std::span<const U> values, const Facts<U>& facts,
                      unsigned log2, unsigned depth, uint32_t off,
                      Buffer& out) {
    const size_t arity = size_t{1} << log2;
    const size_t n = values.size();
    const size_t count = (n + arity - 1) / arity;
    ScratchVector<uint8_t> codes(count * arity);
    if (!NarrowCodes(values, facts, codes.data())) {
      return WriteAgain<U>({.values = values}, NumberKind::Tuples, depth, off,
                           out);
    }
    std::fill(codes.begin() + static_cast<ptrdiff_t>(n), codes.end(),
              codes[n - 1]);
    std::vector<U> entries;
    ScratchVector<uint32_t> symbols(count);
    NumberTable tuples;
    std::vector<uint64_t> seen;
    uint64_t last_key = 0;
    uint32_t last_symbol = 0;
    for (size_t i = 0; i != count; ++i) {
      uint64_t key = 0;
      std::memcpy(&key, codes.data() + i * arity, arity);
      if (i == 0 || key != last_key) {
        last_key = key;
        last_symbol = tuples.Add(key);
        if (last_symbol == seen.size()) {
          seen.push_back(i);
        }
      }
      symbols[i] = last_symbol;
    }
    std::vector<std::pair<uint32_t, uint32_t>> ranked(seen.size());
    for (uint32_t symbol = 0; symbol != ranked.size(); ++symbol) {
      ranked[symbol] = {static_cast<uint32_t>(count), symbol};
    }
    for (const uint32_t symbol : symbols) {
      --ranked[symbol].first;
    }
    absl::c_sort(ranked);
    std::vector<uint16_t> ranks(ranked.size());
    for (uint32_t rank = 0; rank != ranked.size(); ++rank) {
      const uint32_t symbol = ranked[rank].second;
      ranks[symbol] = static_cast<uint16_t>(rank);
      for (size_t j = 0; j != arity; ++j) {
        entries.push_back(values[std::min(seen[symbol] * arity + j, n - 1)]);
      }
    }
    ScratchVector<uint16_t> places(count);
    for (size_t i = 0; i != count; ++i) {
      places[i] = ranks[symbols[i]];
    }
    PutHead(out, NumberKind::Tuples);
    out.push_back(static_cast<byte_type>(log2));
    PutVar(out, entries.size());
    if (traced) {
      absl::StrAppend(&trace, "tuples", arity, "x", ranked.size(), "(");
    }
    double nanos = ReadNanos::kTuples * static_cast<double>(n);
    const bool was = std::exchange(traced, false);
    nanos += Write<U>({.values = entries}, 0, 0, out).nanos;
    traced = was;
    nanos += Write<uint16_t>({.values = places}, 0, 0, out).nanos;
    Note(")");
    return {nanos};
  }

  template<typename U>
  Written WriteDecimal(const NumberInput<U>& input, const DecimalStep& step,
                       unsigned depth, uint32_t off, Buffer& out) {
    using F = std::conditional_t<sizeof(U) == 8, double, float>;
    const size_t n = input.values.size();
    ScratchVector<int64_t> numbers(n);
    std::vector<uint32_t> rows;
    std::vector<U> others;
    ScratchVector<uint8_t> any(n);
    WithAvx512([=, from = input.values.data(), to = numbers.data(),
                out = any.data()] IRS_FORCE_INLINE {
      const U* IRS_RESTRICT const values = from;
      int64_t* IRS_RESTRICT const whole = to;
      uint8_t* IRS_RESTRICT const flags = out;
      const DecimalStep steps = step;
      const size_t end = n;
      for (size_t i = 0; i != end; ++i) {
        flags[i] =
          IsWhole(steps, std::bit_cast<F>(values[i]), whole[i]) ? 0 : 1;
      }
    });
    size_t left_out = static_cast<size_t>(absl::c_count(any, uint8_t{1}));
    if (left_out != 0 || !input.any.empty()) {
      left_out = 0;
      for (size_t i = 0; i != n; ++i) {
        const bool free = !input.any.empty() && input.any[i] != 0;
        if (!free && any[i] != 0) {
          rows.push_back(static_cast<uint32_t>(i));
          others.push_back(input.values[i]);
        }
        any[i] = free || any[i] != 0 ? 1 : 0;
        left_out += any[i];
      }
    }
    if (rows.size() * 3 > n || left_out == n) {
      return WriteAgain(input, NumberKind::Decimal, depth, off, out);
    }
    if (left_out != 0) {
      int64_t last =
        numbers[static_cast<size_t>(absl::c_find(any, 0) - any.begin())];
      for (size_t i = 0; i != n; ++i) {
        last = any[i] == 0 ? numbers[i] : last;
        numbers[i] = last;
      }
    }
    const auto [least, most] = WithAvx512([&] IRS_FORCE_INLINE {
      std::pair range{numbers[0], numbers[0]};
      for (const int64_t number : numbers) {
        range.first = std::min(range.first, number);
        range.second = std::max(range.second, number);
      }
      return range;
    });
    double nanos = 0;
    if (!rows.empty()) {
      PutHead(out, NumberKind::Patch);
      WriteRowSet(rows, n, out);
      Note("patch(");
      nanos += Write<U>({.values = others}, Deeper(depth),
                        off | Bit(NumberKind::Decimal), out)
                 .nanos +
               ReadNanos::kPlace * static_cast<double>(rows.size());
      Note(", ");
    }
    const unsigned word = WordFor(WidthOf(static_cast<uint64_t>(most - least)));
    PutHead(out, NumberKind::Decimal, word);
    if (step.form == DecimalForm::Divisor) {
      out.push_back(byte_type{0xFF});
      PutVar(out, static_cast<uint64_t>(step.divisor));
      if (traced) {
        absl::StrAppend(&trace, "div", step.divisor, "(");
      }
    } else {
      out.push_back(step.exponent);
      out.push_back(step.factor);
      if (traced) {
        absl::StrAppend(&trace, "dec", step.exponent - step.factor, "(");
      }
    }
    PutAs(out, static_cast<uint64_t>(least));
    const auto written = WithWord(word, [&]<typename W> {
      ScratchVector<W> narrow(n);
      for (size_t i = 0; i != n; ++i) {
        narrow[i] = static_cast<W>(numbers[i] - least);
      }
      const bool free = !rows.empty() || !input.any.empty();
      return Write<W>({narrow, free ? AnyRows{any} : AnyRows{},
                       rows.empty() ? input.any_bits : 0},
                      depth, off | Bit(NumberKind::Decimal), out);
    });
    Note(rows.empty() ? ")" : "))");
    return {nanos + written.nanos +
              (step.form == DecimalForm::Divisor ? ReadNanos::kDivisor
                                                 : ReadNanos::kPowers) *
                static_cast<double>(n),
            written.holds_any};
  }
};

NumberWriter::NumberWriter(const NumberConfig& config)
  : _state{std::make_unique<State>()} {
  _state->config = config;
}

void NumberWriter::Configure(const NumberConfig& config) noexcept {
  _state->config = config;
}

NumberWriter::~NumberWriter() = default;

std::span<const uint64_t> NumberWriter::Least() const noexcept {
  return _state->least;
}

std::span<const uint64_t> NumberWriter::Most() const noexcept {
  return _state->most;
}

const std::string& NumberWriter::Trace() const noexcept {
  return _state->trace;
}

void NumberWriter::Traced(bool on) noexcept {
  _state->traced = on;
  _state->trace.clear();
}

template<typename U>
Written NumberWriter::Write(const NumberInput<U>& input, Buffer& out) {
  return _state->Write<U>(input, kDeepest, 0, out);
}

template<typename U>
double NumberWriter::Bits(std::span<const U> values, bool floats) {
  return _state->Bits<U>(values, floats);
}

template<typename U>
double NumberWriter::BitsAndReading(const NumberInput<U>& input) {
  return _state->BitsAndReading(input);
}

template<typename U>
void NumberWriter::WriteGrouped(const GroupedValues<U>& grouped,
                                const SharedIndex& index, size_t rows,
                                bool floats, Buffer& out) {
  _state->WriteGrouped<U>(grouped, index, rows, floats, out);
}

template<typename U>
void NumberWriter::WriteBeside(const SourceNumbers& source,
                               const NumberInput<U>& distance, Buffer& out) {
  _state->WriteBeside<U>(source, distance, out);
}

#define IRS_NUMBER_WRITER_OF(U)                                            \
  template Written NumberWriter::Write<U>(const NumberInput<U>&, Buffer&); \
  template double NumberWriter::Bits<U>(std::span<const U>, bool);         \
  template double NumberWriter::BitsAndReading<U>(const NumberInput<U>&);  \
  template void NumberWriter::WriteGrouped<U>(                             \
    const GroupedValues<U>&, const SharedIndex&, size_t, bool, Buffer&);   \
  template void NumberWriter::WriteBeside<U>(const SourceNumbers&,         \
                                             const NumberInput<U>&, Buffer&);

IRS_NUMBER_WRITER_OF(uint8_t)
IRS_NUMBER_WRITER_OF(uint16_t)
IRS_NUMBER_WRITER_OF(uint32_t)
IRS_NUMBER_WRITER_OF(uint64_t)

#undef IRS_NUMBER_WRITER_OF

}  // namespace irs::encoding
