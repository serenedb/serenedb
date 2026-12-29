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

#include "iresearch/utils/compression/fsst.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compression/fsst_detail.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/system/cpu_features.hpp"

namespace irs::fsst {
namespace {

using absl::little_endian::Load64;
using detail::kCorruptSymbol;
using detail::kMaxLength;
using detail::kVersion;

constexpr uint32_t kCodeBase = 256;
constexpr uint32_t kCodeMax = 512;
constexpr uint32_t kCodeMask = kCodeMax - 1;
constexpr uint32_t kLenBits = 12;
constexpr uint32_t kSlotBits = 10;
constexpr uint32_t kSlots = 1 << kSlotBits;
constexpr uint32_t kSlotMultiplier = 0x85EBCA77;
constexpr uint32_t kNoPrefix = 1 << 16;
constexpr uint64_t kIclFree =
  (uint64_t{15} << 28) | (uint64_t{kCodeMask} << 16);
constexpr size_t kSampleTarget = size_t{1} << 14;
constexpr size_t kSampleMax = 2 * kSampleTarget;
constexpr size_t kSampleLine = 512;

constexpr uint64_t NextRandom(uint64_t last) noexcept {
  return (last * 2971215073ULL) ^ ((last * 2971215073ULL) >> 15);
}

IRS_FORCE_INLINE constexpr size_t SlotOf(uint64_t text) noexcept {
  const auto start = static_cast<uint32_t>(text & 0xFFFFFF);
  return start * kSlotMultiplier >> (32 - kSlotBits);
}

struct Symbol {
  uint64_t num = 0;
  uint64_t icl = 0;
};

constexpr uint64_t Icl(uint32_t code, uint32_t length) noexcept {
  return (uint64_t{length} << 28) | (uint64_t{code} << 16) |
         ((kMaxLength - length) * 8);
}

IRS_FORCE_INLINE uint32_t Length(const Symbol& s) noexcept {
  return static_cast<uint32_t>(s.icl >> 28);
}

IRS_FORCE_INLINE uint32_t Code(const Symbol& s) noexcept {
  return static_cast<uint32_t>(s.icl >> 16) & kCodeMask;
}

IRS_FORCE_INLINE uint64_t KeptBits(uint64_t icl) noexcept {
  return ~uint64_t{0} >> static_cast<uint8_t>(icl);
}

IRS_FORCE_INLINE uint8_t First(const Symbol& s) noexcept {
  return static_cast<uint8_t>(s.num);
}

IRS_FORCE_INLINE uint16_t First2(const Symbol& s) noexcept {
  return static_cast<uint16_t>(s.num);
}

IRS_FORCE_INLINE Symbol SymbolOf(const uint8_t* begin,
                                 const uint8_t* end) noexcept {
  const auto length =
    std::min<uint32_t>(kMaxLength, static_cast<uint32_t>(end - begin));
  return {.num = LoadPartial64(begin, length), .icl = Icl(kCodeMax, length)};
}

Symbol Concat(const Symbol& a, const Symbol& b) noexcept {
  const uint32_t length = std::min(kMaxLength, Length(a) + Length(b));
  return {.num = (b.num << (8 * Length(a))) | a.num,
          .icl = Icl(kCodeMask, length)};
}

struct Table {
  Table() {
    for (uint32_t i = 0; i < kCodeBase; ++i) {
      symbols[i] = {.num = i, .icl = Icl(i | (1 << kLenBits), 1)};
    }
    const Symbol unused{.num = 0, .icl = Icl(kCodeMask, 1)};
    for (uint32_t i = kCodeBase; i < kCodeMax; ++i) {
      symbols[i] = unused;
    }
    for (auto& slot : hash) {
      slot = {.num = 0, .icl = kIclFree};
    }
    for (uint32_t i = 0; i < 256; ++i) {
      byte_codes[i] = static_cast<uint16_t>((1 << kLenBits) | i);
    }
    FillShortCodes();
  }

  void FillShortCodes() noexcept {
    for (uint32_t i = 0; i < 256; ++i) {
      std::memcpy(short_codes + 256 * i, byte_codes, sizeof(byte_codes));
    }
  }

  void Clear() noexcept {
    std::memset(len_histo, 0, sizeof(len_histo));
    for (uint32_t i = kCodeBase; i < kCodeBase + count; ++i) {
      const Symbol& s = symbols[i];
      if (Length(s) == 1) {
        const uint8_t b = First(s);
        byte_codes[b] = static_cast<uint16_t>((1 << kLenBits) | b);
      } else if (Length(s) == 2) {
        const uint16_t b = First2(s);
        short_codes[b] = static_cast<uint16_t>((1 << kLenBits) | (b & 255));
      } else {
        hash[SlotOf(s.num)] = {.num = 0, .icl = kIclFree};
      }
    }
    count = 0;
  }

  bool HashInsert(const Symbol& s) noexcept {
    Symbol& slot = hash[SlotOf(s.num)];
    if (slot.icl < kIclFree) {
      return false;
    }
    slot = {.num = s.num & KeptBits(s.icl), .icl = s.icl};
    return true;
  }

  bool Add(uint64_t num, uint32_t length) noexcept {
    SDB_ASSERT(kCodeBase + count < kCodeMax);
    const Symbol s{.num = num, .icl = Icl(kCodeBase + count, length)};
    if (length == 1) {
      byte_codes[First(s)] =
        static_cast<uint16_t>(kCodeBase + count + (1 << kLenBits));
    } else if (length == 2) {
      short_codes[First2(s)] =
        static_cast<uint16_t>(kCodeBase + count + (2 << kLenBits));
    } else if (!HashInsert(s)) {
      return false;
    }
    symbols[kCodeBase + count++] = s;
    ++len_histo[length - 1];
    return true;
  }

  uint32_t FindLongest(const Symbol& s) const noexcept {
    const Symbol& slot = hash[SlotOf(s.num)];
    if (slot.icl <= s.icl && slot.num == (s.num & KeptBits(slot.icl))) {
      return Code(slot);
    }
    if (Length(s) >= 2) {
      const uint32_t code = short_codes[First2(s)] & kCodeMask;
      if (code >= kCodeBase) {
        return code;
      }
    }
    return byte_codes[First(s)] & kCodeMask;
  }

  void Finalize() noexcept {
    SDB_ASSERT(count <= kMaxSymbols);
    uint8_t new_code[256];
    uint8_t rsum[8];
    const auto byte_lim = static_cast<uint8_t>(count - len_histo[0]);
    rsum[0] = byte_lim;
    rsum[1] = 0;
    for (uint32_t i = 1; i < 7; ++i) {
      rsum[i + 1] = static_cast<uint8_t>(rsum[i] + len_histo[i]);
    }
    suffix_lim = rsum[1];
    uint32_t prefixes[kMaxSymbols];
    for (uint32_t k = 0; k < count; ++k) {
      const Symbol& s = symbols[kCodeBase + k];
      prefixes[k] = First2(s) | (Length(s) > 1 ? 0 : kNoPrefix);
    }
    symbols[new_code[0] = 0] = symbols[kCodeBase];
    for (uint32_t i = 0, j = rsum[2]; i < count; ++i) {
      Symbol s1 = symbols[kCodeBase + i];
      const uint32_t length = Length(s1);
      if (length == 2) {
        const uint32_t first2 = First2(s1);
        uint32_t sharing = 0;
        for (uint32_t k = 0; k < count; ++k) {
          sharing += prefixes[k] == first2;
        }
        new_code[i] = static_cast<uint8_t>(sharing == 1 ? suffix_lim++ : --j);
      } else {
        new_code[i] = rsum[length - 1]++;
      }
      s1.icl = Icl(new_code[i], length);
      symbols[new_code[i]] = s1;
    }
    for (uint32_t i = 0; i < 256; ++i) {
      if ((byte_codes[i] & kCodeMask) >= kCodeBase) {
        byte_codes[i] = static_cast<uint16_t>(
          new_code[static_cast<uint8_t>(byte_codes[i])] + (1 << kLenBits));
      } else {
        byte_codes[i] = static_cast<uint16_t>(511 + (1 << kLenBits));
      }
    }
    FillShortCodes();
    for (uint32_t i = 0; i < count; ++i) {
      const Symbol& s = symbols[kCodeBase + i];
      if (Length(s) == 2) {
        short_codes[First2(s)] =
          static_cast<uint16_t>(new_code[i] + (2 << kLenBits));
      }
    }
    for (auto& slot : hash) {
      if (slot.icl < kIclFree) {
        slot = symbols[new_code[static_cast<uint8_t>(Code(slot))]];
      }
    }
  }

  uint16_t short_codes[65536];
  uint16_t byte_codes[256];
  Symbol symbols[kCodeMax];
  Symbol hash[kSlots];
  uint16_t count = 0;
  uint16_t suffix_lim = kCodeMax;
  uint16_t terminator = 0;
  uint16_t len_histo[9] = {};
};

using Counters = detail::Counters<kCodeMax>;

struct Sample {
  std::vector<const uint8_t*> lines;
  std::vector<size_t> lengths;
  std::unique_ptr<uint8_t[]> buffer;
};

Sample MakeSample(size_t n, const size_t* lengths,
                  const uint8_t* const* strings) {
  Sample sample;
  size_t total = 0;
  for (size_t i = 0; i < n && total < kSampleTarget; ++i) {
    total += lengths[i];
  }
  if (total < kSampleTarget) {
    sample.lines.assign(strings, strings + n);
    sample.lengths.assign(lengths, lengths + n);
    return sample;
  }
  sample.buffer = std::make_unique_for_overwrite<uint8_t[]>(kSampleMax);
  uint8_t* buf = sample.buffer.get();
  const uint8_t* const lim = buf + kSampleTarget;
  uint64_t rnd = NextRandom(4637947);
  while (buf < lim) {
    rnd = NextRandom(rnd);
    size_t line = rnd % n;
    while (lengths[line] == 0) {
      if (++line == n) {
        line = 0;
      }
    }
    const size_t chunks = 1 + ((lengths[line] - 1) / kSampleLine);
    rnd = NextRandom(rnd);
    const size_t chunk = kSampleLine * (rnd % chunks);
    const size_t length = std::min(lengths[line] - chunk, kSampleLine);
    std::memcpy(buf, strings[line] + chunk, length);
    sample.lines.push_back(buf);
    sample.lengths.push_back(length);
    buf += length;
  }
  return sample;
}

struct Builder {
  Builder(const Sample& sample, Counters& counters, Table& table)
    : sample{sample}, counters{counters}, table{table} {}

  uint32_t Random(size_t i) const noexcept {
    return static_cast<uint32_t>(1 + (NextRandom((i + 1) * frac) & 127));
  }

  int CompressCount() noexcept {
    int gain = 0;
    for (size_t i = 0; i < sample.lines.size(); ++i) {
      const uint8_t* cur = sample.lines[i];
      const uint8_t* start = cur;
      const uint8_t* const end = cur + sample.lengths[i];
      if (frac < 128 && Random(i) > frac) {
        continue;
      }
      if (cur == end) {
        continue;
      }
      uint32_t code2 = 255;
      uint32_t code1 = table.FindLongest(SymbolOf(cur, end));
      cur += Length(table.symbols[code1]);
      gain += static_cast<int>(Length(table.symbols[code1])) -
              (1 + static_cast<int>(code1 < kCodeBase));
      while (true) {
        counters.Count1Inc(code1);
        counters.Count1Inc(Length(table.symbols[code1]) != 1 ? *start
                                                             : Counters::kSink);
        if (cur == end) {
          break;
        }
        start = cur;
        if (cur < end - 7) {
          uint64_t word = Load64(cur);
          const Symbol s = table.hash[SlotOf(word)];
          code2 = table.short_codes[word & 0xFFFF] & kCodeMask;
          word &= KeptBits(s.icl);
          if ((s.icl < kIclFree) & (s.num == word)) {
            code2 = Code(s);
            cur += Length(s);
          } else if (code2 >= kCodeBase) {
            cur += 2;
          } else {
            code2 = table.byte_codes[word & 0xFF] & kCodeMask;
            cur += 1;
          }
        } else {
          code2 = table.FindLongest(SymbolOf(cur, end));
          cur += Length(table.symbols[code2]);
        }
        gain += static_cast<int>(cur - start) -
                (1 + static_cast<int>(code2 < kCodeBase));
        if (frac < 128) {
          counters.Count2Inc(code1, code2);
          counters.Count2Inc(cur - start > 1 ? code1 : Counters::kSink, *start);
        }
        code1 = code2;
      }
    }
    return gain;
  }

  void AddOrInc(Symbol s, uint64_t count) {
    if (count >= (5 * frac) / 128) {
      candidates.Add(s, static_cast<uint32_t>(count));
    }
  }

  void MakeTable(Table& st) {
    const uint32_t terminator = st.count ? kCodeBase : st.terminator;
    counters.Count1Set(terminator, 65535);
    const auto terminator_char = static_cast<char>(st.terminator);
    for (uint32_t pos1 = 0; pos1 < kCodeBase + st.count; ++pos1) {
      const uint32_t cnt1 = counters.Count1Next(pos1);
      if (!cnt1) {
        continue;
      }
      const Symbol s1 = st.symbols[pos1];
      AddOrInc(s1, (Length(s1) == 1 ? uint64_t{8} : uint64_t{1}) * cnt1);
      if (frac >= 128 || Length(s1) == kMaxLength ||
          static_cast<char>(First(s1)) == terminator_char) {
        continue;
      }
      counters.ForEachCount2(pos1, [&](uint32_t pos2, uint32_t cnt2) {
        const Symbol s2 = st.symbols[pos2];
        if (static_cast<char>(First(s2)) != terminator_char) {
          AddOrInc(Concat(s1, s2), cnt2);
        }
      });
    }
    candidates.Pick(st, kMaxSymbols);
  }

  const Sample& sample;
  Counters& counters;
  Table& table;
  detail::Candidates<Symbol> candidates;
  size_t frac = 128;
};

uint16_t Terminator(const Sample& sample) noexcept {
  uint16_t histo[256] = {};
  for (size_t i = 0; i < sample.lines.size(); ++i) {
    for (size_t j = 0; j < sample.lengths[i]; ++j) {
      ++histo[sample.lines[i][j]];
    }
  }
  uint32_t min = kSampleMax;
  uint32_t terminator = 256;
  for (uint32_t i = 256; i-- > 0;) {
    if (histo[i] > min) {
      continue;
    }
    terminator = i;
    min = histo[i];
  }
  SDB_ASSERT(terminator != 256);
  return static_cast<uint16_t>(terminator);
}

}  // namespace

class Encoder {
 public:
  Table table;
  uint8_t byte_lim = 0;
  bool no_suffix_opt = false;
  bool avoid_branch = false;
};

void EncoderDelete::operator()(Encoder* encoder) const noexcept {
  delete encoder;
}

EncoderPtr Train(size_t n, const size_t* lengths,
                 const uint8_t* const* strings) {
  SDB_ASSERT(n > 0);
  const Sample sample = MakeSample(n, lengths, strings);
  auto counters = std::make_unique<Counters>();
  EncoderPtr encoder{new Encoder};
  Table& best = encoder->table;
  best.terminator = Terminator(sample);
  Builder builder{sample, *counters, best};
  int best_gain = -static_cast<int>(kSampleMax);
  Counters::Count1 best_counters;
  Symbol best_symbols[kCodeMax - kCodeBase];
  uint16_t best_count = 0;
  bool best_is_last = false;
  for (builder.frac = 8;; builder.frac += 30) {
    counters->Clear1();
    const int gain = builder.CompressCount();
    best_is_last = gain >= best_gain;
    if (best_is_last) {
      counters->Save1(best_counters);
      best_count = best.count;
      std::memcpy(best_symbols, best.symbols + kCodeBase,
                  best_count * sizeof(Symbol));
      best_gain = gain;
    }
    if (builder.frac >= 128) {
      break;
    }
    builder.MakeTable(best);
    counters->Clear2();
  }
  if (!best_is_last) {
    best.Clear();
    best.count = best_count;
    std::memcpy(best.symbols + kCodeBase, best_symbols,
                best_count * sizeof(Symbol));
    counters->Restore1(best_counters);
  }
  builder.MakeTable(best);
  best.Finalize();
  encoder->byte_lim = static_cast<uint8_t>(best.count - best.len_histo[0]);
  const auto& h = best.len_histo;
  if (100 * h[1] > 65 * best.count && 100 * best.suffix_lim > 95 * h[1]) {
    encoder->no_suffix_opt = true;
  } else if ((h[0] > 24 && h[0] < 92) && (h[0] < 43 || h[6] + h[7] < 29) &&
             (h[0] < 72 || h[2] < 72)) {
    encoder->avoid_branch = true;
  }
  return encoder;
}

size_t Export(const Encoder& encoder, uint8_t* out) noexcept {
  const Table& table = encoder.table;
  const uint64_t version =
    (kVersion << 32) | (uint64_t{table.suffix_lim} << 24) |
    (uint64_t{table.terminator} << 16) | (uint64_t{table.count} << 8) | 1;
  std::memcpy(out, &version, sizeof(version));
  out[8] = 0;
  for (uint32_t i = 0; i < 8; ++i) {
    out[9 + i] = static_cast<uint8_t>(table.len_histo[i]);
  }
  size_t pos = 17;
  for (uint32_t i = 0; i < table.count; ++i) {
    const Symbol& s = table.symbols[i];
    std::memcpy(out + pos, &s.num, Length(s));
    pos += Length(s);
  }
  return pos;
}

namespace {

IRS_FORCE_INLINE void PadTail(const uint8_t* in, size_t size,
                              uint8_t terminator, uint8_t* buf) noexcept {
  SDB_ASSERT(size <= sizeof(uint64_t));
  const auto padded = static_cast<unsigned __int128>(LoadPartial64(in, size)) |
                      static_cast<unsigned __int128>(terminator) << (8 * size);
  simd::Store(buf, simd::U64x2{static_cast<uint64_t>(padded),
                               static_cast<uint64_t>(padded >> 64)});
}

template<bool kNoSuffixOpt, bool kAvoidBranch>
IRS_FORCE_INLINE const uint8_t* CompressRun(const Encoder& encoder,
                                            const uint8_t* cur,
                                            const uint8_t* end,
                                            uint8_t*& out) noexcept {
  const Table& table = encoder.table;
  const uint32_t suffix_lim = table.suffix_lim;
  const uint8_t byte_lim = encoder.byte_lim;
  while (cur < end) {
    uint64_t word = Load64(cur);
    const uint32_t code = table.short_codes[word & 0xFFFF];
    if (kNoSuffixOpt && static_cast<uint8_t>(code) < suffix_lim) {
      *out++ = static_cast<uint8_t>(code);
      cur += 2;
      continue;
    }
    const Symbol s = table.hash[SlotOf(word)];
    out[1] = static_cast<uint8_t>(word);
    word &= KeptBits(s.icl);
    if (s.icl < kIclFree && s.num == word) {
      *out++ = static_cast<uint8_t>(Code(s));
      cur += Length(s);
    } else if (kAvoidBranch) {
      *out = static_cast<uint8_t>(code);
      out += 1 + ((code & kCodeBase) >> 8);
      cur += code >> kLenBits;
    } else if (static_cast<uint8_t>(code) < byte_lim) {
      *out++ = static_cast<uint8_t>(code);
      cur += 2;
    } else {
      *out = static_cast<uint8_t>(code);
      out += 1 + ((code & kCodeBase) >> 8);
      ++cur;
    }
  }
  return cur;
}

template<bool kNoSuffixOpt, bool kAvoidBranch>
IRS_FORCE_INLINE uint8_t* CompressString(const Encoder& encoder,
                                         const uint8_t* begin, size_t length,
                                         uint8_t* out) noexcept {
  const uint8_t* const stop = CompressRun<kNoSuffixOpt, kAvoidBranch>(
    encoder, begin, begin + (length > 8 ? length - 8 : 0), out);
  const auto tail = static_cast<size_t>(begin + length - stop);
  alignas(16) uint8_t buf[16];
  PadTail(stop, tail, static_cast<uint8_t>(encoder.table.terminator), buf);
  CompressRun<kNoSuffixOpt, kAvoidBranch>(encoder, buf, buf + tail, out);
  return out;
}

template<typename F>
IRS_FORCE_INLINE decltype(auto) ResolveCompress(const Encoder& encoder, F&& f) {
  return Resolve<BoolAxis>(
    encoder.no_suffix_opt, [&]<bool kNoSuffixOpt> IRS_FORCE_INLINE {
      if constexpr (kNoSuffixOpt) {
        return f.template operator()<true, false>();
      } else {
        return Resolve<BoolAxis>(
          encoder.avoid_branch, [&]<bool kAvoidBranch> IRS_FORCE_INLINE {
            return f.template operator()<false, kAvoidBranch>();
          });
      }
    });
}

template<bool kNoSuffixOpt, bool kAvoidBranch>
size_t CompressAll(const Encoder& encoder, size_t n, const size_t* lengths,
                   const uint8_t* const* strings, size_t capacity, uint8_t* out,
                   size_t* out_lengths, uint8_t** out_strings) noexcept {
  const uint8_t* const lim = out + capacity;
  for (size_t i = 0; i < n; ++i) {
    out_strings[i] = out;
    const size_t length = lengths[i];
    if (2 * length + 7 > static_cast<size_t>(lim - out)) {
      return i;
    }
    out = CompressString<kNoSuffixOpt, kAvoidBranch>(encoder, strings[i],
                                                     length, out);
    out_lengths[i] = static_cast<size_t>(out - out_strings[i]);
  }
  return n;
}

IRS_FORCE_INLINE void Step(const Table& table, const uint8_t*& cur,
                           uint8_t*& out) noexcept {
  const uint64_t word = Load64(cur);
  const uint32_t code = table.short_codes[word & 0xFFFF];
  const Symbol s = table.hash[SlotOf(word)];
  const bool match = (s.icl < kIclFree) & (s.num == (word & KeptBits(s.icl)));
  out[0] = static_cast<uint8_t>(match ? Code(s) : code);
  out[1] = static_cast<uint8_t>(word);
  out += match ? 1 : 1 + ((code & kCodeBase) >> 8);
  cur += match ? Length(s) : code >> kLenBits;
}

constexpr size_t kLanes = 4;
constexpr size_t kLaneMinLength = 12;
constexpr size_t kShortRow = 16;

class Lanes {
 public:
  Lanes(const Encoder& encoder, const size_t* lengths,
        const uint8_t* const* strings, size_t* out_lengths,
        uint8_t** out_strings) noexcept
    : _table{encoder.table},
      _lengths{lengths},
      _strings{strings},
      _out_lengths{out_lengths},
      _out_strings{out_strings},
      _terminator{static_cast<uint8_t>(encoder.table.terminator)} {}

  IRS_NO_INLINE void Run(size_t n, uint8_t* out) noexcept {
    uint8_t* base = out;
    for (size_t j = 0; j < kLanes; ++j) {
      Lane& lane = _lanes[j];
      lane.first = j * n / kLanes;
      lane.end = (j + 1) * n / kLanes;
      lane.base = base;
      lane.out = base;
      Start(lane, lane.first);
      for (size_t row = lane.first; row < lane.end; ++row) {
        base += 2 * _lengths[row] + 7;
      }
    }
    Interleave();
    const Table& table = _table;
    for (Lane& lane : _lanes) {
      while (lane.row < lane.end) {
        const uint8_t* cur = lane.cur;
        const uint8_t* const stop = lane.stop;
        uint8_t* out = lane.out;
        while (cur < stop) {
          Step(table, cur, out);
        }
        lane.cur = cur;
        lane.out = out;
        Advance(lane);
      }
    }
    uint8_t* dst = _lanes[0].out;
    for (size_t j = 1; j < kLanes; ++j) {
      const Lane& lane = _lanes[j];
      const auto size = static_cast<size_t>(lane.out - lane.base);
      const auto shift = lane.base - dst;
      std::memmove(dst, lane.base, size);
      for (size_t row = lane.first; row < lane.end; ++row) {
        _out_strings[row] -= shift;
      }
      dst += size;
    }
  }

 private:
  struct Lane {
    const uint8_t* cur = nullptr;
    const uint8_t* stop = nullptr;
    uint8_t* out = nullptr;
    uint8_t* base = nullptr;
    size_t row = 0;
    size_t first = 0;
    size_t end = 0;
    bool tail = false;
    alignas(16) uint8_t buf[16];
  };

  IRS_FORCE_INLINE void Start(Lane& lane, size_t row) noexcept {
    lane.row = row;
    _out_strings[row] = lane.out;
    lane.cur = _strings[row];
    lane.stop = lane.cur + (_lengths[row] > 8 ? _lengths[row] - 8 : 0);
    lane.tail = false;
  }

  void Advance(Lane& lane) noexcept {
    const size_t row = lane.row;
    if (!lane.tail) {
      const auto tail =
        static_cast<size_t>(_strings[row] + _lengths[row] - lane.cur);
      PadTail(lane.cur, tail, _terminator, lane.buf);
      lane.cur = lane.buf;
      lane.stop = lane.buf + tail;
      lane.tail = true;
      if (_lengths[row] <= kShortRow) {
        return;
      }
      const Table& table = _table;
      const uint8_t* cur = lane.cur;
      uint8_t* out = lane.out;
      while (cur < lane.stop) {
        Step(table, cur, out);
      }
      lane.out = out;
    }
    _out_lengths[row] = static_cast<size_t>(lane.out - _out_strings[row]);
    if (++lane.row < lane.end) {
      Start(lane, lane.row);
    }
  }

  void Interleave() noexcept {
    const Table& table = _table;
    std::array<const uint8_t*, kLanes> cur;
    std::array<const uint8_t*, kLanes> stop;
    std::array<uint8_t*, kLanes> out;
    for (size_t j = 0; j < kLanes; ++j) {
      cur[j] = _lanes[j].cur;
      stop[j] = _lanes[j].stop;
      out[j] = _lanes[j].out;
    }
    for (;;) {
      ptrdiff_t room = std::numeric_limits<ptrdiff_t>::max();
#pragma clang loop unroll(full)
      for (size_t j = 0; j < kLanes; ++j) {
        while (cur[j] >= stop[j]) {
          Lane& lane = _lanes[j];
          lane.cur = cur[j];
          lane.out = out[j];
          Advance(lane);
          if (lane.row == lane.end) {
            for (size_t k = 0; k < kLanes; ++k) {
              if (k != j) {
                _lanes[k].cur = cur[k];
                _lanes[k].out = out[k];
              }
            }
            return;
          }
          cur[j] = lane.cur;
          stop[j] = lane.stop;
          out[j] = lane.out;
        }
        room = std::min(room, stop[j] - cur[j]);
      }
      for (auto steps = static_cast<size_t>(room + 7) / 8; steps != 0;
           --steps) {
        for (size_t j = 0; j < kLanes; ++j) {
          Step(table, cur[j], out[j]);
        }
      }
    }
  }

  const Table& _table;
  const size_t* _lengths;
  const uint8_t* const* _strings;
  size_t* _out_lengths;
  uint8_t** _out_strings;
  uint8_t _terminator;
  std::array<Lane, kLanes> _lanes;
};

size_t CompressScalar(const Encoder& encoder, size_t n, const size_t* lengths,
                      const uint8_t* const* strings, size_t capacity,
                      uint8_t* out, size_t* out_lengths,
                      uint8_t** out_strings) noexcept {
  if (n >= kLanes && !encoder.no_suffix_opt) {
    size_t total = 0;
    for (size_t i = 0; i < n; ++i) {
      total += lengths[i];
    }
    if ((encoder.avoid_branch || total >= kLaneMinLength * n) &&
        2 * total + 7 * n <= capacity) {
      Lanes{encoder, lengths, strings, out_lengths, out_strings}.Run(n, out);
      return n;
    }
  }
  return ResolveCompress(
    encoder, [&]<bool kNoSuffixOpt, bool kAvoidBranch> IRS_FORCE_INLINE {
      return CompressAll<kNoSuffixOpt, kAvoidBranch>(
        encoder, n, lengths, strings, capacity, out, out_lengths, out_strings);
    });
}

template<size_t kCodes, typename OnEscape>
IRS_FORCE_INLINE uint64_t Literals(uint64_t escapes, bool& escaped,
                                   OnEscape on_escape) noexcept {
  uint64_t literals = escaped;
  escapes &= ~literals;
  escaped = false;
  while (escapes != 0) {
    const auto at = static_cast<size_t>(std::countr_zero(escapes));
    on_escape(at);
    escaped = at + 1 == kCodes;
    literals |= uint64_t{2} << at;
    escapes &= ~(uint64_t{3} << at);
  }
  return literals;
}

size_t DecodedSizeScalar(const uint8_t* lengths, const uint8_t* in,
                         size_t in_size) noexcept {
  size_t size = 0;
  size_t pos = 0;
  while (pos + sizeof(uint64_t) <= in_size) {
    const auto escapes = detail::EscapeMask(Load64(in + pos));
    if (escapes == 0) [[likely]] {
      for (size_t i = 0; i < sizeof(uint64_t); ++i) {
        size += lengths[in[pos + i]];
      }
      pos += sizeof(uint64_t);
      continue;
    }
    const auto escape =
      pos + static_cast<size_t>(std::countr_zero(escapes)) / 8;
    while (pos < escape) {
      size += lengths[in[pos++]];
    }
    ++size;
    pos += 2;
  }
  while (pos < in_size) {
    if (in[pos] != kEscape) {
      size += lengths[in[pos++]];
    } else {
      ++size;
      pos += 2;
    }
  }
  return pos == in_size ? size : kCorrupt;
}

#if defined(__x86_64__)
constexpr size_t kJobs = 512;
constexpr size_t kJobLine = 511;
constexpr uint64_t kStageIn = uint64_t{1} << 18;
constexpr uint64_t kStageOut = uint64_t{1} << 19;

constexpr uint64_t Job(uint64_t out, uint64_t pos, uint64_t end,
                       uint64_t cur) noexcept {
  return out | (pos << 19) | (end << 28) | (cur << 46);
}

constexpr uint64_t JobOut(uint64_t job) noexcept {
  return job & (kStageOut - 1);
}

constexpr uint64_t JobPos(uint64_t job) noexcept {
  return (job >> 19) & (kJobs - 1);
}

constexpr uint64_t JobEnd(uint64_t job) noexcept {
  return (job >> 28) & (kStageIn - 1);
}

constexpr uint64_t JobCur(uint64_t job) noexcept { return job >> 46; }

template<size_t kUnroll>
IRS_TARGET_AVX512 IRS_FORCE_INLINE void JobStep(
  const Table& table, uint8_t* code_base, const uint8_t* stage,
  std::array<simd::U64x8, kUnroll>& jobs) noexcept {
  using V = simd::U64x8;
  const auto* hash = reinterpret_cast<const uint8_t*>(table.hash);
  V word[kUnroll];
  V code[kUnroll];
  V pos[kUnroll];
  V icl[kUnroll];
  V num[kUnroll];
  for (size_t k = 0; k < kUnroll; ++k) {
    word[k] = simd::Gather64<1>(stage, jobs[k] >> 46);
  }
  for (size_t k = 0; k < kUnroll; ++k) {
    code[k] = simd::Gather64<2>(table.short_codes, word[k] & 0xFFFF);
  }
  for (size_t k = 0; k < kUnroll; ++k) {
    pos[k] = (word[k] & 0xFFFFFF) * uint64_t{kSlotMultiplier};
  }
  for (size_t k = 0; k < kUnroll; ++k) {
    pos[k] = ((pos[k] >> (32 - kSlotBits)) & (kSlots - 1)) * sizeof(Symbol);
  }
  for (size_t k = 0; k < kUnroll; ++k) {
    icl[k] = simd::Gather64<1>(hash + 8, pos[k]);
  }
  for (size_t k = 0; k < kUnroll; ++k) {
    num[k] = simd::Gather64<1>(hash, pos[k]);
  }
  for (size_t k = 0; k < kUnroll; ++k) {
    const V kept = (V{} + ~uint64_t{0}) >> (icl[k] & 0xFF);
    const uint8_t match = simd::EqualMask64(num[k], word[k] & kept) &
                          simd::LessMask64(icl[k], V{} + kIclFree);
    code[k] = simd::Blend64(match, code[k], icl[k] >> 16);
  }
  for (size_t k = 0; k < kUnroll; ++k) {
    simd::Scatter64(code_base, jobs[k] & (kStageOut - 1),
                    ((word[k] & 0xFF) << 8) | (code[k] & 0xFF));
  }
  for (size_t k = 0; k < kUnroll; ++k) {
    const V c = code[k] & 0xFFFF;
    jobs[k] += ((c >> kLenBits) << 46) + 1 + ((c >> 8) & 1);
  }
}

IRS_TARGET_AVX512 size_t CompressJobs512(const Table& table, uint8_t* code_base,
                                         const uint8_t* stage,
                                         const uint64_t* input,
                                         uint64_t* output, size_t n) noexcept {
  using V = simd::U64x8;
  SDB_ASSERT(n >= 3 * 8 && n <= kJobs);
  const uint64_t* const end = input + n;
  std::array<V, 3> jobs{};
  std::array<uint8_t, 3> load = {255, 255, 255};
  std::array<uint32_t, 3> delta = {8, 8, 8};
  while (input + delta[0] + delta[1] + delta[2] < end) {
    for (size_t k = 0; k < 3; ++k) {
      jobs[k] = simd::ExpandLoad64(jobs[k], load[k], input);
      input += delta[k];
    }
    JobStep(table, code_base, stage, jobs);
    for (size_t k = 0; k < 3; ++k) {
      load[k] =
        simd::EqualMask64(jobs[k] >> 46, (jobs[k] >> 28) & (kStageIn - 1));
      delta[k] = static_cast<uint32_t>(std::popcount(load[k]));
      simd::CompressStore64(output, load[k], jobs[k]);
      output += delta[k];
    }
  }
  const auto processed = static_cast<size_t>(n - (end - input));
  for (size_t k = 3; k-- > 0;) {
    const auto unfinished = static_cast<uint8_t>(~load[k]);
    simd::CompressStore64(output, unfinished, jobs[k]);
    output += std::popcount(unfinished);
  }
  return processed;
}

class Staged {
 public:
  Staged(const Encoder& encoder, uint8_t* stage, uint8_t* code_base) noexcept
    : _table{encoder.table},
      _stage{stage},
      _code_base{code_base},
      _terminator{static_cast<uint8_t>(encoder.table.terminator)} {}

  size_t Run(size_t n, const size_t* lengths, const uint8_t* const* strings,
             size_t capacity, uint8_t* dst, size_t* out_lengths,
             uint8_t** out_strings) noexcept {
    uint8_t* const lim = dst + capacity;
    size_t line = 0;
    size_t in_off = 0;
    size_t out_off = 0;
    size_t batch = 0;
    size_t empty = 0;
    size_t budget = capacity;
    while (line < n) {
      const size_t prev = line;
      size_t cur_off = 0;
      if (lengths[line] * 2 + 7 > budget) {
        break;
      }
      budget -= lengths[line] * 2;
      out_strings[line] = nullptr;
      out_lengths[line] = 0;
      do {
        const size_t chunk = lengths[line] - cur_off;
        const uint64_t job = Job(out_off, batch, in_off + chunk, in_off);
        out_off += 7 + 2 * chunk;
        if (out_off <= kStageOut) {
          _input[batch] = job;
          _job_line[batch] = line;
          if (chunk == 0) {
            ++empty;
          } else {
            std::memcpy(_stage + in_off, strings[line] + cur_off, chunk);
            in_off += chunk;
            cur_off += chunk;
            _stage[in_off++] = _terminator;
          }
          ++batch;
        }
        if (batch == kJobs || out_off > kStageOut || ++line >= n ||
            lengths[line] * 2 + 7 > budget) {
          std::memset(_stage + in_off, 0, sizeof(uint64_t));
          Flush(batch, empty);
          for (size_t i = 0; i < batch; ++i) {
            const size_t row = _job_line[i];
            const size_t size = JobEnd(_input[i]);
            if (!out_strings[row]) {
              out_strings[row] = dst;
            }
            out_lengths[row] += size;
            std::memcpy(dst, _code_base + JobOut(_input[i]), size);
            dst += size;
          }
          in_off = out_off = batch = empty = 0;
          budget = static_cast<size_t>(lim - dst);
        }
      } while (line == prev);
    }
    return line;
  }

 private:
  void Flush(size_t batch, size_t empty) noexcept {
    if (batch - empty >= 32) {
      uint16_t order[kJobs + 1] = {};
      for (size_t i = 0; i < batch; ++i) {
        ++order[kJobs - (JobEnd(_input[i]) - JobCur(_input[i]))];
      }
      for (size_t i = 1; i <= kJobs; ++i) {
        order[i] += order[i - 1];
      }
      uint64_t sorted[kJobs];
      for (size_t i = 0; i < batch; ++i) {
        const size_t length = JobEnd(_input[i]) - JobCur(_input[i]);
        sorted[order[kJobLine - length]++] = _input[i];
      }
      size_t done = CompressJobs512(_table, _code_base, _stage, sorted, _output,
                                    batch - empty);
      for (; done < batch; ++done) {
        _output[done] = sorted[done];
      }
    } else {
      std::memcpy(_output, _input, batch * sizeof(uint64_t));
    }
    const Table& table = _table;
    for (size_t i = 0; i < batch; ++i) {
      uint64_t job = _output[i];
      uint64_t out_off = JobOut(job);
      if (JobCur(job) < JobEnd(job)) {
        const uint8_t* cur = _stage + JobCur(job);
        const uint8_t* const end = _stage + JobEnd(job);
        uint8_t* out = _code_base + out_off;
        while (cur < end) {
          Step(table, cur, out);
        }
        out_off = static_cast<uint64_t>(out - _code_base);
      }
      const uint64_t start = JobOut(_input[JobPos(job)]);
      _input[JobPos(job)] = Job(start, JobPos(job), out_off - start, 0);
    }
  }

  const Table& _table;
  uint8_t* _stage;
  uint8_t* _code_base;
  uint8_t _terminator;
  uint64_t _input[kJobs];
  uint64_t _output[kJobs];
  size_t _job_line[kJobs];
};

size_t Compress512(const Encoder& encoder, size_t n, const size_t* lengths,
                   const uint8_t* const* strings, size_t capacity, uint8_t* out,
                   size_t* out_lengths, uint8_t** out_strings) {
  size_t in_bytes = 0;
  size_t out_bytes = 0;
  for (size_t i = 0; i < n; ++i) {
    if (lengths[i] <= kJobLine) {
      in_bytes += lengths[i] + 1;
      out_bytes += 2 * lengths[i] + 7;
    }
  }
  in_bytes = std::min<size_t>(in_bytes, kStageIn) + sizeof(uint64_t);
  out_bytes = std::min<size_t>(out_bytes, kStageOut);
  const auto stage =
    std::make_unique_for_overwrite<uint8_t[]>(in_bytes + out_bytes);
  const uint8_t* const begin = out;
  size_t done = 0;
  while (done < n) {
    const bool fits = lengths[done] <= kJobLine;
    size_t end = done + 1;
    while (end < n && (lengths[end] <= kJobLine) == fits) {
      ++end;
    }
    const size_t count = end - done;
    const auto budget = capacity - static_cast<size_t>(out - begin);
    const size_t compressed =
      fits
        ? Staged{encoder, stage.get(), stage.get() + in_bytes}.Run(
            count, lengths + done, strings + done, budget, out,
            out_lengths + done, out_strings + done)
        : CompressScalar(encoder, count, lengths + done, strings + done, budget,
                         out, out_lengths + done, out_strings + done);
    if (compressed > 0) {
      out =
        out_strings[done + compressed - 1] + out_lengths[done + compressed - 1];
    }
    done += compressed;
    if (compressed < count) {
      break;
    }
  }
  return done;
}

template<bool kEscapes>
IRS_TARGET_AVX512_VBMI2 size_t DecodedSize512(const uint8_t* lengths,
                                              const uint8_t* in,
                                              size_t in_size) noexcept {
  const auto lengths_a = _mm512_loadu_si512(lengths);
  const auto lengths_b = _mm512_loadu_si512(lengths + 64);
  const auto lengths_c = _mm512_loadu_si512(lengths + 128);
  const auto lengths_d = _mm512_loadu_si512(lengths + 192);
  const auto escape = _mm512_set1_epi8(static_cast<char>(kEscape));
  const auto zero = _mm512_setzero_si512();
  auto size = zero;
  size_t literals = 0;
  bool escaped = false;
  for (size_t pos = 0; pos < in_size; pos += 64) {
    const uint64_t block = _bzhi_u64(
      ~uint64_t{0}, static_cast<uint32_t>(std::min<size_t>(in_size - pos, 64)));
    const auto codes = _mm512_maskz_loadu_epi8(block, in + pos);
    const uint64_t escapes = _mm512_mask_cmpeq_epi8_mask(block, codes, escape);
    auto counted = block;
    if constexpr (kEscapes) {
      const auto literal =
        Literals<64>(escapes, escaped, [](size_t) IRS_FORCE_INLINE {});
      if ((literal & ~block) != 0) [[unlikely]] {
        return kCorrupt;
      }
      counted &= ~literal;
      literals += static_cast<size_t>(std::popcount(literal));
    } else if (escapes != 0) [[unlikely]] {
      return DecodedSize512<true>(lengths, in, in_size);
    }
    const auto of_codes = _mm512_mask_blend_epi8(
      _mm512_movepi8_mask(codes),
      _mm512_permutex2var_epi8(lengths_a, codes, lengths_b),
      _mm512_permutex2var_epi8(lengths_c, codes, lengths_d));
    size = _mm512_add_epi64(
      size, _mm512_sad_epu8(_mm512_maskz_mov_epi8(counted, of_codes), zero));
  }
  return escaped
           ? kCorrupt
           : static_cast<size_t>(_mm512_reduce_add_epi64(size)) + literals;
}
#endif

constexpr size_t kGroupCodes = sizeof(uint64_t);
constexpr size_t kGroupBytes = kGroupCodes * kMaxLength;
constexpr size_t kGroupGaps = std::numeric_limits<uint8_t>::max() - kGroupBytes;
constexpr size_t kRunCodes = 4096;
constexpr size_t kRunSlack = sizeof(simd::U8x64);
constexpr size_t kMinRunStrings = 16;
#if defined(__aarch64__)
constexpr size_t kLongCodes = 24;
#else
constexpr size_t kLongCodes = 40;
#endif

static_assert(kOutputSlack >= kGroupBytes);

struct Run {
  size_t Position(size_t code) const noexcept {
    return bases[code / kGroupCodes] + offsets[code];
  }

  alignas(kRunSlack) uint8_t gaps[kRunCodes + kRunSlack];
  alignas(kRunSlack) uint8_t offsets[kRunCodes + kRunSlack];
  alignas(kRunSlack) uint64_t bases[(kRunCodes + kRunSlack) / kGroupCodes];
  uint16_t escapes[kRunCodes / 2 + 1];
  size_t escape_count;
};

template<typename Bytes>
IRS_FORCE_INLINE void Locate(const Decoder& decoder, const uint8_t* in,
                             size_t codes, Run& IRS_RESTRICT run) noexcept {
  constexpr size_t kBlock = sizeof(Bytes);
  using Signed = simd::Vec<int8_t, kBlock>;
  using Groups = simd::Vec<uint64_t, kBlock / kGroupCodes>;
  std::array<Signed, kMaxLength - 1> length_ends;
  for (size_t i = 0; i < length_ends.size(); ++i) {
    length_ends[i] =
      Signed{} + static_cast<int8_t>(decoder.length_ends[i] ^ 0x80);
  }
  size_t escapes = 0;
  bool escaped = false;
  Groups carry{};
  for (size_t begin = 0; begin <= codes; begin += kBlock) {
    const auto block = simd::Load<Bytes>(in + begin);
    const auto biased = __builtin_bit_cast(Signed, block ^ uint8_t{0x80});
    const auto is_escape = __builtin_bit_cast(Signed, block == kEscape);
    Signed lengths = (biased < length_ends.back()) & int8_t{kMaxLength - 1};
    for (size_t i = 0; i + 1 < length_ends.size(); ++i) {
      lengths += biased < length_ends[i];
    }
    lengths += is_escape + int8_t{1};
    if (escaped || simd::AnyLane(is_escape)) [[unlikely]] {
      uint64_t left = simd::MoveMask(is_escape);
      if (codes - begin < kBlock) {
        left &= (uint64_t{1} << (codes - begin)) - 1;
      }
      const auto literals =
        Literals<kBlock>(left, escaped, [&](size_t at) IRS_FORCE_INLINE {
          run.escapes[escapes++] = static_cast<uint16_t>(begin + at);
        });
      const auto is_literal = __builtin_convertvector(
        __builtin_bit_cast(simd::Bools<kBlock>,
                           static_cast<simd::MaskBits<kBlock>>(literals)),
        Signed);
      lengths = (lengths & (is_literal - int8_t{1})) | is_literal;
    }
    const auto own = __builtin_bit_cast(Bytes, lengths);
    auto filled =
      __builtin_bit_cast(Groups, own + simd::Load<Bytes>(run.gaps + begin));
    filled += filled << 8;
    filled += filled << 16;
    filled += filled << 32;
    simd::Store(run.offsets + begin, __builtin_bit_cast(Bytes, filled) - own);
    const auto sizes = filled >> (8 * (kGroupCodes - 1));
    auto ends = sizes;
    simd::ScanCarry(ends, carry);
    simd::Store(run.bases + begin / kGroupCodes, ends - sizes);
  }
  run.escape_count = escapes;
}

#if defined(__x86_64__)
IRS_TARGET_AVX512 void Locate512(const Decoder& decoder, const uint8_t* in,
                                 size_t codes, Run& run) noexcept {
  Locate<simd::U8x64>(decoder, in, codes, run);
}
#endif

void Locate(const Decoder& decoder, const uint8_t* in, size_t codes,
            Run& run) noexcept {
#if defined(__x86_64__)
  if (HasAvx512()) {
    Locate512(decoder, in, codes, run);
    return;
  }
#endif
  Locate<simd::U8x32>(decoder, in, codes, run);
}

void Place(const Decoder& decoder, const uint8_t* in, size_t codes,
           const Run& run, uint8_t* IRS_RESTRICT out) noexcept {
  for (size_t begin = 0; begin < codes; begin += kGroupCodes) {
    const uint64_t group = Load64(in + begin);
    auto* const to = out + run.bases[begin / kGroupCodes];
    [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
      (std::memcpy(to + run.offsets[begin + I],
                   &decoder.symbols[(group >> (8 * I)) & 0xFF],
                   sizeof(uint64_t)),
       ...);
    }(std::make_index_sequence<kGroupCodes>{});
  }
  for (size_t i = 0; i < run.escape_count; ++i) {
    const size_t at = run.escapes[i];
    out[run.Position(at)] = in[at + 1];
  }
}

template<bool kChecked>
size_t PlaceGaps(std::span<const uint32_t> sizes, const uint32_t* gaps,
                 Run& run, size_t& codes) noexcept {
  size_t code = 0;
  size_t group = 0;
  size_t group_gaps = 0;
  size_t i = 0;
  for (; i < sizes.size(); ++i) {
    if constexpr (kChecked) {
      group_gaps = (code / kGroupCodes == group ? group_gaps : 0) + gaps[i];
      group = code / kGroupCodes;
      if (group_gaps > kGroupGaps || code + sizes[i] > kRunCodes) {
        break;
      }
    }
    run.gaps[code] += static_cast<uint8_t>(gaps[i]);
    code += sizes[i];
  }
  codes = code;
  return i;
}

bool EndInsideEscape(const uint8_t* in,
                     std::span<const uint32_t> sizes) noexcept {
  const auto* end = in;
  bool ends_with_escape = false;
  for (const size_t size : sizes) {
    end += size;
    ends_with_escape |= size != 0 && end[-1] == kEscape;
  }
  if (!ends_with_escape) [[likely]] {
    return false;
  }
  for (const size_t size : sizes) {
    size_t left = size;
    while (left != 0 && in[left - 1] == kEscape) {
      --left;
    }
    if ((size - left) % 2 != 0) {
      return true;
    }
    in += size;
  }
  return false;
}

size_t DecompressRun(const Decoder& decoder, const uint8_t* in, size_t codes,
                     std::span<const uint32_t> sizes, const uint32_t* gaps,
                     Run& run, uint8_t* IRS_RESTRICT out, size_t capacity,
                     uint32_t* ends) noexcept {
  Locate(decoder, in, codes, run);
  if (run.Position(codes) > capacity ||
      (run.escape_count != 0 && EndInsideEscape(in, sizes))) {
    return kCorrupt;
  }
  Place(decoder, in, codes, run, out);
  size_t code = 0;
  size_t end = 0;
  for (size_t i = 0; i < sizes.size(); ++i) {
    code += sizes[i];
    end = std::max(end + gaps[i], run.Position(code) - run.gaps[code]);
    ends[i] = static_cast<uint32_t>(end);
  }
  return end;
}

IRS_NO_INLINE size_t DecompressLastRun(const Decoder& decoder,
                                       std::span<const uint8_t> in,
                                       std::span<const uint32_t> sizes,
                                       const uint32_t* gaps, Run& run,
                                       uint8_t* out, size_t capacity,
                                       uint32_t* ends) noexcept {
  std::array<uint8_t, kRunCodes + kRunSlack> padded;
  std::memset(absl::c_copy(in, padded.data()), 0, kRunSlack);
  return DecompressRun(decoder, padded.data(), in.size(), sizes, gaps, run, out,
                       capacity, ends);
}

}  // namespace

size_t CompressOne(const Encoder& encoder, const uint8_t* in, size_t length,
                   uint8_t* out) noexcept {
  return ResolveCompress(
    encoder, [&]<bool kNoSuffixOpt, bool kAvoidBranch> IRS_FORCE_INLINE {
      return static_cast<size_t>(
        CompressString<kNoSuffixOpt, kAvoidBranch>(encoder, in, length, out) -
        out);
    });
}

size_t Compress(const Encoder& encoder, size_t n, const size_t* lengths,
                const uint8_t* const* strings, size_t capacity, uint8_t* out,
                size_t* out_lengths, uint8_t** out_strings) {
#if defined(__x86_64__)
  if (HasAvx512()) {
    size_t total = 0;
    for (size_t i = 0; i < n; ++i) {
      total += lengths[i];
    }
    if (total > n * 12 && (n > 64 || total > (size_t{1} << 15))) {
      return Compress512(encoder, n, lengths, strings, capacity, out,
                         out_lengths, out_strings);
    }
  }
#endif
  return CompressScalar(encoder, n, lengths, strings, capacity, out,
                        out_lengths, out_strings);
}

uint32_t Import(Decoder& decoder, const uint8_t* table, size_t size) noexcept {
  if (size < 17) {
    return kOutOfBounds;
  }
  uint64_t version;
  std::memcpy(&version, table, sizeof(version));
  if ((version >> 32) != kVersion) {
    return kVersionMismatch;
  }
  if (table[8] & 1) {
    return kOutOfBounds;
  }
  uint8_t histo[8];
  std::memcpy(histo, table + 9, 8);
  size_t pos = 17;
  uint32_t code = 0;
  for (uint32_t l = 1; l <= 8; ++l) {
    const uint32_t length = (l & 7) + 1;
    for (uint32_t i = 0; i < histo[l & 7]; ++i, ++code) {
      if (code >= kMaxSymbols || pos + length > size) {
        return kOutOfBounds;
      }
      decoder.lengths[code] = static_cast<uint8_t>(length);
      decoder.symbols[code] = 0;
      std::memcpy(&decoder.symbols[code], table + pos, length);
      pos += length;
    }
    if (l < kMaxLength) {
      decoder.length_ends[l - 1] = static_cast<uint8_t>(code);
    }
  }
  while (code < kMaxSymbols) {
    decoder.symbols[code] = kCorruptSymbol;
    decoder.lengths[code++] = 8;
  }
  decoder.symbols[kEscape] = 0;
  decoder.lengths[kEscape] = 0;
  return static_cast<uint32_t>(pos);
}

size_t DecodedSize(const Decoder& decoder, const uint8_t* in,
                   size_t in_size) noexcept {
#if defined(__x86_64__)
  if (HasAvx512Vbmi2()) {
    return DecodedSize512<false>(decoder.lengths, in, in_size);
  }
#endif
  return DecodedSizeScalar(decoder.lengths, in, in_size);
}

Decompressed DecompressStrings(const Decoder& decoder,
                               std::span<const uint8_t> in,
                               std::span<const uint32_t> sizes,
                               const uint32_t* gaps, uint8_t* IRS_RESTRICT out,
                               size_t capacity, uint32_t* ends) noexcept {
  if (sizes.size() < kMinRunStrings) {
    return {};
  }
  size_t codes = 0;
  size_t gap = 0;
  for (size_t i = 0; i < sizes.size(); ++i) {
    codes += sizes[i];
    gap += gaps[i];
  }
  if (gap * kGroupCodes > codes * kGroupGaps ||
      (codes > kLongCodes * sizes.size() && !HasAvx512())) {
    return {};
  }
  Run run;
  std::memset(run.gaps, 0,
              (std::min(codes, kRunCodes) / kRunSlack + 1) * kRunSlack);
  const size_t strings = codes <= kRunCodes && gap <= kGroupGaps
                           ? PlaceGaps<false>(sizes, gaps, run, codes)
                           : PlaceGaps<true>(sizes, gaps, run, codes);
  if (strings < kMinRunStrings) {
    return {};
  }
  sizes = sizes.first(strings);
  const size_t written = codes > in.size() ? kCorrupt
                         : in.size() - codes < kRunSlack
                           ? DecompressLastRun(decoder, in.first(codes), sizes,
                                               gaps, run, out, capacity, ends)
                           : DecompressRun(decoder, in.data(), codes, sizes,
                                           gaps, run, out, capacity, ends);
  return {.strings = strings, .read = codes, .written = written};
}

size_t detail::DecompressClipped(const Decoder& decoder, const uint8_t* in,
                                 size_t in_size, uint8_t* out,
                                 size_t capacity) noexcept {
  return Decode<true>(decoder, in, in_size, out, capacity,
                      [](size_t) { return true; });
}

}  // namespace irs::fsst
