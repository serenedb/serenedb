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

#include "iresearch/utils/fsst.hpp"

#include <absl/hash/hash.h>

#include <algorithm>
#include <array>
#include <queue>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace irs::fsst {
namespace {

constexpr uint32_t kCodeBase = 256;
constexpr uint32_t kCodeMax = 512;
constexpr uint32_t kCodeMask = kCodeMax - 1;
constexpr uint32_t kLenBits = 12;
constexpr uint32_t kMaxLength = 8;
constexpr uint32_t kHashSize = 1024;
constexpr uint64_t kIclFree =
  (uint64_t{15} << 28) | (uint64_t{kCodeMask} << 16);
constexpr size_t kSampleTarget = size_t{1} << 14;
constexpr size_t kSampleMax = 2 * kSampleTarget;
constexpr size_t kSampleLine = 512;
constexpr uint64_t kVersion = 20190218;
constexpr uint64_t kCorruptSymbol = 32774747032022883ULL;

constexpr uint64_t Hash(uint64_t w) noexcept {
  return (w * 2971215073ULL) ^ ((w * 2971215073ULL) >> 15);
}

IRS_FORCE_INLINE uint64_t Load64(const uint8_t* p) noexcept {
  uint64_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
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

IRS_FORCE_INLINE size_t HashOf(const Symbol& s) noexcept {
  return Hash(s.num & 0xFFFFFF);
}

IRS_FORCE_INLINE Symbol SymbolOf(const uint8_t* begin,
                                 const uint8_t* end) noexcept {
  const auto length =
    std::min<uint32_t>(kMaxLength, static_cast<uint32_t>(end - begin));
  Symbol s;
  std::memcpy(&s.num, begin, length);
  s.icl = Icl(kCodeMax, length);
  return s;
}

Symbol Concat(const Symbol& a, const Symbol& b) noexcept {
  const uint32_t length = std::min(kMaxLength, Length(a) + Length(b));
  return {.num = (b.num << (8 * Length(a))) | a.num,
          .icl = Icl(kCodeMask, length)};
}

struct Candidate {
  Symbol symbol;
  uint32_t gain = 0;
};

struct CandidateEq {
  bool operator()(const Candidate& a, const Candidate& b) const noexcept {
    return a.symbol.num == b.symbol.num && Length(a.symbol) == Length(b.symbol);
  }
};

struct CandidateHash {
  size_t operator()(const Candidate& c) const noexcept {
    return absl::HashOf(c.symbol.num, Length(c.symbol));
  }
};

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
    for (uint32_t i = 0; i < 65536; ++i) {
      short_codes[i] = static_cast<uint16_t>((1 << kLenBits) | (i & 255));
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
        hash[HashOf(s) & (kHashSize - 1)] = {.num = 0, .icl = kIclFree};
      }
    }
    count = 0;
  }

  bool HashInsert(const Symbol& s) noexcept {
    Symbol& slot = hash[HashOf(s) & (kHashSize - 1)];
    if (slot.icl < kIclFree) {
      return false;
    }
    slot = {.num = s.num & KeptBits(s.icl), .icl = s.icl};
    return true;
  }

  bool Add(Symbol s) noexcept {
    SDB_ASSERT(kCodeBase + count < kCodeMax);
    const uint32_t length = Length(s);
    s.icl = Icl(kCodeBase + count, length);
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
    const Symbol& slot = hash[HashOf(s) & (kHashSize - 1)];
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
    symbols[new_code[0] = 0] = symbols[kCodeBase];
    for (uint32_t i = 0, j = rsum[2]; i < count; ++i) {
      Symbol s1 = symbols[kCodeBase + i];
      const uint32_t length = Length(s1);
      uint32_t opt = (length == 2) * count;
      if (opt) {
        const uint16_t first2 = First2(s1);
        for (uint32_t k = 0; k < opt; ++k) {
          const Symbol& s2 = symbols[kCodeBase + k];
          if (k != i && Length(s2) > 1 && first2 == First2(s2)) {
            opt = 0;
          }
        }
        new_code[i] = static_cast<uint8_t>(opt ? suffix_lim++ : --j);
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
    for (uint32_t i = 0; i < 65536; ++i) {
      if ((short_codes[i] & kCodeMask) >= kCodeBase) {
        short_codes[i] =
          static_cast<uint16_t>(new_code[static_cast<uint8_t>(short_codes[i])] +
                                (short_codes[i] & (15 << kLenBits)));
      } else {
        short_codes[i] = byte_codes[i & 0xFF];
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
  Symbol hash[kHashSize];
  uint16_t count = 0;
  uint16_t suffix_lim = kCodeMax;
  uint16_t terminator = 0;
  uint16_t len_histo[9] = {};
};

struct Counters {
  uint8_t count1_high[kCodeMax];
  uint8_t count1_low[kCodeMax];
  uint8_t count2_high[kCodeMax][kCodeMax / 2];
  uint8_t count2_low[kCodeMax][kCodeMax];

  void Count1Set(uint32_t pos, uint16_t value) noexcept {
    count1_low[pos] = static_cast<uint8_t>(value & 255);
    count1_high[pos] = static_cast<uint8_t>(value >> 8);
  }

  void Count1Inc(uint32_t pos) noexcept {
    if (!count1_low[pos]++) {
      ++count1_high[pos];
    }
  }

  void Count2Inc(uint32_t pos1, uint32_t pos2) noexcept {
    if (!count2_low[pos1][pos2]++) {
      count2_high[pos1][pos2 >> 1] += 1 << ((pos2 & 1) << 2);
    }
  }

  uint32_t Count1Next(uint32_t& pos) const noexcept {
    uint64_t high = Load64(&count1_high[pos]);
    const uint32_t zero = high ? (std::countr_zero(high) >> 3) : 7;
    high = (high >> (zero << 3)) & 255;
    if ((pos += zero) >= kCodeMax || !high) {
      return 0;
    }
    const uint32_t low = count1_low[pos];
    if (low) {
      --high;
    }
    return static_cast<uint32_t>((high << 8) + low);
  }

  uint32_t Count2Next(uint32_t pos1, uint32_t& pos2) const noexcept {
    uint64_t high = Load64(&count2_high[pos1][pos2 >> 1]);
    high >>= (pos2 & 1) << 2;
    const uint32_t zero =
      high ? (std::countr_zero(high) >> 2) : (15 - (pos2 & 1));
    high = (high >> (zero << 2)) & 15;
    if ((pos2 += zero) >= kCodeMax || !high) {
      return 0;
    }
    const uint32_t low = count2_low[pos1][pos2];
    if (low) {
      --high;
    }
    return static_cast<uint32_t>((high << 8) + low);
  }

  void Clear1() noexcept {
    std::memset(count1_high, 0, sizeof(count1_high));
    std::memset(count1_low, 0, sizeof(count1_low));
  }
};

struct Sample {
  std::vector<const uint8_t*> lines;
  std::vector<size_t> lengths;
  std::unique_ptr<uint8_t[]> buffer;
};

Sample MakeSample(size_t n, const size_t* lengths,
                  const uint8_t* const* strings) {
  Sample sample;
  size_t total = 0;
  for (size_t i = 0; i < n; ++i) {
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
  uint64_t rnd = Hash(4637947);
  while (buf < lim) {
    rnd = Hash(rnd);
    size_t line = rnd % n;
    while (lengths[line] == 0) {
      if (++line == n) {
        line = 0;
      }
    }
    const size_t chunks = 1 + ((lengths[line] - 1) / kSampleLine);
    rnd = Hash(rnd);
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
    return static_cast<uint32_t>(1 + (Hash((i + 1) * frac) & 127));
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
        if (Length(table.symbols[code1]) != 1) {
          counters.Count1Inc(*start);
        }
        if (cur == end) {
          break;
        }
        start = cur;
        if (cur < end - 7) {
          uint64_t word = Load64(cur);
          const Symbol s = table.hash[Hash(word & 0xFFFFFF) & (kHashSize - 1)];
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
          if (cur - start > 1) {
            counters.Count2Inc(code1, *start);
          }
        }
        code1 = code2;
      }
    }
    return gain;
  }

  void AddOrInc(Symbol s, uint64_t count) {
    if (count < (5 * frac) / 128) {
      return;
    }
    const auto gain = static_cast<uint32_t>(count * Length(s));
    const auto [it, inserted] = candidates.insert({.symbol = s, .gain = gain});
    if (!inserted) {
      const_cast<Candidate&>(*it).gain += gain;
    }
  }

  void MakeTable(Table& st) {
    candidates.clear();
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
      for (uint32_t pos2 = 0; pos2 < kCodeBase + st.count; ++pos2) {
        const uint32_t cnt2 = counters.Count2Next(pos1, pos2);
        if (!cnt2) {
          continue;
        }
        const Symbol s2 = st.symbols[pos2];
        if (static_cast<char>(First(s2)) != terminator_char) {
          AddOrInc(Concat(s1, s2), cnt2);
        }
      }
    }
    const auto lower = [](const Candidate& a, const Candidate& b) {
      if (a.gain != b.gain) {
        return a.gain < b.gain;
      }
      if (a.symbol.num != b.symbol.num) {
        return a.symbol.num > b.symbol.num;
      }
      return Length(a.symbol) < Length(b.symbol);
    };
    std::priority_queue<Candidate, std::vector<Candidate>, decltype(lower)>
      queue{lower,
            std::vector<Candidate>{candidates.begin(), candidates.end()}};
    st.Clear();
    while (st.count < kMaxSymbols && !queue.empty()) {
      st.Add(queue.top().symbol);
      queue.pop();
    }
  }

  const Sample& sample;
  Counters& counters;
  Table& table;
  containers::FlatHashSet<Candidate, CandidateHash, CandidateEq> candidates;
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
  auto counters = std::make_unique_for_overwrite<Counters>();
  auto work = std::make_unique<Table>();
  work->terminator = Terminator(sample);
  Builder builder{sample, *counters, *work};
  int best_gain = -static_cast<int>(kSampleMax);
  uint8_t best_counters[2 * kCodeMax];
  Symbol best_symbols[kCodeMax - kCodeBase];
  uint16_t best_count = 0;
  for (builder.frac = 8;; builder.frac += 30) {
    if (builder.frac < 128) {
      std::memset(counters.get(), 0, sizeof(Counters));
    } else {
      counters->Clear1();
    }
    const int gain = builder.CompressCount();
    if (gain >= best_gain) {
      std::memcpy(best_counters, counters->count1_high, kCodeMax);
      std::memcpy(best_counters + kCodeMax, counters->count1_low, kCodeMax);
      best_count = work->count;
      std::memcpy(best_symbols, work->symbols + kCodeBase,
                  best_count * sizeof(Symbol));
      best_gain = gain;
    }
    if (builder.frac >= 128) {
      break;
    }
    builder.MakeTable(*work);
  }
  EncoderPtr encoder{new Encoder};
  Table& best = encoder->table;
  best.terminator = work->terminator;
  best.count = best_count;
  std::memcpy(best.symbols + kCodeBase, best_symbols,
              best_count * sizeof(Symbol));
  work.reset();
  std::memcpy(counters->count1_high, best_counters, kCodeMax);
  std::memcpy(counters->count1_low, best_counters + kCodeMax, kCodeMax);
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
    const Symbol s = table.hash[Hash(word & 0xFFFFFF) & (kHashSize - 1)];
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
size_t CompressAll(const Encoder& encoder, size_t n, const size_t* lengths,
                   const uint8_t* const* strings, size_t capacity, uint8_t* out,
                   size_t* out_lengths, uint8_t** out_strings) noexcept {
  const uint8_t* const lim = out + capacity;
  uint8_t buf[8 + 1 + 8] = {};
  const auto terminator = static_cast<uint8_t>(encoder.table.terminator);
  for (size_t i = 0; i < n; ++i) {
    out_strings[i] = out;
    const size_t length = lengths[i];
    if (2 * length + 7 > static_cast<size_t>(lim - out)) {
      return i;
    }
    const uint8_t* const begin = strings[i];
    const uint8_t* const stop = CompressRun<kNoSuffixOpt, kAvoidBranch>(
      encoder, begin, begin + (length > 8 ? length - 8 : 0), out);
    const auto tail = static_cast<size_t>(begin + length - stop);
    std::memcpy(buf, stop, tail);
    buf[tail] = terminator;
    CompressRun<kNoSuffixOpt, kAvoidBranch>(encoder, buf, buf + tail, out);
    out_lengths[i] = static_cast<size_t>(out - out_strings[i]);
  }
  return n;
}

IRS_FORCE_INLINE void Step(const Table& table, const uint8_t*& cur,
                           uint8_t*& out) noexcept {
  const uint64_t word = Load64(cur);
  const uint32_t code = table.short_codes[word & 0xFFFF];
  const Symbol s = table.hash[Hash(word & 0xFFFFFF) & (kHashSize - 1)];
  const bool match = (s.icl < kIclFree) & (s.num == (word & KeptBits(s.icl)));
  out[0] = static_cast<uint8_t>(match ? Code(s) : code);
  out[1] = static_cast<uint8_t>(word);
  out += match ? 1 : 1 + ((code & kCodeBase) >> 8);
  cur += match ? Length(s) : code >> kLenBits;
}

constexpr size_t kLanes = 4;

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

  void Run(size_t n, uint8_t* out) noexcept {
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
    for (Lane& lane : _lanes) {
      while (lane.row < lane.end) {
        while (lane.cur < lane.stop) {
          Step(_table, lane.cur, lane.out);
        }
        Finish(lane);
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
  };

  IRS_FORCE_INLINE void Start(Lane& lane, size_t row) noexcept {
    lane.row = row;
    _out_strings[row] = lane.out;
    lane.cur = _strings[row];
    lane.stop = lane.cur + (_lengths[row] > 8 ? _lengths[row] - 8 : 0);
  }

  void Finish(Lane& lane) noexcept {
    const size_t row = lane.row;
    uint8_t buf[8 + 1 + 8] = {};
    const auto tail =
      static_cast<size_t>(_strings[row] + _lengths[row] - lane.cur);
    std::memcpy(buf, lane.cur, tail);
    buf[tail] = _terminator;
    const uint8_t* cur = buf;
    while (cur < buf + tail) {
      Step(_table, cur, lane.out);
    }
    _out_lengths[row] = static_cast<size_t>(lane.out - _out_strings[row]);
    if (++lane.row < lane.end) {
      Start(lane, lane.row);
    }
  }

  void Interleave() noexcept {
    for (;;) {
      for (Lane& lane : _lanes) {
        while (lane.cur >= lane.stop) {
          Finish(lane);
          if (lane.row == lane.end) {
            return;
          }
        }
      }
      for (Lane& lane : _lanes) {
        Step(_table, lane.cur, lane.out);
      }
    }
  }

  const Table& _table;
  const size_t* _lengths;
  const uint8_t* const* _strings;
  size_t* _out_lengths;
  uint8_t** _out_strings;
  std::array<Lane, kLanes> _lanes;
  uint8_t _terminator;
};

}  // namespace

size_t Compress(const Encoder& encoder, size_t n, const size_t* lengths,
                const uint8_t* const* strings, size_t capacity, uint8_t* out,
                size_t* out_lengths, uint8_t** out_strings) noexcept {
  if (n >= kLanes) {
    size_t worst = 0;
    for (size_t i = 0; i < n; ++i) {
      worst += 2 * lengths[i] + 7;
    }
    if (worst <= capacity) {
      Lanes{encoder, lengths, strings, out_lengths, out_strings}.Run(n, out);
      return n;
    }
  }
  if (encoder.no_suffix_opt) {
    return CompressAll<true, false>(encoder, n, lengths, strings, capacity, out,
                                    out_lengths, out_strings);
  }
  if (encoder.avoid_branch) {
    return CompressAll<false, true>(encoder, n, lengths, strings, capacity, out,
                                    out_lengths, out_strings);
  }
  return CompressAll<false, false>(encoder, n, lengths, strings, capacity, out,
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
  }
  while (code < kMaxSymbols) {
    decoder.symbols[code] = kCorruptSymbol;
    decoder.lengths[code++] = 8;
  }
  return static_cast<uint32_t>(pos);
}

}  // namespace irs::fsst
