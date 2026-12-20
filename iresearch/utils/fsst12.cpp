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

#include "iresearch/utils/fsst12.hpp"

#include <absl/hash/hash.h>

#include <algorithm>
#include <bit>
#include <queue>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace irs::fsst12 {
namespace {

constexpr uint32_t kCodeMax = 4096;
constexpr uint32_t kCodeMask = kCodeMax - 1;
constexpr uint32_t kMaxLength = 8;
constexpr uint32_t kHashSize = 1 << 14;
constexpr uint32_t kGclFree = (15U << 28) | (kCodeMask << 16);
constexpr size_t kSampleTarget = size_t{1} << 17;
constexpr int64_t kSampleMax = 2 * int64_t{kSampleTarget};
constexpr uint64_t kVersion = 20190218;
constexpr uint64_t kCorruptSymbol = 32774747032022883ULL;

constexpr uint64_t Hash(uint64_t w) noexcept {
  return (w * 2971215073ULL) ^ ((w * 2971215073ULL) >> 13);
}

uint64_t Load64(const uint8_t* p) noexcept {
  uint64_t v;
  std::memcpy(&v, p, sizeof(v));
  return v;
}

struct Symbol {
  uint64_t num = 0;
  uint32_t gcl = 0;
};

constexpr uint32_t Gcl(uint32_t code, uint32_t length) noexcept {
  return (length << 28) | (code << 16) | ((kMaxLength - length) * 8);
}

uint32_t Length(const Symbol& s) noexcept { return s.gcl >> 28; }

uint32_t Code(const Symbol& s) noexcept { return (s.gcl >> 16) & kCodeMask; }

uint64_t KeptBits(uint32_t gcl) noexcept {
  return ~uint64_t{0} >> static_cast<uint8_t>(gcl);
}

uint64_t HashOf(const Symbol& s) noexcept { return Hash(s.num & 0xFFFFFFFF); }

Symbol SymbolOf(const uint8_t* begin, const uint8_t* end) noexcept {
  const auto length = static_cast<uint32_t>(end - begin);
  Symbol s;
  if (length < kMaxLength) {
    std::memcpy(&s.num, begin, length);
    s.gcl = Gcl(kCodeMask, length);
  } else {
    s.num = Load64(begin);
    s.gcl = Gcl(kCodeMask, kMaxLength);
  }
  return s;
}

Symbol Concat(const Symbol& a, const Symbol& b) noexcept {
  return {.num = (b.num << (8 * Length(a))) | a.num,
          .gcl = Gcl(kCodeMask, std::min(kMaxLength, Length(a) + Length(b)))};
}

struct Map {
  Map() {
    for (uint32_t i = 0; i < 256; ++i) {
      symbols[i] = {.num = i, .gcl = (1U << 28) | (i << 16) | 7};
    }
    const Symbol unused{.num = 0, .gcl = (1U << 28) | (kCodeMask << 16) | 7};
    for (uint32_t i = 256; i < kCodeMax; ++i) {
      symbols[i] = unused;
    }
    Clear();
  }

  void Clear() noexcept {
    for (auto& slot : hash) {
      slot = {.num = 0, .gcl = kGclFree};
    }
    for (uint32_t i = 0; i < 65536; ++i) {
      short_codes[i] = static_cast<uint16_t>(4096 | (i & 255));
    }
    std::memset(len_histo, 0, sizeof(len_histo));
    len_histo[0] = 256;
    count = 256;
  }

  bool HashInsert(const Symbol& s) noexcept {
    Symbol& slot = hash[HashOf(s) & (kHashSize - 1)];
    if (slot.gcl < kGclFree) {
      return false;
    }
    slot = {.num = s.num & KeptBits(s.gcl), .gcl = s.gcl};
    return true;
  }

  bool Add(Symbol s) noexcept {
    SDB_ASSERT(count < kCodeMax);
    const uint32_t length = Length(s);
    SDB_ASSERT(length > 1);
    s.gcl = Gcl(count, length);
    if (length == 2) {
      short_codes[s.num & 0xFFFF] = static_cast<uint16_t>(8192 + count);
    } else if (!HashInsert(s)) {
      return false;
    }
    symbols[count++] = s;
    ++len_histo[length - 1];
    return true;
  }

  uint32_t HashFind(const Symbol& s) const noexcept {
    const Symbol& slot = hash[HashOf(s) & (kHashSize - 1)];
    if (slot.gcl <= s.gcl && slot.num == (s.num & KeptBits(slot.gcl))) {
      return slot.gcl >> 16;
    }
    return 0;
  }

  uint32_t FindExpansion(const Symbol& s) const noexcept {
    if (Length(s) == 1) {
      return 4096 + static_cast<uint8_t>(s.num);
    }
    const uint32_t found = HashFind(s);
    return found ? found : short_codes[s.num & 0xFFFF];
  }

  uint16_t short_codes[65536];
  Symbol symbols[kCodeMax];
  Symbol hash[kHashSize];
  uint32_t count = 256;
  uint16_t len_histo[8] = {};
};

struct Counters {
  uint8_t count1_high[kCodeMax];
  uint8_t count1_low[kCodeMax];
  uint8_t count2_high[kCodeMax][kCodeMax / 2];
  uint8_t count2_low[kCodeMax][kCodeMax];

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
    const uint64_t low = count1_low[pos];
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
    const uint64_t low = count2_low[pos1][pos2];
    if (low) {
      --high;
    }
    return static_cast<uint32_t>((high << 8) + low);
  }
};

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

int64_t MakeSample(std::vector<size_t>& sample, size_t n,
                   const size_t* lengths) {
  size_t total = 0;
  for (size_t i = 0; i < n; ++i) {
    total += lengths[i];
  }
  size_t target = kSampleTarget;
  uint64_t prob = 256;
  if (total > kSampleTarget) {
    prob = std::max<uint64_t>(4, (256 * target) / total);
  } else {
    target = total;
  }
  uint64_t rnd = 1;
  size_t size = 0;
  size_t i;
  do {
    for (i = 0; i < n; ++i) {
      rnd = Hash(rnd);
      if ((rnd & 255) < prob) {
        sample.push_back(i);
        size += lengths[i];
        if (size >= target) {
          i = n;
        }
      }
    }
    prob *= 4;
  } while (i <= n);
  const auto sampled = static_cast<int64_t>(size);
  return sampled < kSampleMax ? sampled : kSampleMax - sampled;
}

class Builder {
 public:
  Builder(int64_t param, const std::vector<size_t>& sample,
          const size_t* lengths, const uint8_t* const* strings,
          Counters& counters)
    : _param{param},
      _sample{sample},
      _lengths{lengths},
      _strings{strings},
      _counters{counters} {}

  std::unique_ptr<Map> Build() {
    auto map = std::make_unique<Map>();
    auto best = std::make_unique<Map>();
    int64_t best_gain = -std::max(_param, kSampleMax);
    for (_frac = 14;; _frac += 38) {
      std::memset(&_counters, 0, sizeof(Counters));
      const int64_t gain = CompressCount(*map);
      if (gain >= best_gain) {
        *best = *map;
        best_gain = gain;
      }
      if (_frac >= 128) {
        break;
      }
      MakeMap(*map);
    }
    return best;
  }

 private:
  uint64_t Random(size_t i) const noexcept {
    return 1 + (Hash((i + 1) * _frac) & 127);
  }

  int64_t CompressCount(const Map& map) noexcept {
    int64_t gain = 0;
    for (size_t i = 0; i < _sample.size(); ++i) {
      const uint8_t* cur = _strings[_sample[i]];
      const uint8_t* end = cur + _lengths[_sample[i]];
      if (_param < 0 && i + 1 == _sample.size()) {
        cur -= _param;
        if (end - cur > 500) {
          end = cur + static_cast<size_t>(end - cur) * _frac / 128;
        }
      } else if (_frac < 128 && Random(i) > _frac) {
        continue;
      }
      if (cur >= end) {
        continue;
      }
      uint32_t pos1 = map.FindExpansion(SymbolOf(cur, end));
      cur += pos1 >> 12;
      pos1 &= kCodeMask;
      while (true) {
        const uint8_t* const old = cur;
        _counters.Count1Inc(pos1);
        uint32_t pos2;
        if (cur < end - 7) {
          uint64_t word = Load64(cur);
          const Symbol s =
            map.hash[Hash(static_cast<uint32_t>(word)) & (kHashSize - 1)];
          pos2 = map.short_codes[word & 0xFFFF];
          word &= KeptBits(s.gcl);
          if (s.gcl < kGclFree && s.num == word) {
            pos2 = Code(s);
            cur += Length(s);
          } else {
            cur += pos2 >> 12;
            pos2 &= kCodeMask;
          }
        } else if (cur == end) {
          break;
        } else {
          pos2 = map.FindExpansion(SymbolOf(cur, end));
          cur += pos2 >> 12;
          pos2 &= kCodeMask;
        }
        gain += 2 * (cur - old) - 3;
        if (_frac < 128) {
          _counters.Count2Inc(pos1, pos2);
        }
        pos1 = pos2;
      }
    }
    return gain;
  }

  void AddOrInc(const Symbol& s, uint32_t count) {
    const uint32_t gain = Length(s) * count;
    const auto [it, inserted] = _candidates.insert({.symbol = s, .gain = gain});
    if (!inserted) {
      const_cast<Candidate&>(*it).gain += gain;
    }
  }

  void MakeMap(Map& map) {
    _candidates.clear();
    for (uint32_t pos1 = 0; pos1 < map.count; ++pos1) {
      const uint32_t cnt1 = _counters.Count1Next(pos1);
      if (!cnt1) {
        continue;
      }
      const Symbol s1 = map.symbols[pos1];
      if (Length(s1) > 1) {
        AddOrInc(s1, cnt1);
      }
      if (_frac >= 128 || Length(s1) == kMaxLength) {
        continue;
      }
      for (uint32_t pos2 = 0; pos2 < map.count; ++pos2) {
        const uint32_t cnt2 = _counters.Count2Next(pos1, pos2);
        if (!cnt2) {
          continue;
        }
        AddOrInc(Concat(s1, map.symbols[pos2]), cnt2);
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
            std::vector<Candidate>{_candidates.begin(), _candidates.end()}};
    map.Clear();
    while (map.count < kCodeMax && !queue.empty()) {
      map.Add(queue.top().symbol);
      queue.pop();
    }
  }

  int64_t _param;
  const std::vector<size_t>& _sample;
  const size_t* _lengths;
  const uint8_t* const* _strings;
  Counters& _counters;
  containers::FlatHashSet<Candidate, CandidateHash, CandidateEq> _candidates;
  uint64_t _frac = 128;
};

}  // namespace

class Encoder {
 public:
  std::unique_ptr<Map> map;
};

void EncoderDelete::operator()(Encoder* encoder) const noexcept {
  delete encoder;
}

EncoderPtr Train(size_t n, const size_t* lengths,
                 const uint8_t* const* strings) {
  std::vector<size_t> sample;
  const int64_t param = MakeSample(sample, n ? n : 1, lengths);
  auto counters = std::make_unique_for_overwrite<Counters>();
  EncoderPtr encoder{new Encoder};
  encoder->map = Builder{param, sample, lengths, strings, *counters}.Build();
  return encoder;
}

size_t Export(const Encoder& encoder, uint8_t* out) noexcept {
  const Map& map = *encoder.map;
  const uint64_t version = (kVersion << 32) | 1;
  std::memcpy(out, &version, sizeof(version));
  std::memcpy(out + 8, map.len_histo, sizeof(map.len_histo));
  size_t pos = 24;
  for (uint32_t i = 0; i < map.count; ++i) {
    const Symbol& s = map.symbols[i];
    const uint32_t length = Length(s);
    out[pos++] = static_cast<uint8_t>(length);
    std::memcpy(out + pos, &s.num, length);
    pos += length;
  }
  return pos;
}

size_t Compress(const Encoder& encoder, size_t n, const size_t* lengths,
                const uint8_t* const* strings, size_t capacity, uint8_t* out,
                size_t* out_lengths, uint8_t** out_strings) noexcept {
  const Map& map = *encoder.map;
  const uint8_t* const lim = out + capacity;
  const auto next = [&](const uint8_t*& cur) {
    uint64_t word = Load64(cur);
    uint32_t code = map.short_codes[word & 0xFFFF];
    const Symbol s =
      map.hash[Hash(static_cast<uint32_t>(word)) & (kHashSize - 1)];
    word &= KeptBits(s.gcl);
    if (s.gcl < kGclFree && s.num == word) {
      code = s.gcl >> 16;
    }
    cur += code >> 12;
    return code & kCodeMask;
  };
  size_t line = 0;
  for (; line < n; ++line) {
    const uint8_t* cur = strings[line];
    const uint8_t* const end = cur + lengths[line];
    out_strings[line] = out;
    while (cur + 16 <= end && lim - out >= 8) {
      uint32_t res = next(cur);
      res |= next(cur) << 12;
      std::memcpy(out, &res, sizeof(res));
      out += 3;
    }
    while (cur < end) {
      uint32_t code = map.FindExpansion(SymbolOf(cur, end));
      uint32_t res = code & kCodeMask;
      if (out + 8 > lim) {
        return line;
      }
      cur += code >> 12;
      if (cur >= end) {
        std::memcpy(out, &res, sizeof(res));
        out += 2;
        break;
      }
      code = map.FindExpansion(SymbolOf(cur, end));
      res |= (code & kCodeMask) << 12;
      cur += code >> 12;
      std::memcpy(out, &res, sizeof(res));
      out += 3;
    }
    out_lengths[line] = static_cast<size_t>(out - out_strings[line]);
  }
  return line;
}

uint32_t Import(Decoder& decoder, const uint8_t* table, size_t size) noexcept {
  if (size < 24) {
    return kOutOfBounds;
  }
  uint64_t version;
  std::memcpy(&version, table, sizeof(version));
  if ((version >> 32) != kVersion) {
    return kVersionMismatch;
  }
  uint16_t histo[8];
  std::memcpy(histo, table + 8, sizeof(histo));
  uint64_t count = 0;
  for (const uint16_t h : histo) {
    count += h;
  }
  if (count > kMaxSymbols) {
    return kOutOfBounds;
  }
  size_t pos = 24;
  for (uint32_t i = 0; i < count; ++i) {
    if (pos >= size) {
      return kOutOfBounds;
    }
    const uint32_t length = table[pos++];
    if (length < 1 || length > 8 || length > size - pos) {
      return kOutOfBounds;
    }
    decoder.lengths[i] = static_cast<uint8_t>(length);
    uint64_t symbol = 0;
    if (size - pos >= 8) {
      std::memcpy(&symbol, table + pos, 8);
      symbol &= ~uint64_t{0} >> (64 - 8 * length);
    } else {
      std::memcpy(&symbol, table + pos, length);
    }
    decoder.symbols[i] = symbol;
    pos += length;
  }
  for (auto i = static_cast<uint32_t>(count); i < kMaxSymbols; ++i) {
    decoder.symbols[i] = kCorruptSymbol;
    decoder.lengths[i] = 8;
  }
  return static_cast<uint32_t>(pos);
}

}  // namespace irs::fsst12
