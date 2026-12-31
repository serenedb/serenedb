#pragma once
// Design A of design.md: slots, then spread, then prove. One header, no engine code, no intrinsics in the number paths.
//
// A row is known by m = key * K (K odd, drawn per statement): m can be turned back, so it is key and hash at the same time.
// Phase one keeps a table whose slots hold the group itself. When the table is full, rows go into 256 partitions as bare input.
// Phase two takes one partition at a time: a range of slots of every worker's table, and the spread rows.

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>

#include "table.hpp"

namespace fresh {

using namespace lab;
using u8 = uint8_t;
using u16 = uint16_t;
using u32 = uint32_t;
using u64 = uint64_t;
using i64 = int64_t;
using u128 = unsigned __int128;

#define FRESH_INLINE [[gnu::always_inline]] inline
#define FRESH_PASS [[gnu::noinline]]
#define FRESH_COLD [[gnu::noinline, gnu::cold, clang::preserve_most]]

template <class T>
FRESH_INLINE T Get(const void* p) {
  T v;
  __builtin_memcpy(&v, p, sizeof(T));
  return v;
}
template <class T>
FRESH_INLINE void Put(void* p, T v) {
  __builtin_memcpy(p, &v, sizeof(T));
}
// keeps clang from computing a value again (a constant per row, "same" and "not same" apart)
template <class T>
FRESH_INLINE T Hide(T v) {
  asm("" : "+r"(v));
  return v;
}

inline constexpr size_t kParts = 256;
inline constexpr int kPartBits = 8;
inline constexpr size_t kTail = 256;        // slots behind the last place, and how far a row looks at most
inline constexpr size_t kBlockRows = 256;   // rows of one partition that lie together
inline constexpr size_t kPiece = 2 << 20;   // what spread rows ask from the allocator at once
inline constexpr size_t kMostSums = 4;
inline constexpr size_t kBatch = kChunkRows;
inline constexpr size_t kEmit = 512;        // groups given out at once

// ---------------------------------------------------------------- multipliers

struct Multipliers {
  static constexpr u64 Inverse(u64 a) {
    u64 x = a;
    for (int i = 0; i < 6; ++i) x *= 2 - a * x;
    return x;
  }
  u64 k = 0x9e3779b97f4a7c15;  // a real statement draws these odd numbers
  u64 k2 = 0xd1b54a32d192ed03;
  u64 back = Inverse(k);
  u32 k32 = 0x9e3779b1;
  u32 back32 = static_cast<u32>(Inverse(k32));
};

// ---------------------------------------------------------------- keys of numbers: m, and w when 64 bits are not enough

struct None {};
template <class T>
inline constexpr size_t kBytesOf = std::is_same_v<T, None> ? 0 : sizeof(T);
template <class M>
inline constexpr M kTop = M{1} << (sizeof(M) * 8 - 1);

template <class M>
FRESH_INLINE u64 PlaceOf(M m, u64 cap) {
  if constexpr (sizeof(M) == 8) return static_cast<u64>(static_cast<u128>(m) * cap >> 64);
  else return static_cast<u64>(m) * cap >> 32;
}

// how the key of row i is read
struct Keys64 {
  using M = u64;
  using W = None;
  const u64* k;
  u64 mul;
  FRESH_INLINE u64 At(size_t i) const { return k[i] * mul; }
  FRESH_INLINE None Rest(size_t) const { return {}; }
  void Skip(size_t n) { k += n; }
};
struct Keys32 {
  using M = u32;
  using W = None;
  const u32* k;
  u32 mul;
  FRESH_INLINE u32 At(size_t i) const { return k[i] * mul; }
  FRESH_INLINE None Rest(size_t) const { return {}; }
  void Skip(size_t n) { k += n; }
};
template <class Wt>
struct KeysTwo {
  using M = u64;
  using W = Wt;
  const u64* k;
  const Wt* w;
  u64 mul, mul2;
  FRESH_INLINE u64 At(size_t i) const { return (k[i] ^ w[i] * mul2) * mul; }
  FRESH_INLINE Wt Rest(size_t i) const { return w[i]; }
  void Skip(size_t n) { k += n, w += n; }
};
template <class Mt, class Wt>
struct KeysReady {  // already multiplied: spread rows and groups of other tables
  using M = Mt;
  using W = Wt;
  const Mt* k;
  const Wt* w;
  FRESH_INLINE Mt At(size_t i) const { return k[i]; }
  FRESH_INLINE Wt Rest(size_t i) const {
    if constexpr (std::is_same_v<Wt, None>) return {};
    else return w[i];
  }
  void Skip(size_t n) {
    k += n;
    if constexpr (!std::is_same_v<Wt, None>) w += n;
  }
};

// Where the key columns stand in the two words: 8 byte columns first, then 4 byte ones, then one bit per column for NULL
struct Words {
  struct Field {
    u8 word, shift, bytes;
  };
  std::vector<Field> fields;
  u8 null_word = 0, null_shift = 0;
  bool nulls = false;
  size_t bits = 0;  // all together, more than 128 = doesn't fit

  explicit Words(const std::vector<KeyType>& keys, bool with_nulls) : nulls(with_nulls) {
    fields.resize(keys.size());
    size_t full[2] = {0, 0};
    const auto place = [&](size_t want) -> Field {
      for (u8 w = 0; w < 2; ++w)
        if (full[w] + want <= 64) {
          full[w] += want;
          return {w, static_cast<u8>(full[w] - want), static_cast<u8>(want / 8)};
        }
      full[1] = 1000;
      return {};
    };
    for (size_t c = 0; c < keys.size(); ++c) if (keys[c] != KeyType::kInt32) fields[c] = place(64);
    for (size_t c = 0; c < keys.size(); ++c) if (keys[c] == KeyType::kInt32) fields[c] = place(32);
    if (nulls) {
      const Field f = place(keys.size());
      null_word = f.word, null_shift = f.shift;
    }
    bits = full[1] ? 64 + full[1] : full[0];
  }

  void Pack(const Chunk& chunk, u64* const words[2]) const {
    for (int w = 0; w < (bits > 64 ? 2 : 1); ++w) std::memset(words[w], 0, chunk.rows * 8);
    for (size_t c = 0; c < fields.size(); ++c) {
      const Field f = fields[c];
      const KeyColumn& k = chunk.keys[c];
      u64* to = words[f.word];
      if (!k.valid) {
        if (f.bytes == 8) for (size_t i = 0; i < chunk.rows; ++i) to[i] |= static_cast<const u64*>(k.values)[i];
        else for (size_t i = 0; i < chunk.rows; ++i) to[i] |= u64{static_cast<const u32*>(k.values)[i]} << f.shift;
      } else {
        u64* flags = words[null_word];
        for (size_t i = 0; i < chunk.rows; ++i) {
          const u64 valid = k.valid[i / 64] >> (i % 64) & 1;
          const u64 v = f.bytes == 8 ? static_cast<const u64*>(k.values)[i] : u64{static_cast<const u32*>(k.values)[i]} << f.shift;
          to[i] |= v & (0 - valid);
          flags[i] |= (valid ^ 1) << (null_shift + c);
        }
      }
    }
  }
};

// ---------------------------------------------------------------- slots
// [m][w][count, 4 bytes][sums, 8 bytes each] or [m][w][states of the functions]. m = 0: empty.

enum class StateShape : u8 { kNone, kCount, kSums, kFunctions };

template <class Mt, class Wt, StateShape kStates, size_t kSums = 0>
struct Shape {
  using M = Mt;
  using W = Wt;
  static constexpr StateShape kKind = kStates;
  static constexpr bool kFunctions = kStates == StateShape::kFunctions;
  static constexpr bool kCounts = kStates == StateShape::kCount || kStates == StateShape::kSums;
  static constexpr bool kHasW = !std::is_same_v<W, None>;
  static constexpr size_t kN = kSums;
  static constexpr size_t kW = sizeof(M);
  static constexpr size_t kC = kW + kBytesOf<W>;
  static constexpr size_t kS = (kC + (kFunctions ? 0 : 4) + 7) / 8 * 8;
  static constexpr size_t kSlot = kStates == StateShape::kNone ? kC : kStates == StateShape::kCount ? kC + 4 : kS + 8 * kSums;  // functions: known at run time
};

struct Slots {
  char* at = nullptr;
  u64 cap = 0;
  u64 used = 0;
  u64 limit = 0;
  size_t slot = 0;
  size_t bytes = 0;
  size_t Dummy() const { return (cap + kTail) * slot; }  // rows that found no place write there
};

template <class S>
FRESH_INLINE size_t SlotBytes(const Slots& t) {
  if constexpr (S::kFunctions) return t.slot;
  else return S::kSlot;
}

// ---------------------------------------------------------------- what all parts of a statement share

struct Setting {
  Setup setup;
  Multipliers mul;
  Words words;
  size_t slot = 0;
  std::vector<int> sum_of;       // aggregate -> number of its input column, -1 = count
  std::vector<size_t> state_at;  // functions: aggregate -> offset in the slot
  std::vector<size_t> input_of;  // spread column -> aggregate
  std::atomic<size_t> bytes{0};
  explicit Setting(const Setup& s) : setup(s), words(s.keys, s.keys_have_nulls) {}
};

struct Args {  // the inputs of the rows at hand
  const i64* column[16];
  const Input* inputs;
  size_t skip;
};

inline char* Take(Setting& s, size_t bytes, size_t align) {
  s.bytes.fetch_add(bytes, std::memory_order_relaxed);
  return static_cast<char*>(::operator new(bytes, std::align_val_t(align)));
}
inline void Give(Setting& s, char* p, size_t bytes, size_t align) {
  if (!p) return;
  s.bytes.fetch_sub(bytes, std::memory_order_relaxed);
  ::operator delete(p, bytes, std::align_val_t(align));
}
inline void MakeSlots(Setting& s, Slots& t, u64 cap) {
  t = {};
  t.cap = cap;
  t.slot = s.slot;
  t.bytes = (cap + kTail + 1) * s.slot;
  t.at = Take(s, t.bytes, 64);
  std::memset(t.at, 0, t.bytes);
}
inline void FreeSlots(Setting& s, Slots& t) {
  Give(s, t.at, t.bytes, 64);
  t = {};
}

// ---------------------------------------------------------------- finding

// The top bit of m is always 1 in a slot. In a table of the first phase the place tells which it was.
template <class M>
FRESH_INLINE M Restore(M v, u64 place, u64 cap) {
  return PlaceOf(v, cap) <= place ? v : static_cast<M>(v ^ kTop<M>);
}

template <class S>
FRESH_INLINE void AddRow(char* slot, const Args& a, size_t i) {
  if constexpr (S::kCounts) {
    Put<u32>(slot + S::kC, Get<u32>(slot + S::kC) + 1);
    for (size_t j = 0; j < S::kN; ++j) Put<i64>(slot + S::kS + 8 * j, Get<i64>(slot + S::kS + 8 * j) + a.column[j][i]);
  }
}

template <class S, class Keys>
FRESH_INLINE bool Same(const char* slot, typename S::M key, const Keys& keys, size_t i) {
  if constexpr (S::kHasW) return Get<typename S::M>(slot) == key && Get<typename S::W>(slot + S::kW) == keys.Rest(i);
  else return Get<typename S::M>(slot) == key;
}

// The row isn't at its place: looks on, adds the group if it is new. nullptr = no room for one more group.
template <class S, class Keys>
FRESH_COLD LAB_STEP(find) char* Further(Slots& t, const Keys& keys, size_t i, u32* fresh, size_t& fresh_count) {
  using M = typename S::M;
  const M m = keys.At(i);
  const M key = m | kTop<M>;
  const size_t size = SlotBytes<S>(t);
  char* slot = t.at + PlaceOf(m, t.cap) * size;
  for (size_t step = 0; step < kTail; ++step, slot += size) {
    if (Same<S>(slot, key, keys, i)) return slot;
    if (Get<M>(slot) == 0) {
      if (t.used >= t.limit) return nullptr;
      ++t.used;
      Put<M>(slot, key);
      if constexpr (S::kHasW) Put(slot + S::kW, keys.Rest(i));
      if constexpr (S::kFunctions) fresh[fresh_count++] = static_cast<u32>(slot - t.at);
      return slot;
    }
  }
  return nullptr;
}

// Nearly every row finds its group at its place: one jump, nearly always guessed right. Returns the row at which the table was full.
template <class S, class Keys>
FRESH_PASS LAB_STEP(find) size_t FindWithJump(Slots& t, const Keys& keys_in, size_t n, const Args& args_in, u32* at, u32* fresh, size_t& fresh_count, size_t& away_out) {
  using M = typename S::M;
  const Keys keys = keys_in;
  const Args args = args_in;
  char* const base = t.at;
  const u64 cap = t.cap;
  const M top = Hide(kTop<M>);
  const size_t size = SlotBytes<S>(t);
  size_t away = 0, i = 0;
#pragma clang loop unroll_count(4)
  for (; i < n; ++i) {
    const M m = keys.At(i);
    char* slot = base + PlaceOf(m, cap) * size;
    if (!Same<S>(slot, m | top, keys, i)) [[unlikely]] {
      ++away;
      slot = Further<S>(t, keys_in, i, fresh, fresh_count);
      if (!slot) break;
    }
    if constexpr (S::kFunctions) at[i] = static_cast<u32>(slot - base);
    else AddRow<S>(slot, args, i);
  }
  away_out += away;
  return i;
}

// One pass: every row looks at the slot `step` behind its place. No jump depends on data; rows that met another key are listed for the next
// pass. kPart: all rows have the same upper bits (a partition), `skip` shifts them out. kAt: note the slot of every row instead of counting it.
template <class S, bool kPart, bool kAll, bool kAt, class Keys>
FRESH_PASS LAB_STEP(find) size_t FindPass(Slots& t, int skip, const Keys& keys_in, const u16* rows, size_t n, size_t step, u16* next, u32* at, u32* fresh, size_t& fresh_count) {
  using M = typename S::M;
  const Keys keys = keys_in;
  const u64 cap = t.cap;
  const size_t size = SlotBytes<S>(t);
  const size_t shift = step * size;
  char* const base = t.at + shift;
  const M top = Hide(kTop<M>);
  size_t left = 0, added = 0, news = fresh_count;
#pragma clang loop unroll_count(4)
  for (size_t j = 0; j < n; ++j) {
    const size_t i = kAll ? j : rows[j];
    const M m = keys.At(i);
    const size_t offset = PlaceOf(kPart ? static_cast<M>(m << skip) : m, cap) * size;
    char* slot = base + offset;
    const M key = m | top;
    M v = Get<M>(slot);
    const bool empty = v == 0;
    added += empty;
    v = __builtin_unpredictable(empty) ? key : v;
    Put<M>(slot, v);
    u32 ok = v == key;
    if constexpr (S::kHasW) {
      auto w = Get<typename S::W>(slot + S::kW);
      w = __builtin_unpredictable(empty) ? keys.Rest(i) : w;
      Put(slot + S::kW, w);
      ok &= w == keys.Rest(i);
    }
    ok = Hide(ok);
    if constexpr (kAt) at[i] = static_cast<u32>(offset + shift);
    else if constexpr (S::kCounts) Put<u32>(slot + S::kC, Get<u32>(slot + S::kC) + ok);
    if constexpr (S::kFunctions) {
      fresh[news] = static_cast<u32>(offset + shift);
      news += empty;
    }
    next[left] = static_cast<u16>(i);
    left += ok ^ 1;
  }
  t.used += added;
  fresh_count = news;
  return left;
}

// The first pass when most rows know their group: only looks at their places and writes nothing but the count.
template <class S, bool kPart, bool kAt, class Keys>
FRESH_PASS LAB_STEP(find) size_t HitsPass(Slots& t, int skip, const Keys& keys_in, size_t n, u16* next, u32* at) {
  using M = typename S::M;
  const Keys keys = keys_in;
  const u64 cap = t.cap;
  const size_t size = SlotBytes<S>(t);
  char* const base = t.at;
  const M top = Hide(kTop<M>);
  size_t left = 0;
#pragma clang loop unroll_count(4)
  for (size_t i = 0; i < n; ++i) {
    const M m = keys.At(i);
    const size_t offset = PlaceOf(kPart ? static_cast<M>(m << skip) : m, cap) * size;
    char* slot = base + offset;
    u32 ok = Get<M>(slot) == static_cast<M>(m | top);
    if constexpr (S::kHasW) ok &= Get<typename S::W>(slot + S::kW) == keys.Rest(i);
    ok = Hide(ok);
    if constexpr (kAt) at[i] = static_cast<u32>(offset);
    else if constexpr (S::kCounts) Put<u32>(slot + S::kC, Get<u32>(slot + S::kC) + ok);
    next[left] = static_cast<u16>(i);
    left += ok ^ 1;
  }
  return left;
}

// All rows find or add their group. What is returned found no slot within kTail steps and is listed in `rest`.
// `away`: rows that weren't settled by the first look. `few_new`: most rows are expected to know their group.
template <class S, bool kPart, bool kAt, class Keys>
size_t FindOrAdd(Slots& t, int skip, const Keys& keys, size_t n, u32* at, u32* fresh, size_t& fresh_count, u16* rest, size_t& away, bool few_new) {
  size_t left;
  if (few_new) {
    left = HitsPass<S, kPart, kAt>(t, skip, keys, n, rest, at);
    if (left) left = FindPass<S, kPart, false, kAt>(t, skip, keys, rest, left, 0, rest, at, fresh, fresh_count);
  } else {
    left = FindPass<S, kPart, true, kAt>(t, skip, keys, nullptr, n, 0, rest, at, fresh, fresh_count);
  }
  away += left;
  for (size_t step = 1; left && step < kTail; ++step) left = FindPass<S, kPart, false, kAt>(t, skip, keys, rest, left, step, rest, at, fresh, fresh_count);
  return left;
}

// The table is asked but takes no new groups: rows without a group are listed in `missing`.
template <class S, bool kAll, class Keys>
FRESH_PASS LAB_STEP(find) size_t AskPass(const Slots& t, const Keys& keys_in, const u16* rows, size_t n, size_t step, u16* next, u32* at, u16* missing, size_t& missing_count) {
  using M = typename S::M;
  constexpr bool kAt = S::kKind == StateShape::kSums || S::kFunctions;
  const Keys keys = keys_in;
  const u64 cap = t.cap;
  const size_t size = SlotBytes<S>(t);
  const size_t shift = step * size;
  char* const base = t.at + shift;
  const u32 dummy = static_cast<u32>(t.Dummy());
  const M top = Hide(kTop<M>);
  size_t left = 0, miss = missing_count;
#pragma clang loop unroll_count(4)
  for (size_t j = 0; j < n; ++j) {
    const size_t i = kAll ? j : rows[j];
    const M m = keys.At(i);
    const size_t offset = PlaceOf(m, cap) * size;
    char* slot = base + offset;
    const M v = Get<M>(slot);
    const bool empty = v == 0;
    u32 ok = v == static_cast<M>(m | top);
    if constexpr (S::kHasW) ok &= Get<typename S::W>(slot + S::kW) == keys.Rest(i);
    ok = Hide(ok);
    if constexpr (kAt) at[i] = __builtin_unpredictable(ok) ? static_cast<u32>(offset + shift) : dummy;
    else if constexpr (S::kCounts) Put<u32>(slot + S::kC, Get<u32>(slot + S::kC) + ok);
    next[left] = static_cast<u16>(i);
    left += (ok | empty) ^ 1;
    missing[miss] = static_cast<u16>(i);
    miss += empty;
  }
  missing_count = miss;
  return left;
}

// For tables larger than L2: ask for the lines of a few hundred rows ahead
template <class S, bool kPart, class Keys>
FRESH_PASS LAB_STEP(find) void PrefetchPlaces(const Slots& t, int skip, const Keys& keys_in, size_t from, size_t to) {
  using M = typename S::M;
  const Keys keys = keys_in;
  const u64 cap = t.cap;
  const size_t size = SlotBytes<S>(t);
  char* const base = t.at;
  for (size_t i = from; i < to; ++i) {
    const M m = keys.At(i);
    __builtin_prefetch(base + PlaceOf(kPart ? static_cast<M>(m << skip) : m, cap) * size, 1);
  }
}

// ---------------------------------------------------------------- updating

template <class S>
FRESH_PASS LAB_STEP(update) void UpdateSlots(char* base, const u32* at, const i64* const* sums, const u32* counts, size_t n) {
  if constexpr (S::kN == 2) {
    const i64 *a = sums[0], *b = sums[1];
    if (!counts) {
      for (size_t i = 0; i < n; ++i) {
        char* s = base + at[i];
        Put<u32>(s + S::kC, Get<u32>(s + S::kC) + 1);
        Put<i64>(s + S::kS, Get<i64>(s + S::kS) + a[i]);
        Put<i64>(s + S::kS + 8, Get<i64>(s + S::kS + 8) + b[i]);
      }
      return;
    }
  }
  if (counts) for (size_t i = 0; i < n; ++i) Put<u32>(base + at[i] + S::kC, Get<u32>(base + at[i] + S::kC) + counts[i]);
  else for (size_t i = 0; i < n; ++i) Put<u32>(base + at[i] + S::kC, Get<u32>(base + at[i] + S::kC) + 1);
  for (size_t j = 0; j < S::kN; ++j)
    for (size_t i = 0; i < n; ++i) {
      char* s = base + at[i] + S::kS + 8 * j;
      Put<i64>(s, Get<i64>(s) + sums[j][i]);
    }
}

LAB_STEP(add) inline void InitStates(const Setting& s, char* base, const u32* fresh, size_t n) {
  for (size_t a = 0; a < s.setup.aggregates.size(); ++a)
    for (size_t i = 0; i < n; ++i) s.setup.aggregates[a].init(reinterpret_cast<std::byte*>(base + fresh[i] + s.state_at[a]));
}

struct Pointers {
  std::byte* to[kBatch];
  const std::byte* from[kBatch];
};

LAB_STEP(update) inline void CallUpdates(const Setting& s, char* base, const u32* at, const Input* inputs, size_t skip, size_t n, Pointers& p) {
  for (size_t a = 0; a < s.setup.aggregates.size(); ++a) {
    char* to = base + s.state_at[a];
    for (size_t i = 0; i < n; ++i) p.to[i] = reinterpret_cast<std::byte*>(to + at[i]);
    Input in = inputs[a];
    u64 shifted[kBatch / 64 + 1];
    if (in.values) in.values += skip;
    if (in.valid && skip) {
      std::memset(shifted, 0, sizeof(shifted));
      for (size_t i = 0; i < n; ++i) shifted[i / 64] |= (in.valid[(i + skip) / 64] >> ((i + skip) % 64) & 1) << (i % 64);
      in.valid = shifted;
    }
    s.setup.aggregates[a].update(in, p.to, n);
  }
}

// ---------------------------------------------------------------- spread rows
// A piece of memory holds blocks of kBlockRows rows in columns: all m, then every input, then all w. Pieces are aligned to their size, so
// the cell of m gives the cells of the other columns. A partition is a list of blocks, the last one open. No pointers inside.

struct Spread {
  size_t m_bytes = 8, w_bytes = 0, columns = 0;
  size_t blocks = 0;  // per piece
  size_t input_at = 0, w_at = 0;
  char* tail[kParts];  // the cell of m for the next row of a partition
  std::vector<char*> list[kParts];
  std::vector<char*> pieces;
  size_t taken = 0;
  size_t rows = 0;

  void Init(size_t m, size_t w, size_t inputs) {
    m_bytes = m, w_bytes = w, columns = inputs;
    blocks = kPiece / (kBlockRows * (m + w + 8 * inputs));
    input_at = blocks * kBlockRows * m;
    w_at = input_at + blocks * kBlockRows * 8 * inputs;
  }
  bool Started() const { return !pieces.empty(); }
  char* NewBlock(Setting& s, size_t part) {
    if (pieces.empty() || taken == blocks) {
      pieces.push_back(Take(s, kPiece, kPiece));
      taken = 0;
    }
    char* block = pieces.back() + taken++ * kBlockRows * m_bytes;
    list[part].push_back(block);
    return block;
  }
  void Start(Setting& s) {
    for (size_t p = 0; p < kParts; ++p) tail[p] = NewBlock(s, p);
  }
  size_t RowsIn(size_t part, size_t block) const { return block + 1 < list[part].size() ? kBlockRows : static_cast<size_t>(tail[part] - list[part][block]) / m_bytes; }
  size_t RowsOf(size_t part) const { return list[part].empty() ? 0 : (list[part].size() - 1) * kBlockRows + RowsIn(part, list[part].size() - 1); }
  FRESH_INLINE static char* PieceOf(const char* cell) { return reinterpret_cast<char*>(reinterpret_cast<uintptr_t>(cell) & ~(kPiece - 1)); }
  char* InputCell(const char* cell, size_t column) const {
    char* piece = PieceOf(cell);
    return piece + input_at + column * blocks * kBlockRows * 8 + static_cast<size_t>(cell - piece) / m_bytes * 8;
  }
  char* RestCell(const char* cell) const {
    char* piece = PieceOf(cell);
    return piece + w_at + static_cast<size_t>(cell - piece) / m_bytes * w_bytes;
  }
  void Free(Setting& s) {
    for (char* p : pieces) Give(s, p, kPiece, kPiece);
    pieces.clear();
  }
};

FRESH_COLD inline char* NextBlock(Setting& s, Spread& to, size_t part) { return to.NewBlock(s, part); }

template <class S, bool kAll, bool kCells, class Keys>
FRESH_PASS LAB_STEP(add) void SpreadKeys(Setting& s, Spread& to, const Keys& keys_in, const u16* rows, size_t n, char** cells) {
  using M = typename S::M;
  constexpr int kShift = sizeof(M) * 8 - kPartBits;
  constexpr uintptr_t kEnd = kBlockRows * sizeof(M) - 1;
  const Keys keys = keys_in;
  char** const tail = to.tail;
#pragma clang loop unroll_count(4)
  for (size_t j = 0; j < n; ++j) {
    const M m = keys.At(kAll ? j : rows[j]);
    const size_t part = m >> kShift;
    char* cell = tail[part];
    Put<M>(cell, m);
    if constexpr (kCells) cells[j] = cell;
    cell += sizeof(M);
    __builtin_prefetch(cell + 64, 1);
    if ((reinterpret_cast<uintptr_t>(cell) & kEnd) == 0) [[unlikely]] cell = NextBlock(s, to, part);
    tail[part] = cell;
  }
}

template <class S, bool kAll, class Keys>
FRESH_PASS LAB_STEP(add) void SpreadRest(const Spread& to, const Keys& keys_in, const u16* rows, size_t n, char* const* cells, const i64* const* columns) {
  constexpr size_t kM = sizeof(typename S::M);
  if constexpr (S::kHasW) {
    using W = typename S::W;
    const Keys keys = keys_in;
    const size_t at = to.w_at;
    for (size_t j = 0; j < n; ++j) {
      char* piece = Spread::PieceOf(cells[j]);
      Put<W>(piece + at + static_cast<size_t>(cells[j] - piece) / kM * sizeof(W), keys.Rest(kAll ? j : rows[j]));
    }
  }
  for (size_t c = 0; c < to.columns; ++c) {
    const i64* v = columns[c];
    const size_t at = to.input_at + c * to.blocks * kBlockRows * 8;
    for (size_t j = 0; j < n; ++j) {
      if constexpr (kM == 8) {
        Put<i64>(cells[j] + at, v[kAll ? j : rows[j]]);
      } else {
        char* piece = Spread::PieceOf(cells[j]);
        Put<i64>(piece + at + static_cast<size_t>(cells[j] - piece) * (8 / kM), v[kAll ? j : rows[j]]);
      }
    }
  }
}

// ---------------------------------------------------------------- the statement

struct Part {  // what a worker leaves behind
  std::vector<Slots> tables;
  Spread spread;
};

struct Scratch {  // what the merge of a partition needs, used again for the next one
  Slots table;
  bool few_new = false;
  u32 at[kBatch], fresh[kBatch + 1], counts[kBatch], offsets[kBatch + 1];
  u16 rest[kBatch + 1];
  u64 m[kBatch + 1], w[kBatch];
  i64 sums[kMostSums][kBatch];
  i64 states[kMostSums + 1][kEmit][2];
  const std::byte* pointers[kMostSums + 1][kEmit];
  alignas(64) char values[8][kEmit * 8];
  u64 valid[8][kEmit / 64];
  Pointers call;
};

template <class S>
class Table final : public GroupBy {
 public:
  using M = typename S::M;
  using W = typename S::W;

  explicit Table(const Setup& setup) : s_(setup) {
    size_t at = S::kS;
    for (const Aggregate& a : setup.aggregates) {
      s_.state_at.push_back(at);
      at += (a.state_bytes + 7) / 8 * 8;
      const bool has_input = a.kind != AggregateKind::kCountRows;
      if (has_input) s_.input_of.push_back(s_.sum_of.size());
      s_.sum_of.push_back(has_input ? static_cast<int>(s_.input_of.size() - 1) : -1);
    }
    s_.slot = S::kFunctions ? at : S::kSlot;
  }
  ~Table() override {
    for (auto& p : parts_) {
      for (Slots& t : p->tables) FreeSlots(s_, t);
      p->spread.Free(s_);
    }
    for (auto& c : scratch_) FreeSlots(s_, c->table);
  }

  bool WantsHashes() const override { return false; }
  std::unique_ptr<Worker> NewWorker() override {
    parts_.push_back(std::make_unique<Part>());
    parts_.back()->spread.Init(sizeof(M), kBytesOf<W>, s_.input_of.size());
    return std::make_unique<Mine>(s_, *parts_.back());
  }
  size_t Bytes() const override { return s_.bytes.load(std::memory_order_relaxed); }
  size_t PartitionCount() override;
  void Merge(size_t partition) override;
  void Read(size_t partition, Sink& sink) override;

 private:
  class Mine;
  static constexpr int kShift = sizeof(M) * 8 - kPartBits;

  template <bool kAt, class Keys>
  void Into(Scratch& c, int skip, const Keys& keys, size_t n, size_t& fresh);
  void GrowMerged(Scratch& c, int skip, u64 cap);
  void MergeSlots(Scratch& c, const Slots& t, size_t partition, bool all, int skip);
  void MergeGroups(Scratch& c, const Slots& t, size_t n, int skip);
  void MergeSpread(Scratch& c, const Spread& r, size_t partition, int skip);
  void Emit(Scratch& c, const Slots& t, size_t partition, bool part, Sink& sink);
  void Unpack(Scratch& c, size_t n, std::vector<KeyColumn>& keys);
  Scratch* TakeScratch();
  void GiveScratch(Scratch* c) {
    std::lock_guard guard(lock_);
    free_.push_back(c);
  }

  Setting s_;
  std::vector<std::unique_ptr<Part>> parts_;
  std::mutex lock_;
  std::vector<std::unique_ptr<Scratch>> scratch_;
  std::vector<Scratch*> free_;
  std::array<Scratch*, kParts> of_{};
  std::atomic<u64> groups_hint_{0};
  bool one_table_ = false;
  size_t partitions_ = 1;
};

// ---------------------------------------------------------------- the first phase

template <class S>
class Table<S>::Mine final : public Worker {
 public:
  Mine(Setting& s, Part& part) : s_(s), part_(part) {
    const size_t l2 = s_.setup.l2_bytes;
    small_ = l2 / 16 / s_.slot;  // up to here an almost empty table costs nothing, it is in L1 or near
    middle_ = l2 / 4 / s_.slot;
    in_l2_ = l2 / 4 * 3 / s_.slot;
    most_ = (l2 / 4 * 3 + s_.setup.l3_bytes / 2) / s_.slot;
    Fresh();
  }

  void Add(const Chunk& chunk) override {
    Args args{};
    for (size_t c = 0; c < s_.input_of.size(); ++c) args.column[c] = chunk.inputs[s_.input_of[c]].values;
    args.inputs = chunk.inputs.data();
    const Multipliers& x = s_.mul;
    if constexpr (std::is_same_v<M, u32>) {
      Rows(Keys32{static_cast<const u32*>(chunk.keys[0].values), x.k32}, chunk.rows, args);
    } else if constexpr (!S::kHasW) {
      const u64* k = words_[0];
      if (chunk.keys.size() == 1 && !s_.words.nulls) k = static_cast<const u64*>(chunk.keys[0].values);
      else Pack(chunk);
      Rows(Keys64{k, x.k}, chunk.rows, args);
    } else {
      const u64* k = words_[0];
      const W* w = reinterpret_cast<const W*>(words_[1]);
      if (sizeof(W) == 4 && chunk.keys.size() == 2 && !s_.words.nulls) {
        const bool first = chunk.keys[0].type == KeyType::kInt32;
        k = static_cast<const u64*>(chunk.keys[first].values);
        w = static_cast<const W*>(chunk.keys[!first].values);
      } else {
        Pack(chunk);
      }
      Rows(KeysTwo<W>{k, w, x.k, x.k2}, chunk.rows, args);
    }
  }
  void Finish() override {}

 private:
  LAB_STEP(other) void Pack(const Chunk& chunk) {
    s_.words.Pack(chunk, std::array<u64*, 2>{words_[0], words_[1]}.data());
    if constexpr (sizeof(W) == 4) {
      u32* to = reinterpret_cast<u32*>(words_[1]);
      for (size_t i = 0; i < chunk.rows; ++i) Put<u32>(to + i, static_cast<u32>(words_[1][i]));
    }
  }

  Slots& Now() { return part_.tables.back(); }
  void Fresh() {
    MakeSlots(s_, part_.tables.emplace_back(), in_l2_ / 64);
    SetLimit(Now());
    seen_ = 0;
    quarter_ = half_ = {};
    mode_ = Mode::kJump;
  }
  void SetLimit(Slots& t) const { t.limit = t.cap <= small_ ? t.cap / 16 : t.cap <= middle_ ? t.cap / 8 : t.cap / 2; }

  // The table is full: a larger one, or no more new groups
  LAB_STEP(grow) void Full() {
    Slots& t = Now();
    if (t.cap < in_l2_) {
      Grow(std::min(t.cap * 4, in_l2_));
      return;
    }
    // share of the rows that found their group while the second quarter and the second half of the table were filled
    const double before = 1 - double(half_.used - quarter_.used) / double(std::max<u64>(1, half_.rows - quarter_.rows));
    const double now = 1 - double(t.used - half_.used) / double(std::max<u64>(1, seen_ - half_.rows));
    if (now - before >= 1.0 / 16 && t.cap * 2 <= most_) {
      Grow(t.cap * 2);
      return;
    }
    if (!part_.spread.Started()) part_.spread.Start(s_);
    mode_ = now >= 0.25 ? Mode::kAsk : Mode::kSpread;
    asked_ = missed_ = 0;
    if (!wait_) wait_ = seen_ * 8;
    until_ = part_.spread.rows + wait_;
  }

  void Grow(u64 cap) {
    Slots old = Now();
    Slots& t = Now();
    MakeSlots(s_, t, cap);
    SetLimit(t);
    t.used = old.used;
    const size_t size = SlotBytes<S>(t);
    const char* from = old.at;
    for (u64 place = 0, end = old.cap + kTail; place < end; ++place, from += size) {
      const M v = Get<M>(from);
      if (v == 0) continue;
      char* to = t.at + PlaceOf(Restore(v, place, old.cap), cap) * size;
      while (Get<M>(to) != 0) to += size;
      std::memcpy(to, from, size);
    }
    FreeSlots(s_, old);
  }

  template <class Keys>
  void Rows(Keys keys, size_t n, Args args) {
    while (true) {
      size_t done = n;
      switch (mode_) {
        case Mode::kJump: {
          size_t away = 0, fresh = 0;
          done = FindWithJump<S>(Now(), keys, n, args, at_, fresh_, fresh, away);
          seen_ += done;
          if constexpr (S::kFunctions) Call(args, fresh, done);
          Mark();
          if (done < n) Full();
          if (mode_ == Mode::kJump && (Now().cap > middle_ || away * 8 > n)) mode_ = Mode::kLists;
          break;
        }
        case Mode::kLists: {
          Slots& t = Now();
          if (t.used + n > t.limit) {
            if (t.cap > middle_) Full();
            else mode_ = Mode::kJump;
            continue;
          }
          Lists(t, keys, n, args);
          Mark();
          break;
        }
        case Mode::kAsk: Ask(Now(), keys, n, args); break;
        case Mode::kSpread:
          SpreadRows<true>(keys, nullptr, n, args);
          if (part_.spread.rows > until_) {  // the data may have changed: try a table again, more and more seldom
            wait_ *= 2;
            Fresh();
          }
          break;
      }
      if (done == n) return;
      n -= done;
      keys.Skip(done);
      args.skip += done;
      for (auto& v : args.column) if (v) v += done;
    }
  }

  void Mark() {
    const Slots& t = Now();
    if (t.used <= t.limit / 4) quarter_ = {seen_, t.used};
    if (t.used <= t.limit / 2) half_ = {seen_, t.used};
  }

  void Call(const Args& args, size_t fresh, size_t n) {
    char* base = Now().at;
    if (fresh) InitStates(s_, base, fresh_, fresh);
    CallUpdates(s_, base, at_, args.inputs, args.skip, n, call_);
  }

  template <class Keys>
  void Lists(Slots& t, const Keys& keys, size_t n, const Args& args) {
    constexpr bool kAt = S::kKind == StateShape::kSums || S::kFunctions;
    const size_t piece = t.bytes > s_.setup.l2_bytes ? 256 : n;
    size_t fresh = 0, away = 0;
    const u64 before = t.used;
    Keys now = keys;
    for (size_t from = 0; from < n; from += piece, now.Skip(piece)) {
      const size_t rows = std::min(piece, n - from);
      if (piece != n) PrefetchPlaces<S, false>(t, 0, now, 0, rows);
      const size_t left = FindOrAdd<S, false, kAt>(t, 0, now, rows, at_ + from, fresh_, fresh, rows_, away, few_new_);
      if (left) [[unlikely]] {
        for (size_t j = 0; j < left; ++j) {
          rows_[j] = static_cast<u16>(rows_[j] + from);
          at_[rows_[j]] = static_cast<u32>(t.Dummy());
        }
        if (!part_.spread.Started()) part_.spread.Start(s_);
        SpreadRows<false>(keys, rows_, left, args);
      }
    }
    seen_ += n;
    if constexpr (S::kFunctions) Call(args, fresh, n);
    if constexpr (S::kKind == StateShape::kSums) UpdateSlots<S>(t.at, at_, args.column, nullptr, n);
    few_new_ = (t.used - before) * 8 < n * 3;
    if (away * 16 < n && t.cap <= middle_) mode_ = Mode::kJump;
  }

  template <class Keys>
  void Ask(Slots& t, const Keys& keys, size_t n, const Args& args) {
    const size_t piece = t.bytes > s_.setup.l2_bytes ? 256 : n;
    size_t missing = 0;
    Keys now = keys;
    for (size_t from = 0; from < n; from += piece, now.Skip(piece)) {
      const size_t rows = std::min(piece, n - from);
      if (piece != n) PrefetchPlaces<S, false>(t, 0, now, 0, rows);
      const size_t before = missing;
      size_t left = AskPass<S, true>(t, now, nullptr, rows, 0, rows_, at_ + from, missing_, missing);
      for (size_t step = 1; left && step < kTail; ++step) left = AskPass<S, false>(t, now, rows_, left, step, rows_, at_ + from, missing_, missing);
      for (size_t j = 0; j < left; ++j) missing_[missing++] = rows_[j];
      for (size_t j = before; j < missing && from; ++j) missing_[j] = static_cast<u16>(missing_[j] + from);
    }
    if constexpr (S::kFunctions) Call(args, 0, n);
    if constexpr (S::kKind == StateShape::kSums) UpdateSlots<S>(t.at, at_, args.column, nullptr, n);
    SpreadRows<false>(keys, missing_, missing, args);
    asked_ += n;
    missed_ += missing;
    if (asked_ >= 64 * kBatch) {
      if (missed_ > asked_ / 4 * 3) {
        mode_ = Mode::kSpread;
        until_ = part_.spread.rows + wait_;
      }
      asked_ = missed_ = 0;
    }
  }

  template <bool kAll, class Keys>
  void SpreadRows(const Keys& keys, const u16* rows, size_t n, const Args& args) {
    constexpr bool kOnlyKey = !S::kHasW && (S::kKind == StateShape::kNone || S::kKind == StateShape::kCount);
    SpreadKeys<S, kAll, !kOnlyKey>(s_, part_.spread, keys, rows, n, cells_);
    if constexpr (!kOnlyKey) SpreadRest<S, kAll>(part_.spread, keys, rows, n, cells_, args.column);
    part_.spread.rows += n;
  }

  enum class Mode : u8 { kJump, kLists, kAsk, kSpread };
  struct Point {
    u64 rows, used;
  };

  Setting& s_;
  Part& part_;
  Mode mode_ = Mode::kJump;
  bool few_new_ = true;
  u64 small_, middle_, in_l2_, most_;
  u64 seen_ = 0, asked_ = 0, missed_ = 0, wait_ = 0, until_ = 0;
  Point quarter_{}, half_{};
  u32 at_[kBatch], fresh_[kBatch + 1];
  u16 rows_[kBatch + 1], missing_[kBatch + 1];
  char* cells_[kBatch];
  u64 words_[2][kBatch];
  Pointers call_;
};

// ---------------------------------------------------------------- the second phase

template <class S>
size_t Table<S>::PartitionCount() {
  size_t groups = 0, tables = 0, spread = 0;
  for (auto& p : parts_) {
    for (Slots& t : p->tables) groups += t.used, tables += t.used != 0;
    spread += p->spread.rows;
  }
  one_table_ = spread == 0 && tables <= 1;
  partitions_ = spread == 0 && (one_table_ || groups * s_.slot * 4 <= s_.setup.l2_bytes) ? 1 : kParts;
  return partitions_;
}

template <class S>
Scratch* Table<S>::TakeScratch() {
  std::lock_guard guard(lock_);
  if (free_.empty()) {
    scratch_.push_back(std::unique_ptr<Scratch>(new Scratch));
    s_.bytes.fetch_add(sizeof(Scratch), std::memory_order_relaxed);
    return scratch_.back().get();
  }
  Scratch* c = free_.back();
  free_.pop_back();
  return c;
}

template <class S>
LAB_STEP(grow) void Table<S>::GrowMerged(Scratch& c, int skip, u64 cap) {
  Slots old = c.table;
  Slots& t = c.table;
  MakeSlots(s_, t, cap);
  t.limit = cap / 2;
  t.used = old.used;
  const size_t size = SlotBytes<S>(t);
  const char* from = old.at;
  for (u64 place = 0, end = old.cap + kTail; place < end; ++place, from += size) {
    M v = Get<M>(from);
    if (v == 0) continue;
    if (!skip) v = Restore(v, place, old.cap);
    char* to = t.at + PlaceOf(static_cast<M>(v << skip), cap) * size;
    while (Get<M>(to) != 0) to += size;
    std::memcpy(to, from, size);
  }
  FreeSlots(s_, old);
}

// rows or groups of one partition into its table
template <class S>
template <bool kAt, class Keys>
void Table<S>::Into(Scratch& c, int skip, const Keys& keys, size_t n, size_t& fresh) {
  if (c.table.used + n > c.table.limit) GrowMerged(c, skip, c.table.cap * 2);
  size_t away = 0;
  const u64 before = c.table.used;
  const size_t left = FindOrAdd<S, true, kAt>(c.table, skip, keys, n, c.at, c.fresh, fresh, c.rest, away, c.few_new);
  c.few_new = (c.table.used - before) * 8 < n * 3;
  if (left) [[unlikely]] {
    std::fprintf(stderr, "fresh: more than %zu keys in one row of slots\n", kTail);  // needs a second multiplier, not in version 1
    std::abort();
  }
}

template <class S>
LAB_STEP(merge) void Table<S>::MergeSpread(Scratch& c, const Spread& r, size_t partition, int skip) {
  constexpr bool kAt = S::kKind == StateShape::kSums || S::kFunctions;
  const auto& list = r.list[partition];
  for (size_t b = 0; b < list.size(); ++b) {
    const char* cell = list[b];
    const size_t n = r.RowsIn(partition, b);
    if (!n) continue;
    if (b + 1 < list.size()) for (size_t line = 0; line < 512; line += 64) __builtin_prefetch(list[b + 1] + line);
    const i64* columns[16] = {};
    for (size_t k = 0; k < r.columns; ++k) columns[k] = reinterpret_cast<const i64*>(r.InputCell(cell, k));
    const W* w = nullptr;
    if constexpr (S::kHasW) w = reinterpret_cast<const W*>(r.RestCell(cell));
    size_t fresh = 0;
    Into<kAt>(c, skip, KeysReady<M, W>{reinterpret_cast<const M*>(cell), w}, n, fresh);
    if constexpr (S::kKind == StateShape::kSums) UpdateSlots<S>(c.table.at, c.at, columns, nullptr, n);
    if constexpr (S::kFunctions) {
      if (fresh) InitStates(s_, c.table.at, c.fresh, fresh);
      Input in[16];
      for (size_t a = 0; a < s_.sum_of.size(); ++a) in[a] = {s_.sum_of[a] < 0 ? nullptr : columns[s_.sum_of[a]], nullptr};
      CallUpdates(s_, c.table.at, c.at, in, 0, n, c.call);
    }
  }
}

// groups of another table: keys in c.m, their slots in c.offsets
template <class S>
void Table<S>::MergeGroups(Scratch& c, const Slots& t, size_t n, int skip) {
  if (!n) return;
  const W* w = nullptr;
  if constexpr (S::kHasW) {
    W* to = reinterpret_cast<W*>(c.w);
    for (size_t i = 0; i < n; ++i) to[i] = Get<W>(t.at + c.offsets[i] + S::kW);
    w = to;
  }
  size_t fresh = 0;
  Into<S::kKind != StateShape::kNone>(c, skip, KeysReady<M, W>{reinterpret_cast<const M*>(c.m), w}, n, fresh);
  char* base = c.table.at;
  if constexpr (S::kCounts) {
    for (size_t i = 0; i < n; ++i) c.counts[i] = Get<u32>(t.at + c.offsets[i] + S::kC);
    for (size_t k = 0; k < S::kN; ++k)
      for (size_t i = 0; i < n; ++i) c.sums[k][i] = Get<i64>(t.at + c.offsets[i] + S::kS + 8 * k);
    const i64* sums[kMostSums] = {c.sums[0], c.sums[1], c.sums[2], c.sums[3]};
    UpdateSlots<S>(base, c.at, sums, c.counts, n);
  }
  if constexpr (S::kFunctions) {
    if (fresh) InitStates(s_, base, c.fresh, fresh);
    for (size_t a = 0; a < s_.setup.aggregates.size(); ++a) {
      for (size_t i = 0; i < n; ++i) {
        c.call.from[i] = reinterpret_cast<const std::byte*>(t.at + c.offsets[i] + s_.state_at[a]);
        c.call.to[i] = reinterpret_cast<std::byte*>(base + c.at[i] + s_.state_at[a]);
      }
      s_.setup.aggregates[a].combine(c.call.from, c.call.to, n);
    }
  }
}

template <class S>
LAB_STEP(merge) void Table<S>::MergeSlots(Scratch& c, const Slots& t, size_t partition, bool all, int skip) {
  if (!t.used) return;
  const size_t size = SlotBytes<S>(t);
  const auto border = [&](size_t p) { return p >= kParts ? t.cap : PlaceOf(static_cast<M>(static_cast<M>(p) << kShift), t.cap); };
  u64 place = all ? 0 : border(partition);
  const u64 end = all ? t.cap : border(partition + 1);
  M* m = reinterpret_cast<M*>(c.m);
  size_t n = 0;
  const char* slot = t.at + place * size;
  for (; place < t.cap + kTail; ++place, slot += size) {
    const M v = Get<M>(slot);
    if (v == 0 && place >= end) break;
    const M full = Restore(v, place, t.cap);
    m[n] = full;
    c.offsets[n] = static_cast<u32>(slot - t.at);
    n += v != 0 && (all || full >> kShift == partition);
    if (n == kBatch) MergeGroups(c, t, n, skip), n = 0;
  }
  MergeGroups(c, t, n, skip);
}

template <class S>
void Table<S>::Merge(size_t partition) {
  if (one_table_) return;
  Scratch* c = of_[partition] = TakeScratch();
  const bool all = partitions_ == 1;
  size_t rows = 0;
  for (auto& p : parts_) {
    rows += p->spread.RowsOf(partition);
    for (Slots& t : p->tables) rows += all ? t.used : t.used / kParts + 1;
  }
  // as many slots as the partitions before this one needed, or what fits half of L2
  const u64 hint = groups_hint_.load(std::memory_order_relaxed);
  const u64 groups = hint ? hint + hint / 8 : std::min<u64>(rows, s_.setup.l2_bytes / 4 / s_.slot);
  const u64 want = (groups + kBatch) * 2;
  if (c->table.cap < want || c->table.cap > want * 2) {
    FreeSlots(s_, c->table);
    MakeSlots(s_, c->table, want + want / 8);
  } else {
    std::memset(c->table.at, 0, c->table.bytes);
    c->table.used = 0;
  }
  c->table.limit = c->table.cap / 2;
  const int skip = all ? 0 : kPartBits;
  for (auto& p : parts_)
    for (Slots& t : p->tables) MergeSlots(*c, t, partition, all, skip);
  for (auto& p : parts_)
    if (p->spread.Started()) MergeSpread(*c, p->spread, partition, skip);
  u64 seen = groups_hint_.load(std::memory_order_relaxed);
  while (seen < c->table.used && !groups_hint_.compare_exchange_weak(seen, c->table.used, std::memory_order_relaxed)) {}
}

template <class S>
void Table<S>::Read(size_t partition, Sink& sink) {
  if (one_table_) {
    Scratch* c = TakeScratch();
    for (auto& p : parts_)
      for (Slots& t : p->tables) if (t.used) Emit(*c, t, 0, false, sink);
    GiveScratch(c);
    return;
  }
  Scratch* c = std::exchange(of_[partition], nullptr);
  Emit(*c, c->table, partition, partitions_ != 1, sink);
  GiveScratch(c);
}

template <class S>
void Table<S>::Unpack(Scratch& c, size_t n, std::vector<KeyColumn>& keys) {
  keys.clear();
  const Multipliers& x = s_.mul;
  if constexpr (std::is_same_v<M, u32>) {
    const u32* m = reinterpret_cast<const u32*>(c.m);
    u32* to = reinterpret_cast<u32*>(c.values[0]);
    for (size_t i = 0; i < n; ++i) to[i] = m[i] * x.back32;
    keys.push_back({s_.setup.keys[0], to, nullptr});
  } else {
    u64* word[2] = {c.m, c.w};
    if constexpr (S::kHasW) {
      const W* w = reinterpret_cast<const W*>(c.w);
      for (size_t i = 0; i < n; ++i) c.m[i] = c.m[i] * x.back ^ w[i] * x.k2;
      if constexpr (sizeof(W) == 4) for (size_t i = n; i-- > 0;) c.w[i] = Get<u32>(w + i);
    } else {
      for (size_t i = 0; i < n; ++i) c.m[i] *= x.back;
    }
    for (size_t k = 0; k < s_.words.fields.size(); ++k) {
      const Words::Field f = s_.words.fields[k];
      const u64* from = word[f.word];
      const void* values = from;
      if (f.bytes == 4) {
        u32* to = reinterpret_cast<u32*>(c.values[k]);
        for (size_t i = 0; i < n; ++i) to[i] = static_cast<u32>(from[i] >> f.shift);
        values = to;
      }
      const u64* valid = nullptr;
      if (s_.words.nulls) {
        const u64* flags = word[s_.words.null_word];
        const int bit = static_cast<int>(s_.words.null_shift + k);
        std::memset(c.valid[k], 0, sizeof(c.valid[k]));
        for (size_t i = 0; i < n; ++i) c.valid[k][i / 64] |= (~flags[i] >> bit & 1) << (i % 64);
        valid = c.valid[k];
      }
      keys.push_back({s_.setup.keys[k], values, valid});
    }
  }
}

template <class S>
LAB_STEP(read) void Table<S>::Emit(Scratch& c, const Slots& t, size_t partition, bool part, Sink& sink) {
  const size_t size = SlotBytes<S>(t);
  const size_t aggregates = s_.setup.aggregates.size();
  M* m = reinterpret_cast<M*>(c.m);
  std::vector<const std::byte* const*> states;
  std::vector<std::vector<const std::byte*>> of;
  if constexpr (S::kFunctions) of.assign(aggregates, std::vector<const std::byte*>(kEmit));
  for (size_t a = 0; a < aggregates; ++a) {
    if constexpr (S::kFunctions) {
      states.push_back(of[a].data());
    } else {
      const size_t to = static_cast<size_t>(s_.sum_of[a] + 1);
      for (size_t i = 0; i < kEmit; ++i) c.pointers[to][i] = reinterpret_cast<const std::byte*>(c.states[to][i]);
      states.push_back(c.pointers[to]);
    }
  }
  std::vector<KeyColumn> keys;
  const M top = part && partition >= kParts / 2 ? kTop<M> : M{0};
  const auto flush = [&](size_t n) {
    if (!n) return;
    if constexpr (S::kHasW) {
      W* w = reinterpret_cast<W*>(c.w);
      for (size_t i = 0; i < n; ++i) w[i] = Get<W>(t.at + c.offsets[i] + S::kW);
    }
    if constexpr (S::kCounts) {
      for (size_t i = 0; i < n; ++i) c.states[0][i][0] = Get<u32>(t.at + c.offsets[i] + S::kC);
      for (size_t k = 0; k < S::kN; ++k)
        for (size_t i = 0; i < n; ++i) {
          c.states[k + 1][i][0] = Get<i64>(t.at + c.offsets[i] + S::kS + 8 * k);
          c.states[k + 1][i][1] = 1;
        }
    }
    if constexpr (S::kFunctions) {
      for (size_t a = 0; a < aggregates; ++a)
        for (size_t i = 0; i < n; ++i) of[a][i] = reinterpret_cast<const std::byte*>(t.at + c.offsets[i] + s_.state_at[a]);
    }
    Unpack(c, n, keys);
    sink.Take({n, keys, states});
  };
  size_t n = 0;
  const char* slot = t.at;
  const u64 end = t.cap + kTail;
  for (u64 place = 0; place < end;) {
    const u64 stop = std::min<u64>(end, place + (kEmit - n));
    for (; place < stop; ++place, slot += size) {
      const M v = Get<M>(slot);
      m[n] = part ? static_cast<M>((v & static_cast<M>(~kTop<M>)) | top) : Restore(v, place, t.cap);
      c.offsets[n] = static_cast<u32>(slot - t.at);
      n += v != 0;
    }
    if (n == kEmit) flush(n), n = 0;
  }
  flush(n);
}

// ---------------------------------------------------------------- which table a statement gets

template <class M, class W>
std::unique_ptr<GroupBy> MakeFor(const Setup& setup, bool functions) {
  size_t sums = 0, counts = 0;
  bool other = functions && !setup.aggregates.empty();
  for (const Aggregate& a : setup.aggregates) {
    if (a.kind == AggregateKind::kCountRows) ++counts;
    else if (a.kind == AggregateKind::kSum) ++sums;
    else other = true;
  }
  if (other || sums > kMostSums) return std::make_unique<Table<Shape<M, W, StateShape::kFunctions>>>(setup);
  if (setup.aggregates.empty()) return std::make_unique<Table<Shape<M, W, StateShape::kNone>>>(setup);
  switch (sums) {
    case 0: return std::make_unique<Table<Shape<M, W, StateShape::kCount>>>(setup);
    case 1: return std::make_unique<Table<Shape<M, W, StateShape::kSums, 1>>>(setup);
    case 2: return std::make_unique<Table<Shape<M, W, StateShape::kSums, 2>>>(setup);
    case 3: return std::make_unique<Table<Shape<M, W, StateShape::kSums, 3>>>(setup);
    default: return std::make_unique<Table<Shape<M, W, StateShape::kSums, 4>>>(setup);
  }
}

// functions: every aggregate through its functions, as any aggregate of the engine would be
inline std::unique_ptr<GroupBy> Make(const Setup& setup, bool functions) {
  for (KeyType k : setup.keys)
    if (k == KeyType::kText) {
      std::fprintf(stderr, "fresh: no texts in version 1\n");
      std::exit(1);
    }
  const size_t bits = Words(setup.keys, setup.keys_have_nulls).bits;
  if (setup.keys.size() == 1 && bits == 32) return MakeFor<u32, None>(setup, functions);
  if (bits <= 64) return MakeFor<u64, None>(setup, functions);
  if (bits <= 96) return MakeFor<u64, u32>(setup, functions);
  if (bits <= 128) return MakeFor<u64, u64>(setup, functions);
  std::fprintf(stderr, "fresh: keys wider than 16 bytes are not in version 1\n");
  std::exit(1);
}

}  // namespace fresh
