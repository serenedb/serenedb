#pragma once
// The table of design B inside the rules of design A (design.md): a directory of 4 bytes per place, the groups one after the other beside
// it. When it is full, rows are spread. Rows that are alone need no table. Equal neighbours become one row before anything else happens.
// One header, no engine code.
//
// A number is known by m = key * K, K odd and drawn per statement: m can be turned back, so equal m means equal key. A text is known by
// m = its hash, made here with drawn keys, and compared once when m is equal. CRC(m), 32 bits, says where a row belongs: its upper 8 bits are the partition, the
// next ones the place in a table, so every table is in the order of the partitions.
// Phase one keeps a table. When it is full, rows go into 256 partitions as bare input.
// Phase two takes one partition at a time: a range of every worker's directory, and the spread rows.

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>
#if defined(__AES__)
#include <wmmintrin.h>
#endif
#if defined(__SSE4_2__)
#include <nmmintrin.h>
#elif defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#endif
#if defined(__ARM_NEON)
#include <arm_neon.h>
#endif

#if defined(FRESH_HUGE)
#include <sys/mman.h>
#endif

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
// keeps clang from computing "same" and "not same" apart
template <class T>
FRESH_INLINE T Hide(T v) {
  asm("" : "+r"(v));
  return v;
}

inline constexpr size_t kParts = 256;
inline constexpr int kPartBits = 8;
inline constexpr size_t kTail = 256;        // places behind the last one, and how far a row looks at most
inline constexpr size_t kBlockRows = 256;   // rows of one partition that lie together
inline constexpr size_t kPiece = 2 << 20;   // what spread rows ask from the allocator at once
inline constexpr size_t kTextBlock = 8192;  // bytes of texts of one partition that lie together
inline constexpr size_t kSlack = 128;       // bytes behind the last text of a block that a copy may write
inline constexpr size_t kMostSums = 6;
inline constexpr size_t kMostColumns = 16;  // aggregates with an input
inline constexpr size_t kBatch = kChunkRows;
inline constexpr size_t kEmit = 512;        // groups given out at once

// ---------------------------------------------------------------- where a row belongs

struct Draw {  // drawn per statement
  u64 k, k2, back;
  alignas(16) u64 text[22];  // keys of the hash of texts
  static constexpr u64 Inverse(u64 a) {
    u64 x = a;
    for (int i = 0; i < 6; ++i) x *= 2 - a * x;
    return x;
  }
  static u64 Next(u64& x) {
    u64 z = x += 0x9e3779b97f4a7c15;
    z = (z ^ z >> 30) * 0xbf58476d1ce4e5b9;
    z = (z ^ z >> 27) * 0x94d049bb133111eb;
    return z ^ z >> 31;
  }
  Draw() {
    static std::atomic<u64> count{0};
    const char* fixed = std::getenv("FRESH_SEED");
    u64 seed = fixed ? std::strtoull(fixed, nullptr, 0) : static_cast<u64>(std::chrono::steady_clock::now().time_since_epoch().count()) + reinterpret_cast<uintptr_t>(this) + (count.fetch_add(1) << 40);
    k = Next(seed) | 1;
    k2 = Next(seed) | 1;
    back = Inverse(k);
    for (u64& x : text) x = Next(seed);
  }
};

FRESH_INLINE u32 Mixed(u64 m) {
#if defined(__SSE4_2__)
  return static_cast<u32>(_mm_crc32_u64(0, m));
#elif defined(__ARM_FEATURE_CRC32)
  return __crc32cd(0, m);
#else
  m = (m ^ m >> 32) * 0xd6e8feb86659fd93;
  return static_cast<u32>(m >> 32);
#endif
}
// An INTEGER stands in the slot as it is, so K is needed again whenever its place is; m of wider keys has K in it already
template <class M>
FRESH_INLINE u32 HashOf(M m, u64 k) {
  if constexpr (sizeof(M) == 4) return Mixed(m * k);
  else return Mixed(m);
}
FRESH_INLINE u64 PlaceOf(u32 hash, u64 cap) { return hash * cap >> 32; }

// ---------------------------------------------------------------- keys: m, w when 64 bits are not enough, and a text

struct None {};
template <class T>
inline constexpr size_t kBytesOf = std::is_same_v<T, None> ? 0 : sizeof(T);

// how the key of row i is read
struct Keys64 {
  using W = None;
  const u64* k;
  u64 mul;
  FRESH_INLINE u64 At(size_t i) const { return k[i] * mul; }
  FRESH_INLINE None Rest(size_t) const { return {}; }
  void Skip(size_t n) { k += n; }
};
template <class Wt>
struct KeysTwo {
  using W = Wt;
  const u64* k;
  const Wt* w;
  u64 mul, mul2;
  FRESH_INLINE u64 At(size_t i) const { return (k[i] ^ w[i] * mul2) * mul; }
  FRESH_INLINE Wt Rest(size_t i) const { return w[i]; }
  void Skip(size_t n) { k += n, w += n; }
};
template <class Mt, class Wt>
struct KeysReady {  // m as it is: an INTEGER, a text whose hash has been made, spread rows, groups of other tables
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

template <class K, class T>
struct Weighted : K {  // every row stands for several: equal neighbours, or a group that a table had
  const T* times;
  void Skip(size_t n) {
    K::Skip(n);
    times += n;
  }
};
// what row i adds to the count of its group if ok = 1
template <class Keys>
FRESH_INLINE u64 TimesOf(const Keys& keys, size_t i, u32 ok) {
  if constexpr (requires { keys.times; }) return u64{keys.times[i]} & (0 - u64{ok});
  else return ok;
}

// Where the number columns stand in two words: 8 byte columns first, then 4 byte ones, then one bit per column for NULL
struct Words {
  struct Field {
    u8 word = 0, shift = 0, bytes = 0;  // bytes 0: a text, it stands apart
  };
  std::vector<Field> fields;
  u8 null_word = 0, null_shift = 0;
  bool nulls = false;
  size_t bits = 0, texts = 0;  // more than 128 bits: doesn't fit

  Words(const std::vector<KeyType>& keys, bool with_nulls) : nulls(with_nulls) {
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
    for (size_t c = 0; c < keys.size(); ++c) if (keys[c] == KeyType::kInt64 || keys[c] == KeyType::kDouble) fields[c] = place(64);
    for (size_t c = 0; c < keys.size(); ++c) if (keys[c] == KeyType::kInt32) fields[c] = place(32);
    for (KeyType k : keys) texts += k == KeyType::kText;
    if (texts == keys.size()) nulls = false;  // a NULL text is a text of its own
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
      if (!f.bytes) continue;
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

// ---------------------------------------------------------------- texts
// Up to 12 bytes stand in the 16 bytes of Text. For longer ones the length decides how to compare and copy; rows are listed by class of
// length first, so no jump depends on the length of a single row.

inline constexpr u32 kNullText = ~u32{0};
inline constexpr size_t kClasses = 6;  // in the value; 13 to 16 bytes; to 32; to 64; to 128; longer, and NULL
FRESH_INLINE size_t ClassOf(u32 size) {
  const u32 c = 29 - static_cast<u32>(__builtin_clz((size - 1) | 1));
  return size <= Text::kInline ? 0 : c < 5 ? c : 5;
}
FRESH_INLINE bool IsLong(u32 size) { return size > Text::kInline && size != kNullText; }
FRESH_INLINE size_t Padded(u32 size) { return (size_t{size} + 7) & ~size_t{7}; }

typedef u64 Vec16 __attribute__((vector_size(16)));  // loaded and stored with Get and Put: an alignment of 1 gets lost in a template
typedef u64 Vec32 __attribute__((vector_size(32)));
template <class V>
FRESH_INLINE V Differ(const char* a, const char* b) { return Get<V>(a) ^ Get<V>(b); }
FRESH_INLINE bool AllZero(Vec16 x) { return (x[0] | x[1]) == 0; }
FRESH_INLINE bool AllZero(Vec32 x) {
#if defined(__AVX__)
  return __builtin_ia32_ptestz256(reinterpret_cast<__attribute__((vector_size(32))) long long&>(x), reinterpret_cast<__attribute__((vector_size(32))) long long&>(x));
#else
  return AllZero(__builtin_shufflevector(x, x, 0, 1) | __builtin_shufflevector(x, x, 2, 3));
#endif
}

template <size_t kClass>
FRESH_INLINE bool SameBytes(const char* a, const char* b, size_t n) {
  if constexpr (kClass == 1) {
    return ((Get<u64>(a) ^ Get<u64>(b)) | (Get<u64>(a + n - 8) ^ Get<u64>(b + n - 8))) == 0;
  } else if constexpr (kClass == 5) {
    return n == kNullText || std::memcmp(a, b, n) == 0;
  } else {
    constexpr size_t kHalf = size_t{8} << (kClass - 1);  // 16, 32, 64: two parts of this size cover the text
    using V = std::conditional_t<kClass == 2, Vec16, Vec32>;
    const char *c = a + n - kHalf, *d = b + n - kHalf;
    V x = Differ<V>(a, b) | Differ<V>(c, d);
    if constexpr (kClass == 4) x |= Differ<V>(a + 32, b + 32) | Differ<V>(c + 32, d + 32);
    return AllZero(x);
  }
}
template <size_t kClass>
FRESH_INLINE void CopyText(char* to, const char* from, size_t n) {
  if constexpr (kClass == 1) {
    const u64 a = Get<u64>(from), b = Get<u64>(from + n - 8);
    Put(to, a);
    Put(to + n - 8, b);
  } else if constexpr (kClass == 5) {
    if (n != kNullText) std::memcpy(to, from, n);
  } else {
    constexpr size_t kHalf = size_t{8} << (kClass - 1);
#pragma clang loop unroll(full)
    for (size_t i = 0; i < kHalf; i += 16) {
      const Vec16 a = Get<Vec16>(from + i), b = Get<Vec16>(from + n - kHalf + i);
      Put(to + i, a);
      Put(to + n - kHalf + i, b);
    }
  }
}

// Reading behind a text is harmless as long as it stays in the page. The target has room for it.
FRESH_INLINE bool MayRead128(const char* from) {
#if __has_feature(address_sanitizer)
  return false;
#else
  return (reinterpret_cast<uintptr_t>(from) & 4095) <= 4096 - 128;
#endif
}
FRESH_INLINE void Copy128(char* to, const char* from) {
#pragma clang loop unroll(full)
  for (size_t i = 0; i < 128; i += 32) Put(to + i, Get<Vec32>(from + i));
}

// The hash of a text. Short ones: a product of 8 by 8 bytes, both halves folded into one. Longer ones: rounds of AES, 32 bytes of text per
// round, then two rounds more so that every byte of the text changes all of the result; without AES products again. The class says how many
// blocks of 16 bytes, half of them from the front and half from the end, cover the text.
FRESH_INLINE u64 Fold(u64 a, u64 b) {
  const u128 p = static_cast<u128>(a) * b;
  return static_cast<u64>(p) ^ static_cast<u64>(p >> 64);
}
FRESH_INLINE u64 HashBlock(const char* p, const u64* key) { return Fold(Get<u64>(p) ^ key[0], Get<u64>(p + 8) ^ key[1]); }
#if defined(__AES__)
#define FRESH_AES 1
FRESH_INLINE Vec16 Round(Vec16 x, Vec16 k) { return reinterpret_cast<Vec16>(_mm_aesenc_si128(reinterpret_cast<__m128i>(x), reinterpret_cast<__m128i>(k))); }
#elif defined(__ARM_FEATURE_AES)
#define FRESH_AES 1
FRESH_INLINE Vec16 Round(Vec16 x, Vec16 k) { return reinterpret_cast<Vec16>(vaesmcq_u8(vaeseq_u8(reinterpret_cast<uint8x16_t>(x), vdupq_n_u8(0)))) ^ k; }
#endif
#if defined(FRESH_AES)
template <size_t kClass>
FRESH_INLINE u64 HashLong(const char* p, size_t n, const u64* key) {
  const auto k = [&](size_t i) { return Get<Vec16>(key + 2 * i); };
  Vec16 x;
  if constexpr (kClass == 5) {
    Vec16 lane[4] = {k(0), k(1), k(2), k(3)};
    for (size_t at = 0; at + 64 < n; at += 64)
      for (size_t i = 0; i < 4; ++i) lane[i] = Round(lane[i], Get<Vec16>(p + at + 16 * i));
    for (size_t i = 0; i < 4; ++i) lane[i] = Round(lane[i], Get<Vec16>(p + n - 64 + 16 * i));
    x = Round(Round(lane[0], lane[1]), Round(lane[2], lane[3]));
  } else {
    constexpr size_t kHalf = size_t{8} << (kClass - 1);
    const char* const q = p + n - kHalf;
    x = Round(Get<Vec16>(p) ^ k(0), Get<Vec16>(q));
    if constexpr (kClass >= 3) x = Round(x, Round(Get<Vec16>(p + 16) ^ k(1), Get<Vec16>(q + 16)));
    if constexpr (kClass >= 4) {
      const Vec16 y = Round(Round(Get<Vec16>(p + 32) ^ k(2), Get<Vec16>(q + 32)), Round(Get<Vec16>(p + 48) ^ k(3), Get<Vec16>(q + 48)));
      x = Round(x, y);
    }
  }
  x = Round(x, k(4) ^ Vec16{n, n});
  x = Round(x, k(5));
  return x[0];
}
#endif
template <size_t kClass>
FRESH_INLINE u64 HashText(const Text& t, const u64* key) {
  const u64 n = t.size;
  if constexpr (kClass == 0) {
    return Fold(Get<u64>(&t) ^ key[0], Get<u64>(t.rest) ^ key[1]);
  } else if constexpr (kClass == 1) {
    return Fold(Get<u64>(t.data) ^ key[2], Get<u64>(t.data + n - 8) ^ key[3] ^ n);
  } else if constexpr (kClass == 5) {
    if (n == kNullText) return key[4];
#if defined(FRESH_AES)
    return HashLong<5>(t.data, n, key);
#endif
    u64 h = n ^ key[5];
    for (size_t at = 0; at + 16 < n; at += 16) h = Fold(Get<u64>(t.data + at) ^ h, Get<u64>(t.data + at + 8) ^ key[6]);
    return Fold(Get<u64>(t.data + n - 16) ^ h, Get<u64>(t.data + n - 8) ^ key[7]);
  } else {
#if defined(FRESH_AES)
    return HashLong<kClass>(t.data, n, key);
#endif
    constexpr size_t kHalf = size_t{8} << (kClass - 1);
    const char *a = t.data, *b = t.data + n - kHalf;
    u64 h = HashBlock(a, key) + HashBlock(b, key + 8);
#pragma clang loop unroll(full)
    for (size_t at = 16; at < kHalf; at += 16) h += HashBlock(a + at, key + at / 8) + HashBlock(b + at, key + 8 + at / 8);
    return Fold(h ^ key[16], n ^ key[17]);
  }
}

struct Copies {  // texts to be copied, by class of length
  struct One {
    char* to;
    const char* from;
    u32 size;
  };
  std::array<std::vector<One>, kClasses> list;
  std::array<size_t, kClasses> n{};
  FRESH_INLINE void Add(size_t c, char* to, const char* from, u32 size) { list[c][n[c]++] = {to, from, size}; }
  template <size_t kClass>
  void RunClass() {
    const One* one = list[kClass].data();
    for (size_t j = 0; j < n[kClass]; ++j) CopyText<kClass>(one[j].to, one[j].from, one[j].size);
  }
  LAB_STEP(add) void Run() {
    RunClass<1>(), RunClass<2>(), RunClass<3>(), RunClass<4>(), RunClass<5>();
    n = {};
  }
};

// ---------------------------------------------------------------- groups
// A group is [m][w][text, 16 bytes][count, 8 bytes][sums, 8 bytes each] or [m][w][text][states of the functions]. Groups stand one after
// the other in the order in which they came. The directory has 4 bytes per place, in the order of the hash: where the group stands, in
// units of 4 bytes, 0 = nobody. Two groups are none: number 0 takes what belongs to nobody, its m is 0. Number 1 stands at place 0 for
// ever and has an m that never looks there: so m = 0, whose place is 0, never meets an empty place at its first look.

enum class StateShape : u8 { kNone, kCount, kSums, kFunctions };

template <class Mt, class Wt, bool kTexts, StateShape kStates, size_t kSums = 0>
struct Shape {
  using M = Mt;
  using W = Wt;
  static constexpr StateShape kKind = kStates;
  static constexpr bool kText = kTexts;
  static constexpr bool kFunctions = kStates == StateShape::kFunctions;
  static constexpr bool kCounts = kStates == StateShape::kCount || kStates == StateShape::kSums;
  static constexpr bool kHasW = !std::is_same_v<W, None>;
  static constexpr bool kAt = kFunctions || kSums != 0;  // the group of every row has to be noted
  static constexpr size_t kN = kSums;
  static constexpr size_t kW = sizeof(M);
  static constexpr size_t kT = kW + kBytesOf<W>;
  static constexpr size_t kC = kT + (kText ? 16 : 0);
  static constexpr size_t kS = kFunctions ? (kC + 7) / 8 * 8 : kC + (kCounts ? 8 : 0);
  static constexpr size_t kSize = kS + 8 * kSums;  // functions: + their states, known at run time
};

struct Held {
  u32* dir = nullptr;
  char* rows = nullptr;
  u64 cap = 0;       // places
  u32 next = 0;      // where the next group will stand, in units of 4 bytes
  u32 clean = 0;     // up to here all is 0
  u32 end = 0;       // no room from here on
  size_t size = 0;   // bytes of a group
  size_t bytes = 0;  // allocated for groups
  u32 Unit() const { return static_cast<u32>(size / 4); }
  size_t Count() const { return next / Unit() - 2; }
  size_t Limit() const { return end / Unit() - 2; }
  bool HasRoom(size_t n) const { return next + n * Unit() <= end; }
  size_t DirBytes() const { return (cap + kTail) * 4; }
};
FRESH_INLINE char* RowOf(char* rows, u32 at) { return rows + size_t{at} * 4; }
FRESH_INLINE const char* RowOf(const char* rows, u32 at) { return rows + size_t{at} * 4; }

template <class S>
FRESH_INLINE size_t SizeOf(const Held& t) {
  if constexpr (S::kFunctions) return t.size;
  else return S::kSize;
}

// ---------------------------------------------------------------- what all parts of a statement share

struct Setting {
  Setup setup;
  Draw draw;
  Words words;
  size_t size = 0;
  size_t text_column = 0;
  size_t inputs = 0;
  std::vector<int> input_of;     // aggregate -> number of its input column, -1 = count
  std::vector<size_t> state_at;  // functions: aggregate -> offset in the group
  std::vector<size_t> from;      // input column -> aggregate
  std::atomic<size_t> bytes{0};
  explicit Setting(const Setup& s) : setup(s), words(s.keys, s.keys_have_nulls) {}
};

inline char* Take(Setting& s, size_t bytes, size_t align) {
  s.bytes.fetch_add(bytes, std::memory_order_relaxed);
  return static_cast<char*>(::operator new(bytes, std::align_val_t(align)));
}
inline char* TakePiece(Setting& s) {
  char* p = Take(s, kPiece, kPiece);
#if defined(FRESH_HUGE)
  madvise(p, kPiece, MADV_HUGEPAGE);
#endif
  return p;
}
inline void Give(Setting& s, char* p, size_t bytes, size_t align) {
  if (!p) return;
  s.bytes.fetch_sub(bytes, std::memory_order_relaxed);
  ::operator delete(p, bytes, std::align_val_t(align));
}

// The next n groups will find zeros
FRESH_INLINE void Clean(Held& t, size_t n) {
  const u32 need = static_cast<u32>(std::min<u64>(t.end, t.next + n * t.Unit()));
  if (t.clean >= need) [[likely]] return;
  std::memset(RowOf(t.rows, t.clean), 0, size_t{need - t.clean} * 4);
  t.clean = need;
}
template <class S>
void Empty(const Setting& s, Held& t) {
  using M = typename S::M;
  std::memset(t.dir, 0, t.DirBytes());
  t.next = t.clean = 0;
  Clean(t, 2);
  M m = 1;
  while (HashOf(m, s.draw.k) >> 31 == 0) ++m;  // its place is in the upper half, and it belongs to an upper partition
  Put<M>(RowOf(t.rows, t.Unit()), m);
  t.dir[0] = t.Unit();
  t.next = t.Unit() * 2;
}
inline void FreeHeld(Setting& s, Held& t) {
  if (t.dir) Give(s, reinterpret_cast<char*>(t.dir), t.DirBytes(), 64);
  Give(s, t.rows, t.bytes, 64);
  t = {};
}
template <class S>
void MakeHeld(Setting& s, Held& t, u64 cap, u64 groups) {
  t = {};
  t.cap = cap;
  t.size = s.size;
  t.bytes = (groups + 2) * s.size;
  t.end = static_cast<u32>((groups + 2) * t.Unit());
  t.dir = reinterpret_cast<u32*>(Take(s, t.DirBytes(), 64));
  t.rows = Take(s, t.bytes, 64);
  Empty<S>(s, t);
}
// More places, room for more groups. skip: upper bits of the hash that all groups have in common.
template <class S>
LAB_STEP(grow) void GrowHeld(Setting& s, Held& t, u64 cap, u64 groups, int skip) {
  const Held old = t;
  t.cap = cap;
  t.bytes = (groups + 2) * s.size;
  t.end = static_cast<u32>((groups + 2) * t.Unit());
  t.dir = reinterpret_cast<u32*>(Take(s, t.DirBytes(), 64));
  t.rows = Take(s, t.bytes, 64);
  std::memcpy(t.rows, old.rows, size_t{old.next} * 4);
  t.clean = old.next;
  std::memset(t.dir, 0, t.DirBytes());
  t.dir[0] = t.Unit();
  for (u32 at = t.Unit() * 2; at < t.next; at += t.Unit()) {
    u64 place = PlaceOf(HashOf(Get<typename S::M>(RowOf(t.rows, at)), s.draw.k) << skip, cap);
    while (t.dir[place]) place = place + 1 == cap + kTail ? 0 : place + 1;
    t.dir[place] = at;
  }
  Give(s, reinterpret_cast<char*>(old.dir), old.DirBytes(), 64);
  Give(s, old.rows, old.bytes, 64);
}

struct Arena {  // bytes of texts that a worker keeps
  std::vector<std::pair<char*, size_t>> pieces;
  char *at = nullptr, *end = nullptr;
  FRESH_INLINE char* Room(Setting& s, size_t bytes) {
    if (static_cast<size_t>(end - at) < bytes) [[unlikely]] More(s, bytes);
    char* p = at;
    at += bytes;
    return p;
  }
  [[gnu::noinline]] void More(Setting& s, size_t bytes) {
    const size_t size = std::max(bytes, pieces.empty() ? size_t{16} << 10 : std::min(pieces.back().second * 2, kPiece));
    at = Take(s, size, 64);
    end = at + size;
    pieces.push_back({at, size});
  }
  void Free(Setting& s) {
    for (auto& [p, size] : pieces) Give(s, p, size, 64);
    pieces.clear();
  }
};

// ---------------------------------------------------------------- equal neighbours
// A chunk in which at least one row in eight repeats the one before is folded: one row per run, with its length, and the sums of its inputs.
// If a chunk isn't worth it, the next ones aren't looked at, 1, 2, 4 ... at most 64 of them. A run that goes on in the next chunk becomes
// two rows, the table adds them up. This is the only step that costs something for every row, so it works on vectors and bit masks.

typedef char Bytes32 __attribute__((vector_size(32)));
// one bit for each of 64 bytes, which are 0 or 255
FRESH_INLINE u64 BitsOf(const u8* bytes) {
#if defined(__AVX2__)
  const auto half = [&](size_t at) { return static_cast<u32>(__builtin_ia32_pmovmskb256(Get<Bytes32>(bytes + at))); };
  return half(0) | u64{half(32)} << 32;
#elif defined(__ARM_NEON)
  const uint8x16_t one = {1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128};
  const auto part = [&](size_t at) { return vandq_u8(vld1q_u8(bytes + at), one); };
  const uint8x16_t sum = vpaddq_u8(vpaddq_u8(part(0), part(16)), vpaddq_u8(part(32), part(48)));
  return vgetq_lane_u64(vreinterpretq_u64_u8(vpaddq_u8(sum, sum)), 0);
#else
  u64 bits = 0;
  for (size_t i = 0; i < 8; ++i) bits |= ((Get<u64>(bytes + 8 * i) & 0x8080808080808080) >> 7) * 0x0102040810204080 >> 56 << (8 * i);
  return bits;
#endif
}

struct Runs {
  size_t n = 0;               // runs
  size_t skip = 0, back = 1;
  u64 bits[kBatch / 64 + 1];  // rows that differ from the one before
  u16 start[kBatch + 72];     // first row of every run, and the end
  u16 times[kBatch];          // rows of every run

  bool Look() {
    if (!skip) return true;
    --skip;
    return false;
  }
  bool Possible(size_t rows, size_t repeats) {
    if (repeats * 8 >= rows && repeats) return true;
    skip = back;
    back = std::min<size_t>(back * 2, 64);
    return false;
  }
  // differ(i): row i has another key than row i - 1
  template <class F>
  LAB_STEP(other) bool Find(size_t rows, F differ) {
    if (rows < 2) return false;
    Mark(rows, bits, differ);
    return Starts(rows);
  }
  template <class F>
  FRESH_INLINE static void Mark(size_t rows, u64* to, F differ) {
    alignas(64) u8 bytes[64];
    for (size_t from = 0; from < rows; from += 64) {
      if (from && from + 64 <= rows) {
        for (size_t i = 0; i < 64; ++i) bytes[i] = static_cast<u8>(0 - differ(from + i));
      } else {
        std::memset(bytes, 0, 64);
        for (size_t i = std::max<size_t>(from, 1), end = std::min(from + 64, rows); i < end; ++i) bytes[i - from] = static_cast<u8>(0 - differ(i));
      }
      to[from / 64] = BitsOf(bytes);
    }
  }
  // Rows of two words, both compared with the row before
  static void MarkPairs(size_t rows, const u64* v, u64* first, u64* second) {
    alignas(64) u8 bytes[128];
    for (size_t from = 0; from < rows; from += 64) {
      const u64* const p = v + 2 * from;
      if (from && from + 64 <= rows) {
        for (size_t j = 0; j < 128; ++j) bytes[j] = static_cast<u8>(0 - (p[j] != (p - 2)[j]));
      } else {
        std::memset(bytes, 0, 128);
        for (size_t j = from ? 0 : 2, end = 2 * std::min<size_t>(64, rows - from); j < end; ++j) bytes[j] = static_cast<u8>(0 - (p[j] != (p - 2)[j]));
      }
#if defined(__BMI2__)
      const u64 a = BitsOf(bytes), b = BitsOf(bytes + 64), even = 0x5555555555555555;
      first[from / 64] = __builtin_ia32_pext_di(a, even) | __builtin_ia32_pext_di(b, even) << 32;
      second[from / 64] = __builtin_ia32_pext_di(a, ~even) | __builtin_ia32_pext_di(b, ~even) << 32;
#else
      alignas(64) u8 apart[2][64];
      for (size_t i = 0; i < 64; ++i) apart[0][i] = bytes[2 * i], apart[1][i] = bytes[2 * i + 1];
      first[from / 64] = BitsOf(apart[0]);
      second[from / 64] = BitsOf(apart[1]);
#endif
    }
  }
  // From the bits: is it worth it, where do the runs start, how long are they?
  bool Starts(size_t rows) {
    bits[0] |= 1;
    const size_t words = (rows + 63) / 64;
    size_t count = 0;
    for (size_t b = 0; b < words; ++b) count += static_cast<size_t>(__builtin_popcountll(bits[b]));
    if (!Possible(rows, rows - count)) return false;
    back = 1;
    u16* to = start;
    for (size_t b = 0; b < words; ++b) {
      u64 rest = bits[b];
      const size_t here = static_cast<size_t>(__builtin_popcountll(rest));
      for (size_t j = 0; j < here; j += 8)  // eight at once, what is too much the next ones write over
        for (size_t k = 0; k < 8; ++k) to[j + k] = static_cast<u16>(b * 64 + static_cast<size_t>(std::countr_zero(rest))), rest &= rest - 1;
      to += here;
    }
    n = count;
    start[n] = static_cast<u16>(rows);
    for (size_t j = 0; j < n; ++j) times[j] = static_cast<u16>(start[j + 1] - start[j]);
    return true;
  }
  template <class T>
  void Pick(const T* from, T* to) const {
    for (size_t j = 0; j < n; ++j) to[j] = from[start[j]];
  }
  LAB_STEP(update) void Sum(const i64* from, i64* to, size_t rows, u64* before) const {
    u64 sum = 0;
    for (size_t i = 0; i < rows; ++i) before[i] = sum, sum += static_cast<u64>(from[i]);
    before[rows] = sum;
    for (size_t j = 0; j < n; ++j) to[j] = static_cast<i64>(before[start[j + 1]] - before[start[j]]);
  }
};

// ---------------------------------------------------------------- finding

struct Args {  // what belongs to the rows at hand beside the numbers of their keys
  const Text* text;
  const i64* column[kMostColumns];  // inputs; of a run their sums
  const Runs* runs;                 // functions, folded: the rows at hand are runs from `first` on, the inputs still those of single rows
  size_t first;
};

template <class S, class Keys>
FRESH_INLINE void AddRow(char* row, const Keys& keys, const Args& a, size_t i) {
  if constexpr (S::kCounts) Put<u64>(row + S::kC, Get<u64>(row + S::kC) + TimesOf(keys, i, 1));
  for (size_t j = 0; j < S::kN; ++j) Put<i64>(row + S::kS + 8 * j, Get<i64>(row + S::kS + 8 * j) + a.column[j][i]);
}

[[gnu::noinline]] inline bool SameLong(const char* a, const char* b, u32 size) { return std::memcmp(a, b, size) == 0; }
FRESH_INLINE bool SameText(const char* held, const Text& b) {
  const u64 second = Get<u64>(held + 8);
  if (Get<u64>(held) != Get<u64>(&b)) return false;
  if (b.size <= Text::kInline) return second == Get<u64>(b.rest);
  if (b.size == kNullText) return true;
  const char* data = reinterpret_cast<const char*>(second);
  if (b.size <= 16) return SameBytes<1>(data, b.data, b.size);
  if (b.size <= 32) return SameBytes<2>(data, b.data, b.size);
  if (b.size <= 64) return SameBytes<3>(data, b.data, b.size);
  return SameLong(data, b.data, b.size);
}
template <class S, class Keys>
FRESH_INLINE bool Same(const char* row, typename S::M m, const Keys& keys, const Args& args, size_t i) {
  if (Get<typename S::M>(row) != m) return false;
  if constexpr (S::kHasW) if (Get<typename S::W>(row + S::kW) != keys.Rest(i)) return false;
  if constexpr (S::kText) return SameText(row + S::kT, args.text[i]);
  return true;
}

struct Lists {  // rows of a chunk, sorted out by a pass
  u16 left[kBatch + 1];     // met another key: go on
  u16 check[kBatch + 1];    // text: m is there already, compare
  u16 missing[kBatch + 1];  // a full table doesn't know them
  u16 fresh[kBatch + 1];    // text: the rows that made the new groups
  size_t checks = 0, misses = 0;
  u16 by[kClasses][kBatch + 1];
  size_t by_n[kClasses];
};

// The row isn't at its place: looks on, adds the group if it is new. 0 = no room for one more group.
template <class S, class Keys>
FRESH_COLD LAB_STEP(find) u32 Further(Held& t, const Keys& keys, const Args& args, u64 k, size_t i) {
  const typename S::M m = keys.At(i);
  u32* place = t.dir + PlaceOf(HashOf(m, k), t.cap);
  for (size_t step = 0; step < kTail; ++step, ++place) {
    if (*place == 0) {
      if (!t.HasRoom(1)) return 0;
      const u32 at = t.next;
      char* row = RowOf(t.rows, at);
      Put(row, m);
      if constexpr (S::kHasW) Put(row + S::kW, keys.Rest(i));
      if constexpr (S::kText) Put(row + S::kT, args.text[i]);
      *place = at;
      t.next += t.Unit();
      return at;
    }
    if (Same<S>(RowOf(t.rows, *place), m, keys, args, i)) return *place;
  }
  return 0;
}

// Nearly every row finds its group at its place: one jump, nearly always guessed right. Returns the row at which the table was full.
template <class S, class Keys>
FRESH_PASS LAB_STEP(find) size_t FindWithJump(Held& t, const Keys& keys_in, size_t n, const Args& args_in, u64 k, u32* at, size_t& away_out) {
  using M = typename S::M;
  const Keys keys = keys_in;
  const Args args = args_in;
  const u32* const dir = t.dir;
  char* const rows = t.rows;
  const u64 cap = t.cap;
  size_t away = 0, i = 0;
#pragma clang loop unroll_count(4)
  for (; i < n; ++i) {
    const M m = keys.At(i);
    u32 to = dir[PlaceOf(HashOf(m, k), cap)];
    if (!Same<S>(RowOf(rows, to), m, keys, args, i)) [[unlikely]] {
      ++away;
      to = Further<S>(t, keys_in, args_in, k, i);
      if (!to) break;
    }
    if constexpr (S::kFunctions) at[i] = to;
    AddRow<S>(RowOf(rows, to), keys, args, i);
  }
  away_out += away;
  return i;
}

// One pass: every row looks at the place `step` behind its own. No jump depends on data; rows that met another key are listed for the next
// pass. skip: upper bits of the hash that are the same for all rows (a partition). Clean room for n new groups has to be there. With texts
// only m is compared here; rows whose m was there already are listed in lists.check. kNote: note the groups of the rows in any case.
template <class S, bool kPart, bool kAll, bool kNote, class Keys>
FRESH_PASS LAB_STEP(find) size_t FindPass(Held& t, int skip, const Keys& keys_in, u64 k, const u16* list, size_t n, size_t step, u16* next, u32* at, Lists& lists) {
  using M = typename S::M;
  const Keys keys = keys_in;
  const u64 cap = t.cap;
  u32* const dir = t.dir + step;
  char* const rows = t.rows;
  const u32 unit = static_cast<u32>(SizeOf<S>(t) / 4);
  u32 free = t.next;
  size_t left = 0, news = 0, checks = 0;
#pragma clang loop unroll_count(4)
  for (size_t j = 0; j < n; ++j) {
    const size_t i = kAll ? j : list[j];
    const M m = keys.At(i);
    const u32 hash = HashOf(m, k);
    const u64 place = PlaceOf(kPart ? hash << skip : hash, cap);
    u32 to = dir[place];
    const bool empty = to == 0;
    to = __builtin_unpredictable(empty) ? free : to;
    dir[place] = to;
    free += __builtin_unpredictable(empty) ? unit : 0;
    char* row = RowOf(rows, to);
    M v = Get<M>(row);
    v = __builtin_unpredictable(empty) ? m : v;
    Put<M>(row, v);
    u32 ok = v == m;
    if constexpr (S::kHasW && !S::kText) {
      auto w = Get<typename S::W>(row + S::kW);
      w = __builtin_unpredictable(empty) ? keys.Rest(i) : w;
      Put(row + S::kW, w);
      ok &= w == keys.Rest(i);
    }
    ok = Hide(ok);
    if constexpr (S::kCounts) Put<u64>(row + S::kC, Get<u64>(row + S::kC) + TimesOf(keys, i, ok));
    if constexpr (S::kAt || S::kText || kNote) at[i] = to;
    if constexpr (S::kText) {
      lists.fresh[news] = static_cast<u16>(i);
      news += empty;
      lists.check[checks] = static_cast<u16>(i);
      checks += ok & (empty ^ 1);
    }
    next[left] = static_cast<u16>(i);
    left += ok ^ 1;
  }
  t.next = free;
  lists.checks = checks;
  return left;
}

// The first pass when most rows know their group: only looks at their places and writes nothing but the count.
template <class S, bool kPart, bool kNote, class Keys>
FRESH_PASS LAB_STEP(find) size_t HitsPass(const Held& t, int skip, const Keys& keys_in, u64 k, size_t n, u16* next, u32* at, Lists& lists) {
  using M = typename S::M;
  const Keys keys = keys_in;
  const u64 cap = t.cap;
  const u32* const dir = t.dir;
  char* const rows = t.rows;
  size_t left = 0, checks = 0;
#pragma clang loop unroll_count(4)
  for (size_t i = 0; i < n; ++i) {
    const M m = keys.At(i);
    const u32 hash = HashOf(m, k);
    const u32 to = dir[PlaceOf(kPart ? hash << skip : hash, cap)];
    char* row = RowOf(rows, to);
    u32 ok = Get<M>(row) == m;
    if constexpr (S::kHasW && !S::kText) ok &= Get<typename S::W>(row + S::kW) == keys.Rest(i);
    ok = Hide(ok);
    if constexpr (S::kCounts) Put<u64>(row + S::kC, Get<u64>(row + S::kC) + TimesOf(keys, i, ok));
    if constexpr (S::kAt || S::kText || kNote) at[i] = to;
    if constexpr (S::kText) {
      lists.check[checks] = static_cast<u16>(i);
      checks += ok;
    }
    next[left] = static_cast<u16>(i);
    left += ok ^ 1;
  }
  lists.checks = checks;
  return left;
}

// The table is asked but takes no new groups: rows without a group are listed in lists.missing, their group is nobody (0).
template <class S, bool kAll, class Keys>
FRESH_PASS LAB_STEP(find) size_t AskPass(const Held& t, const Keys& keys_in, u64 k, const u16* list, size_t n, size_t step, u16* next, u32* at, Lists& lists) {
  using M = typename S::M;
  const Keys keys = keys_in;
  const u64 cap = t.cap;
  const u32* const dir = t.dir + step;
  char* const rows = t.rows;
  u16* const missing = lists.missing;
  size_t left = 0, miss = lists.misses, checks = 0;
#pragma clang loop unroll_count(4)
  for (size_t j = 0; j < n; ++j) {
    const size_t i = kAll ? j : list[j];
    const M m = keys.At(i);
    const u32 to = dir[PlaceOf(HashOf(m, k), cap)];
    char* row = RowOf(rows, to);
    const u32 empty = to == 0;
    u32 ok = Get<M>(row) == m;
    if constexpr (S::kHasW && !S::kText) ok &= Get<typename S::W>(row + S::kW) == keys.Rest(i);
    ok = Hide(ok & (empty ^ 1));
    if constexpr (S::kCounts) Put<u64>(row + S::kC, Get<u64>(row + S::kC) + TimesOf(keys, i, ok));
    if constexpr (S::kAt || S::kText) at[i] = __builtin_unpredictable(ok) ? to : 0;
    if constexpr (S::kText) {
      lists.check[checks] = static_cast<u16>(i);
      checks += ok;
    }
    next[left] = static_cast<u16>(i);
    left += (ok | empty) ^ 1;
    missing[miss] = static_cast<u16>(i);
    miss += empty;
  }
  lists.misses = miss;
  lists.checks = checks;
  return left;
}

// For tables larger than L2: the lines of the directory for some hundred rows, then the lines of the groups
template <class S, bool kPart, class Keys>
FRESH_PASS LAB_STEP(find) void FetchGroups(const Held& t, int skip, const Keys& keys_in, u64 k, size_t n) {
  const Keys keys = keys_in;
  const u64 cap = t.cap;
  const u32* const dir = t.dir;
  char* const rows = t.rows;
  u32 places[256];
  for (size_t i = 0; i < n; ++i) {
    const u32 hash = HashOf(keys.At(i), k);
    const u64 place = PlaceOf(kPart ? hash << skip : hash, cap);
    places[i] = static_cast<u32>(place);
    __builtin_prefetch(dir + place, 1);
  }
  for (size_t i = 0; i < n; ++i) __builtin_prefetch(RowOf(rows, dir[places[i]]), 1);
}

// ---------------------------------------------------------------- comparing texts

template <class S, size_t kClass, class Keys>
FRESH_INLINE size_t CompareClass(char* rows, const Keys& keys, const Text* text, const u32* at, const u16* list, size_t n, u16* next, size_t left) {
  for (size_t j = 0; j < n; ++j) {
    const size_t i = list[j];
    char* row = RowOf(rows, at[i]);
    const char* mine = reinterpret_cast<const char*>(text + i);
    bool same = Get<u64>(row + S::kT) == Get<u64>(mine);
    if constexpr (S::kHasW) same &= Get<typename S::W>(row + S::kW) == keys.Rest(i);
    if constexpr (kClass == 0) same &= Get<u64>(row + S::kT + 8) == Get<u64>(mine + 8);
    else if (same) [[likely]] same = SameBytes<kClass>(Get<const char*>(row + S::kT + 8), Get<const char*>(mine + 8), Get<u32>(mine));
    if (!same) [[unlikely]] {  // two keys with one hash
      if constexpr (S::kCounts) Put<u64>(row + S::kC, Get<u64>(row + S::kC) - TimesOf(keys, i, 1));
      next[left++] = static_cast<u16>(i);
    }
  }
  return left;
}

// Rows in lists.check have the m of their group. Those with another key after all go on, too: they are added to `next`.
template <class S, class Keys>
FRESH_PASS LAB_STEP(compare) size_t CompareTexts(const Held& t, const Keys& keys_in, const Text* text, const u32* at, Lists& lists, u16* next, size_t left, bool far) {
  const Keys keys = keys_in;
  const size_t n = lists.checks;
  char* const rows = t.rows;
  if (far) {  // the texts of the groups are not in L2
    for (size_t j = 0; j < n; ++j) {
      const char* to = RowOf(rows, at[lists.check[j]]) + S::kT;
      const char* bytes = Get<const char*>(to + 8);
      __builtin_prefetch(__builtin_unpredictable(IsLong(Get<u32>(to))) ? bytes : to);
    }
  }
  std::memset(lists.by_n, 0, sizeof(lists.by_n));
  for (size_t j = 0; j < n; ++j) {
    const u16 i = lists.check[j];
    const size_t c = ClassOf(text[i].size);
    lists.by[c][lists.by_n[c]++] = i;
  }
  left = CompareClass<S, 0>(rows, keys, text, at, lists.by[0], lists.by_n[0], next, left);
  left = CompareClass<S, 1>(rows, keys, text, at, lists.by[1], lists.by_n[1], next, left);
  left = CompareClass<S, 2>(rows, keys, text, at, lists.by[2], lists.by_n[2], next, left);
  left = CompareClass<S, 3>(rows, keys, text, at, lists.by[3], lists.by_n[3], next, left);
  left = CompareClass<S, 4>(rows, keys, text, at, lists.by[4], lists.by_n[4], next, left);
  left = CompareClass<S, 5>(rows, keys, text, at, lists.by[5], lists.by_n[5], next, left);
  return left;
}

// ---------------------------------------------------------------- all passes over some rows

template <class S, bool kPart, bool kNote, class Keys>
struct Finder {
  Held& t;
  int skip;
  const Keys& keys;
  const Text* text;
  u64 k;
  bool far;        // the table is larger than L2
  bool far_texts;  // the texts of its groups are not in L2
  u32* at;
  Lists& lists;

  // All n rows look at the place `step` behind their own. Returns how many are in lists.left. At most 256 rows if far.
  FRESH_INLINE size_t First(size_t n, size_t step, bool only_hits) {
    if (far) FetchGroups<S, kPart>(t, skip, keys, k, n);
    const u32 before = t.next;
    if (only_hits) return Texts(HitsPass<S, kPart, kNote>(t, skip, keys, k, n, lists.left, at, lists), before);
    Clean(t, n);
    return Texts(FindPass<S, kPart, true, kNote>(t, skip, keys, k, nullptr, n, step, lists.left, at, lists), before);
  }
  FRESH_INLINE size_t Next(size_t left, size_t step) {
    const u32 before = t.next;
    Clean(t, left);
    return Texts(FindPass<S, kPart, false, kNote>(t, skip, keys, k, lists.left, left, step, lists.left, at, lists), before);
  }
  // All rows find or add their group. What is returned found no place within kTail steps and is in lists.left.
  // few_new: most rows are expected to know their group. away: rows that weren't settled by the first look.
  size_t All(size_t n, size_t from, bool few_new, size_t& away) {
    const bool hits = few_new && from == 0;
    size_t left = First(n, from, hits);
    away += left;
    for (size_t step = hits ? 0 : from + 1; left && step < kTail; ++step) left = Next(left, step);
    return left;
  }

 private:
  FRESH_INLINE size_t Texts(size_t left, u32 before) {
    if constexpr (S::kText) {
      size_t j = 0;
      for (u32 to = before; to != t.next; to += t.Unit(), ++j) {  // new groups get their text, still where the row has it
        char* row = RowOf(t.rows, to);
        if constexpr (S::kHasW) Put(row + S::kW, keys.Rest(lists.fresh[j]));
        Put(row + S::kT, text[lists.fresh[j]]);
      }
      if (lists.checks) left = CompareTexts<S>(t, keys, text, at, lists, lists.left, left, far_texts);
    }
    return left;
  }
};

// ---------------------------------------------------------------- updating

template <class S>
FRESH_PASS LAB_STEP(update) void UpdateSums(char* rows, const u32* at, const i64* const* sums, size_t n) {
  size_t j = 0;
  for (; j + 2 <= S::kN; j += 2) {
    const i64 *a = sums[j], *b = sums[j + 1];
    for (size_t i = 0; i < n; ++i) {
      char* s = RowOf(rows, at[i]) + S::kS + 8 * j;
      Put<i64>(s, Get<i64>(s) + a[i]);
      Put<i64>(s + 8, Get<i64>(s + 8) + b[i]);
    }
  }
  for (; j < S::kN; ++j) {
    const i64* a = sums[j];
    for (size_t i = 0; i < n; ++i) {
      char* s = RowOf(rows, at[i]) + S::kS + 8 * j;
      Put<i64>(s, Get<i64>(s) + a[i]);
    }
  }
}

struct Pointers {
  std::byte* to[kBatch + 8];
  const std::byte* from[kBatch];
};

LAB_STEP(add) inline void InitStates(const Setting& s, char* rows, u32 from, u32 to, u32 unit) {
  for (size_t a = 0; a < s.setup.aggregates.size(); ++a)
    for (u32 at = from; at < to; at += unit) s.setup.aggregates[a].init(reinterpret_cast<std::byte*>(RowOf(rows, at) + s.state_at[a]));
}

// ---------------------------------------------------------------- spread rows
// A piece of memory holds blocks of kBlockRows rows in columns: all m, then the other columns. Pieces are aligned to their size, so the
// cell of m gives the cells of the other columns. A partition is a list of blocks, the last one open. The bytes of long texts stand in
// blocks of their own, again one partition together, in the order of the rows.
// Two kinds: single rows with their bare inputs, and rows that stand for several (runs, groups of a table that was emptied) with their
// count and sums, or, for functions, with states.

struct Spread {
  struct Column {
    size_t width = 0, at = 0;
  };
  size_t m_bytes = 8;
  Column w, text, times;
  std::vector<Column> columns;
  size_t row_bytes = 0;
  size_t blocks = 0;   // per piece
  char* tail[kParts];  // the cell of m for the next row of a partition
  std::vector<char*> list[kParts];
  std::vector<char*> pieces;
  size_t taken = 0;
  size_t rows = 0;
  char *byte_at[kParts], *byte_end[kParts];
  std::vector<std::pair<char*, size_t>> byte_pieces;
  char *byte_free = nullptr, *byte_free_end = nullptr;
  char nowhere[kSlack];

  void Init(size_t m, size_t w_bytes, bool with_text, size_t times_bytes, const std::vector<size_t>& widths) {
    m_bytes = m;
    row_bytes = m + w_bytes + (with_text ? 16 : 0) + times_bytes;
    for (size_t x : widths) row_bytes += x;
    blocks = kPiece / (kBlockRows * row_bytes);
    size_t at = blocks * kBlockRows * m;
    const auto place = [&](size_t width) {
      const Column c{width, at};
      at += blocks * kBlockRows * width;
      return c;
    };
    for (size_t x : widths) columns.push_back(place(x));
    w = place(w_bytes);
    text = place(with_text ? 16 : 0);
    times = place(times_bytes);
    if (with_text) std::fill_n(byte_at, kParts, static_cast<char*>(nowhere)), std::fill_n(byte_end, kParts, static_cast<char*>(nowhere));  // short texts are copied, too, to a place that nobody reads
  }
  bool Started() const { return !pieces.empty(); }
  bool OnlyM() const { return row_bytes == m_bytes; }
  char* NewBlock(Setting& s, size_t part) {
    if (pieces.empty() || taken == blocks) {
      pieces.push_back(TakePiece(s));
      taken = 0;
    }
    char* block = pieces.back() + taken++ * kBlockRows * m_bytes;
    list[part].push_back(block);
    return block;
  }
  [[gnu::noinline]] char* NewBytes(Setting& s, size_t part, size_t need) {
    if (need > kTextBlock / 2) {  // a text of its own
      byte_pieces.push_back({Take(s, need, 64), need});
      return byte_pieces.back().first;
    }
    if (static_cast<size_t>(byte_free_end - byte_free) < kTextBlock) {
      byte_pieces.push_back({TakePiece(s), kPiece});
      byte_free = byte_pieces.back().first;
      byte_free_end = byte_free + kPiece;
    }
    char* to = byte_free;
    byte_free += kTextBlock;
    byte_at[part] = to + need;
    byte_end[part] = to + kTextBlock - kSlack;
    return to;
  }
  void Start(Setting& s) {
    for (size_t p = 0; p < kParts; ++p) tail[p] = NewBlock(s, p);
  }
  size_t RowsIn(size_t part, size_t block) const { return block + 1 < list[part].size() ? kBlockRows : static_cast<size_t>(tail[part] - list[part][block]) / m_bytes; }
  size_t RowsOf(size_t part) const { return list[part].empty() ? 0 : (list[part].size() - 1) * kBlockRows + RowsIn(part, list[part].size() - 1); }
  FRESH_INLINE static char* PieceOf(const char* cell) { return reinterpret_cast<char*>(reinterpret_cast<uintptr_t>(cell) & ~(kPiece - 1)); }
  FRESH_INLINE char* CellOf(const char* cell, const Column& c) const {
    char* piece = PieceOf(cell);
    return piece + c.at + static_cast<size_t>(cell - piece) / m_bytes * c.width;
  }
  // Goes over the blocks of a partition; the keys of the next ones are on their way meanwhile, and the texts if they will be compared
  template <class F>
  void Each(size_t part, bool with_texts, F&& f) const {
    const auto& of = list[part];
    const size_t ahead = with_texts ? 2 : 1;
    const auto fetch = [&](const char* from, size_t bytes) { for (size_t at = 0; at < bytes; at += 64) __builtin_prefetch(from + at); };
    for (size_t b = 0; b < of.size(); ++b) {
      if (b + ahead < of.size()) {
        fetch(of[b + ahead], kBlockRows * m_bytes);
        if (with_texts) fetch(CellOf(of[b + ahead], text), kBlockRows * 16);
      }
      if (with_texts && b + 1 < of.size()) {
        const Text* next = reinterpret_cast<const Text*>(CellOf(of[b + 1], text));
        for (size_t i = 0, n = RowsIn(part, b + 1); i < n; ++i) __builtin_prefetch(__builtin_unpredictable(IsLong(next[i].size)) ? next[i].data : next[i].head);
      }
      if (const size_t n = RowsIn(part, b)) f(static_cast<const char*>(of[b]), n);
    }
  }
  void Free(Setting& s) {
    for (char* p : pieces) Give(s, p, kPiece, kPiece);
    for (auto& [p, size] : byte_pieces) Give(s, p, size, size == kPiece ? kPiece : 64);
    pieces.clear();
    byte_pieces.clear();
  }
};

FRESH_COLD inline char* NextBlock(Setting& s, Spread& to, size_t part) { return to.NewBlock(s, part); }

template <class M, bool kAll, bool kCells, class Keys>
FRESH_PASS LAB_STEP(add) void SpreadKeys(Setting& s, Spread& to, const Keys& keys_in, u64 k, const u16* list, size_t n, char** cells) {
  constexpr uintptr_t kEnd = kBlockRows * sizeof(M) - 1;
  const Keys keys = keys_in;
  char** const tail = to.tail;
#pragma clang loop unroll_count(4)
  for (size_t j = 0; j < n; ++j) {
    const M m = keys.At(kAll ? j : list[j]);
    const size_t part = HashOf(m, k) >> (32 - kPartBits);
    char* cell = tail[part];
    Put<M>(cell, m);
    if constexpr (kCells) cells[j] = cell;
    cell += sizeof(M);
    __builtin_prefetch(cell + 64, 1);
    if ((reinterpret_cast<uintptr_t>(cell) & kEnd) == 0) [[unlikely]] cell = NextBlock(s, to, part);
    tail[part] = cell;
  }
}

// one more column: value(i) of row i
template <class M, class T, bool kAll, class F>
FRESH_INLINE void SpreadColumn(const Spread::Column& c, const u16* list, size_t n, char* const* cells, F value) {
  const size_t at = c.at;
  for (size_t j = 0; j < n; ++j) {
    const size_t i = kAll ? j : list[j];
    if constexpr (sizeof(M) == sizeof(T)) {
      Put<T>(cells[j] + at, value(i));
    } else {
      char* piece = Spread::PieceOf(cells[j]);
      Put<T>(piece + at + static_cast<size_t>(cells[j] - piece) / sizeof(M) * sizeof(T), value(i));
    }
  }
}
template <class S, bool kAll, class Keys>
FRESH_PASS LAB_STEP(add) void SpreadRest(const Spread& to, const Keys& keys_in, const u16* list, size_t n, char* const* cells, const i64* const* inputs) {
  using M = typename S::M;
  const Keys keys = keys_in;
  if constexpr (S::kHasW) SpreadColumn<M, typename S::W, kAll>(to.w, list, n, cells, [&](size_t i) { return keys.Rest(i); });
  if constexpr (requires { keys.times; }) if (to.times.width) SpreadColumn<M, u32, kAll>(to.times, list, n, cells, [&](size_t i) { return static_cast<u32>(keys.times[i]); });
  if (inputs)
    for (size_t c = 0; c < to.columns.size(); ++c) {
      const i64* v = inputs[c];
      SpreadColumn<M, i64, kAll>(to.columns[c], list, n, cells, [&](size_t i) { return v[i]; });
    }
}

template <bool kAll>
FRESH_PASS LAB_STEP(add) void SpreadTexts(Setting& s, Spread& to, const Text* text, const u16* list, size_t n, char* const* cells) {
  const size_t at = to.text.at;
  char** const byte_at = to.byte_at;
  char** const byte_end = to.byte_end;
  for (size_t j = 0; j < n; ++j) {
    const Text* t = text + (kAll ? j : list[j]);
    const u64 first = Get<u64>(t);
    u64 second = Get<u64>(t->rest);
    const u32 size = static_cast<u32>(first);
    const bool is_long = IsLong(size);
    const char* from = __builtin_unpredictable(is_long) ? reinterpret_cast<const char*>(second) : t->head;
    const size_t need = __builtin_unpredictable(is_long) ? Padded(size) : 0;
    const size_t part = Mixed(Get<u64>(cells[j])) >> (32 - kPartBits);
    char* bytes = byte_at[part];
    if (static_cast<size_t>(byte_end[part] - bytes) < need) [[unlikely]] bytes = to.NewBytes(s, part, need);
    else byte_at[part] = bytes + need;
    if (need > 128 || !MayRead128(from)) [[unlikely]] std::memcpy(bytes, from, is_long ? size : 0);
    else Copy128(bytes, from);
    __builtin_prefetch(bytes + need + 64, 1);  // for the next text of this partition
    __builtin_prefetch(bytes + need + 127, 1);
    second = __builtin_unpredictable(is_long) ? reinterpret_cast<u64>(bytes) : second;
    char* piece = Spread::PieceOf(cells[j]);
    char* cell = piece + at + static_cast<size_t>(cells[j] - piece) * 2;
    Put<u64>(cell, first);
    Put<u64>(cell + 8, second);
  }
}

// ---------------------------------------------------------------- is a row alone?
// Two bits per place, 8 to 16 places per row: "seen" and "seen twice". A row whose place was seen once has a key of its own for certain.

struct Map {
  u64* at = nullptr;
  size_t bytes = 0;  // allocated
  u64 places = 0;
  size_t Words() const { return places / 64 * 2 + 2; }
};

template <class M>
FRESH_PASS LAB_STEP(merge) void See(const Map& map, int skip, u64 k, const M* m, size_t n) {
  u64* const at = map.at;
  const u64 places = map.places;
#pragma clang loop unroll_count(2)
  for (size_t i = 0; i < n; ++i) {
    const u64 place = PlaceOf(HashOf(m[i], k) << skip, places);
    u64* const word = at + place / 64 * 2;
    const u64 bit = u64{1} << (place % 64), seen = word[0];
    word[1] |= seen & bit;
    word[0] = seen | bit;
  }
}
template <class M>
FRESH_PASS LAB_STEP(merge) void Part(const Map& map, int skip, u64 k, const M* m, size_t n, u16* alone, size_t& alone_out, u16* others, size_t& others_out) {
  const u64* const at = map.at;
  const u64 places = map.places;
  size_t a = 0, o = 0;
#pragma clang loop unroll_count(2)
  for (size_t i = 0; i < n; ++i) {
    const u64 place = PlaceOf(HashOf(m[i], k) << skip, places);
    const u64 twice = Hide(at[place / 64 * 2 + 1] >> (place % 64) & 1);
    alone[a] = static_cast<u16>(i);
    a += twice ^ 1;
    others[o] = static_cast<u16>(i);
    o += twice;
  }
  alone_out = a;
  others_out = o;
}

// ---------------------------------------------------------------- the statement

struct WorkerData {  // what a worker leaves behind
  Held table;
  Spread spread[2];  // single rows, rows that stand for several
  Arena texts;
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
      if (has_input) s_.from.push_back(s_.input_of.size());
      s_.input_of.push_back(has_input ? static_cast<int>(s_.inputs++) : -1);
    }
    s_.size = S::kFunctions ? at : S::kSize;
    for (size_t k = 0; k < setup.keys.size(); ++k) if (setup.keys[k] == KeyType::kText) s_.text_column = k;
  }
  ~Table() override {
    for (auto& p : parts_) {
      FreeHeld(s_, p->table);
      for (Spread& r : p->spread) r.Free(s_);
      p->texts.Free(s_);
    }
    for (auto& c : scratch_) {
      FreeHeld(s_, c->table);
      Give(s_, reinterpret_cast<char*>(c->map.at), c->map.bytes, 64);
    }
  }

  bool WantsHashes() const override { return false; }
  std::unique_ptr<Worker> NewWorker() override {
    parts_.push_back(std::make_unique<WorkerData>());
    std::vector<size_t> inputs(s_.inputs, 8), states;
    for (const Aggregate& a : s_.setup.aggregates) states.push_back((a.state_bytes + 7) / 8 * 8);
    parts_.back()->spread[0].Init(sizeof(M), kBytesOf<W>, S::kText, 0, inputs);
    parts_.back()->spread[1].Init(sizeof(M), kBytesOf<W>, S::kText, S::kCounts ? 4 : 0, S::kFunctions ? states : inputs);
    return std::make_unique<Mine>(s_, *parts_.back());
  }
  size_t Bytes() const override { return s_.bytes.load(std::memory_order_relaxed); }
  size_t PartitionCount() override;
  void Merge(size_t partition) override;
  void Read(size_t partition, Sink& sink) override;

 private:
  class Mine;
  using Ready = KeysReady<M, W>;

  // What the merge of a partition needs, used again for the next one
  struct Scratch {
    Held table;
    bool few_new = false, far = false;
    Map map;
    bool by_map = false;
    Lists lists;
    u32 at[kBatch], offsets[kBatch + 1];
    // rows of several blocks that met another key at their first look
    size_t rest = 0, rest_from = 0, rest_kind = 0;
    M rest_m[kBatch];
    u64 rest_w[kBatch * 2];
    u32 rest_times[kBatch];
    Text rest_text[S::kText ? kBatch : 1];
    std::vector<i64> rest_columns;
    const char* rest_cell[S::kFunctions ? kBatch : 1];
    const Spread* rest_spread[S::kFunctions ? kBatch : 1];
    // groups on their way out
    u16 alone[kBlockRows + 1], others[kBlockRows + 1];
    size_t out = 0;
    M out_m[kEmit + 1];
    u64 out_w[kEmit * 2];
    Text out_text[S::kText ? kEmit : 1];
    i64 one[2] = {1, 1};
    i64 states[kMostSums + 1][kEmit][2];
    std::array<std::vector<const std::byte*>, kMostColumns + 2> pointers;
    std::vector<char> single;  // functions: states of single rows that are alone
    std::vector<i64> single_columns;
    alignas(64) u64 values[8][kEmit];
    u64 valid[8][kEmit / 64];
    std::vector<KeyColumn> keys;
    Pointers call;

    explicit Scratch(const Setting& s) : rest_columns(s.inputs * kBatch) {
      for (auto& p : pointers) p.resize(kEmit);
      if constexpr (!S::kFunctions) {
        for (size_t k = 0; k <= kMostSums; ++k)
          for (size_t i = 0; i < kEmit; ++i) pointers[k][i] = reinterpret_cast<const std::byte*>(states[k][i]);
        for (size_t i = 0; i < kEmit; ++i) pointers[kMostSums + 1][i] = reinterpret_cast<const std::byte*>(one);
      }
    }
    W* RestW() { return reinterpret_cast<W*>(rest_w); }
    W* OutW() { return reinterpret_cast<W*>(out_w); }
  };
  struct Block {  // some spread rows, in columns
    const M* m;
    const W* w;
    const Text* text;
    const u32* times;  // nullptr: single rows
    const i64* columns[kMostColumns];
    const Spread* spread;
    const char* cell;
    size_t kind;
  };
  Block BlockOf(const Spread& r, const char* cell, size_t kind) const {
    Block b{};
    b.m = reinterpret_cast<const M*>(cell);
    if constexpr (S::kHasW) b.w = reinterpret_cast<const W*>(r.CellOf(cell, r.w));
    if constexpr (S::kText) b.text = reinterpret_cast<const Text*>(r.CellOf(cell, r.text));
    if (r.times.width) b.times = reinterpret_cast<const u32*>(r.CellOf(cell, r.times));
    if (!S::kFunctions || kind == 0) for (size_t c = 0; c < s_.inputs; ++c) b.columns[c] = reinterpret_cast<const i64*>(r.CellOf(cell, r.columns[c]));
    b.spread = &r;
    b.cell = cell;
    b.kind = kind;
    return b;
  }

  void Room(Scratch& c, int skip, size_t rows);
  template <class Keys>
  void Around(Scratch& c, int skip, const Keys& keys, const Text* text, size_t left);
  void MergeBlock(Scratch& c, int skip, const Block& b, size_t n);
  void Later(Scratch& c, const Block& b, const u16* list, size_t n);
  void MergeRest(Scratch& c, int skip);
  void NewStates(Scratch& c, u32 before);
  void Update(Scratch& c, size_t kind, const u32* at, const i64* const* columns, size_t n, const Spread* spread, const char* cell);
  void MergeGroups(Scratch& c, const Held& t, size_t n, int skip);
  void MergeHeld(Scratch& c, const Held& t, size_t partition, bool all, int skip);
  bool MostlyAlone(Scratch& c, size_t partition, size_t rows, int skip);
  void ReadAlone(Scratch& c, const Spread& r, size_t kind, size_t partition, int skip, Sink& sink);
  void EmitHeld(Scratch& c, const Held& t, Sink& sink);
  void Out(Scratch& c, size_t n, const std::byte* const* const* states, Sink& sink);
  void Unpack(Scratch& c, size_t n);
  Scratch* TakeScratch();
  void GiveScratch(Scratch* c) {
    std::lock_guard guard(lock_);
    free_.push_back(c);
  }

  Setting s_;
  std::vector<std::unique_ptr<WorkerData>> parts_;
  std::mutex lock_;
  std::vector<std::unique_ptr<Scratch>> scratch_;
  std::vector<Scratch*> free_;
  std::array<Scratch*, kParts> of_{};
  std::atomic<u64> groups_hint_{0};
  std::atomic<int> alone_hint_{0};  // 1: most rows of a partition are alone, 2: they are not
  bool one_table_ = false;
  size_t partitions_ = 1;
};

// ---------------------------------------------------------------- the first phase

template <class S>
class Table<S>::Mine final : public Worker {
 public:
  Mine(Setting& s, WorkerData& part) : s_(s), part_(part) {
    const size_t budget = s_.setup.l2_bytes / 4 * 3;
    in_l2_ = budget / (4 + s_.size / 2);  // places, with one group for two of them
    most_ = (budget + s_.setup.l3_bytes / 2) / 2;  // bytes: twice of that is what a table may grow to
    small_ = s_.setup.l2_bytes / 256;     // up to here the directory is nearly empty: it is in L1 or near
    middle_ = s_.setup.l2_bytes / 64;
    fold_columns_.resize(s_.inputs * kBatch);
    if constexpr (S::kFunctions) {
      dummy_.resize(s_.size / 8 + 1);
      for (size_t a = 0; a < s_.setup.aggregates.size(); ++a) s_.setup.aggregates[a].init(reinterpret_cast<std::byte*>(dummy_.data()) + s_.state_at[a]);
    }
    if constexpr (S::kText) for (auto& l : copies_.list) l.resize(kBatch + 1);
    MakeHeld<S>(s_, part_.table, in_l2_ / 64, LimitOf(in_l2_ / 64));
  }

  void Add(const Chunk& chunk) override {
    Args args{};
    for (size_t c = 0; c < s_.inputs; ++c) {
      const Input& in = chunk.inputs[s_.from[c]];
      args.column[c] = in.values;
      if (in.valid) {
        std::fprintf(stderr, "fresh: inputs with NULLs are not in this version\n");
        std::exit(1);
      }
    }
    const Draw& x = s_.draw;
    const size_t n = chunk.rows;
    const bool look = runs_.Look();
    if constexpr (S::kText) {
      const KeyColumn& texts = chunk.keys[s_.text_column];
      args.text = static_cast<const Text*>(texts.values);
      if (texts.valid) args.text = WithoutNulls(texts, n);
      const W* w = nullptr;
      if constexpr (S::kHasW) w = NumbersBeside(chunk);
      FetchTexts(args.text, n);
      if (look && FindTextRuns(w, args.text, n)) {
        if constexpr (S::kHasW) runs_.Pick(w, FoldW()), w = FoldW();
        fold_text_.resize(kBatch);
        runs_.Pick(args.text, fold_text_.data());
        args.text = fold_text_.data();
        HashTexts(w, args.text, runs_.n, fold_k_);
        Folded(Ready{fold_k_, w}, n, args);
      } else {
        HashTexts(w, args.text, n, fold_k_);
        Rows(Ready{fold_k_, w}, n, args);
      }
    } else if constexpr (std::is_same_v<M, u32>) {
      const u32* k = static_cast<const u32*>(chunk.keys[0].values);
      if (look && runs_.Find(n, [k](size_t i) { return k[i] != k[i - 1]; })) {
        runs_.Pick(k, reinterpret_cast<u32*>(fold_k_));
        Folded(KeysReady<u32, None>{reinterpret_cast<const u32*>(fold_k_), nullptr}, n, args);
      } else {
        Rows(KeysReady<u32, None>{k, nullptr}, n, args);
      }
    } else if constexpr (!S::kHasW) {
      const u64* k = words_[0];
      if (chunk.keys.size() == 1 && !s_.words.nulls) k = static_cast<const u64*>(chunk.keys[0].values);
      else Pack(chunk);
      if (look && runs_.Find(n, [k](size_t i) { return k[i] != k[i - 1]; })) {
        runs_.Pick(k, fold_k_);
        Folded(Keys64{fold_k_, x.k}, n, args);
      } else {
        Rows(Keys64{k, x.k}, n, args);
      }
    } else {
      const u64* k = words_[0];
      const W* w = reinterpret_cast<const W*>(words_[1]);
      if (sizeof(W) == 4 && chunk.keys.size() == 2 && !s_.words.nulls) {
        const bool first = chunk.keys[0].type == KeyType::kInt32;
        k = static_cast<const u64*>(chunk.keys[first].values);
        w = static_cast<const W*>(chunk.keys[!first].values);
      } else {
        Pack(chunk);
        if constexpr (sizeof(W) == 4) for (size_t i = 0; i < n; ++i) Put<u32>(reinterpret_cast<u32*>(words_[1]) + i, static_cast<u32>(words_[1][i]));
      }
      if (look && runs_.Find(n, [k, w](size_t i) { return ((k[i] ^ k[i - 1]) | (w[i] ^ w[i - 1])) != 0; })) {
        runs_.Pick(k, fold_k_);
        runs_.Pick(w, FoldW());
        Folded(KeysTwo<W>{fold_k_, FoldW(), x.k, x.k2}, n, args);
      } else {
        Rows(KeysTwo<W>{k, w, x.k, x.k2}, n, args);
      }
    }
  }
  void Finish() override {}

 private:
  W* FoldW() { return reinterpret_cast<W*>(fold_w_); }
  // one row per run from here on
  template <class Keys>
  void Folded(const Keys& keys, size_t rows, Args args) {
    if constexpr (S::kFunctions) {
      args.runs = &runs_;
    } else {
      for (size_t c = 0; c < s_.inputs; ++c) {
        i64* to = fold_columns_.data() + c * kBatch;
        runs_.Sum(args.column[c], to, rows, before_);
        args.column[c] = to;
      }
    }
    Weighted<Keys, u16> weighted{keys, runs_.times};
    Rows(weighted, runs_.n, args);
  }
  // Texts: the 16 bytes of the value first. If only the first 8 are the same (length, first 4 bytes), the texts themselves decide.
  LAB_STEP(other) bool FindTextRuns(const W* w, const Text* text, size_t n) {
    if (n < 2) return false;
    const u64* const v = reinterpret_cast<const u64*>(text);
    u64 second[kBatch / 64 + 1], numbers[kBatch / 64 + 1];
    Runs::MarkPairs(n, v, runs_.bits, second);
    const size_t words = (n + 63) / 64;
    if constexpr (S::kHasW) {
      Runs::Mark(n, numbers, [w](size_t i) { return w[i] != w[i - 1]; });
      for (size_t b = 0; b < words; ++b) runs_.bits[b] |= numbers[b];
    }
    size_t changed = 0, count = 0;
    u16* const maybe = lists_.check;
    for (size_t b = 0; b < words; ++b) {
      changed += static_cast<size_t>(__builtin_popcountll(runs_.bits[b]));
      for (u64 rest = second[b] & ~runs_.bits[b]; rest; rest &= rest - 1) maybe[count++] = static_cast<u16>(b * 64 + static_cast<size_t>(std::countr_zero(rest)));
      runs_.bits[b] |= second[b];
    }
    if (!runs_.Possible(n, n - 1 - changed)) return false;
    ByClasses(text, maybe, count);
    [&]<size_t... kClass>(std::index_sequence<kClass...>) {
      (([&] {
         if constexpr (kClass != 0)
           for (size_t j = 0, m = lists_.by_n[kClass]; j < m; ++j) {
             const size_t i = lists_.by[kClass][j];
             runs_.bits[i / 64] ^= u64{SameBytes<kClass>(text[i].data, text[i - 1].data, text[i].size)} << (i % 64);
           }
       }()), ...);
    }(std::make_index_sequence<kClasses>());
    return runs_.Starts(n);
  }
  // The bytes of long texts are asked for in the order in which they lie, before the passes by class jump around in them
  LAB_STEP(other) void FetchTexts(const Text* text, size_t n) {
    size_t many = 0;
    for (size_t i = 0; i < n; i += 64) many += IsLong(text[i].size);
    if (many * 8 < n / 64) return;
    for (size_t i = 0; i < n; ++i) {
      const char* p = __builtin_unpredictable(IsLong(text[i].size)) ? text[i].data : text[i].head;
      __builtin_prefetch(p, 0, 2);
      __builtin_prefetch(p + 64, 0, 2);
    }
  }
  FRESH_INLINE void ByClasses(const Text* text, const u16* list, size_t n) {
    std::memset(lists_.by_n, 0, sizeof(lists_.by_n));
    for (size_t j = 0; j < n; ++j) {
      const size_t i = list ? list[j] : j;
      const size_t c = ClassOf(text[i].size);
      lists_.by[c][lists_.by_n[c]++] = static_cast<u16>(i);
    }
  }
  LAB_STEP(other) void HashTexts(const W* w, const Text* text, size_t n, u64* to) {
    const u64* const key = s_.draw.text;
    ByClasses(text, nullptr, n);
    [&]<size_t... kClass>(std::index_sequence<kClass...>) {
      (([&] {
         const u16* list = lists_.by[kClass];
         for (size_t j = 0, m = lists_.by_n[kClass]; j < m; ++j) to[list[j]] = HashText<kClass>(text[list[j]], key);
       }()), ...);
    }(std::make_index_sequence<kClasses>());
    if constexpr (S::kHasW)
      for (size_t i = 0; i < n; ++i) {
        to[i] = Fold(to[i] ^ key[18], static_cast<u64>(w[i]) ^ key[19]);
        if constexpr (sizeof(W) == 16) to[i] = Fold(to[i] ^ key[18], static_cast<u64>(w[i] >> 64) ^ key[20]);
      }
  }

  LAB_STEP(other) void Pack(const Chunk& chunk) {
    u64* const words[2] = {words_[0], words_[1]};
    s_.words.Pack(chunk, words);
  }
  // the numbers beside a text, as one value per row
  const W* NumbersBeside(const Chunk& chunk) {
    if constexpr (S::kHasW) {
      if (chunk.keys.size() == 2 && !s_.words.nulls && s_.words.bits == 64) return static_cast<const W*>(chunk.keys[1 - s_.text_column].values);
      Pack(chunk);
      if constexpr (sizeof(W) == 16) for (size_t i = 0; i < chunk.rows; ++i) wide_[i] = static_cast<u128>(words_[1][i]) << 64 | words_[0][i];
      else return reinterpret_cast<const W*>(words_[0]);
      return reinterpret_cast<const W*>(wide_);
    }
    return nullptr;
  }
  const Text* WithoutNulls(const KeyColumn& texts, size_t n) {
    const Text* from = static_cast<const Text*>(texts.values);
    if (texts_.empty()) texts_.resize(kBatch);
    Text null{};
    null.size = kNullText;
    for (size_t i = 0; i < n; ++i) texts_[i] = texts.IsValid(i) ? from[i] : null;
    return texts_.data();
  }

  size_t LimitOf(u64 cap) const { return cap <= small_ ? cap / 16 : cap <= middle_ ? cap / 8 : cap / 2; }
  void Grow(u64 cap) { GrowHeld<S>(s_, part_.table, cap, LimitOf(cap), 0); }

  // What a row costs that isn't found: it is written, read and looked up later. The unit is a look into a table in L2, which costs about as
  // much as moving 8 bytes; a look into L3 costs about 4.
  double CostOfSpreading() const {
    double bytes = static_cast<double>(part_.spread[0].row_bytes);
    if (S::kText && texts_kept_) bytes += static_cast<double>(text_bytes_) / static_cast<double>(texts_kept_);
    return 1 + bytes / 8;
  }

  // The table is full
  LAB_STEP(grow) void Full() {
    Held& t = part_.table;
    if (t.cap < in_l2_) {
      Grow(std::min(t.cap * 4, in_l2_));
      return;
    }
    const double groups = static_cast<double>(t.Count()), rows = static_cast<double>(seen_);
    if (!settled_) {
      // Beyond L2 only if the hits of twice as many groups pay for it. What they would bring is guessed from the share of the rows that
      // found their group while the second quarter and the second half of the table were filled.
      const double before = 1 - (half_.groups - quarter_.groups) / std::max(1.0, half_.rows - quarter_.rows);
      const double now = 1 - (groups - half_.groups) / std::max(1.0, rows - half_.rows);
      const double text = S::kText ? static_cast<double>(text_bytes_) / static_cast<double>(texts_kept_ + 1) : 0;
      if (static_cast<double>(t.cap) * (4 + (static_cast<double>(s_.size) + text) / 2) < static_cast<double>(most_) && 2 * (now - before) * CostOfSpreading() >= 3) {
        Grow(t.cap * 2);
        return;
      }
      settled_ = true;
    }
    filled_ = 1 - groups / rows;
    asked_ = missed_ = 0;
    if (filled_ * CostOfSpreading() >= (t.cap > in_l2_ ? 4 : 1)) {
      if (trust_ == 0) {
        mode_ = Mode::kAsk;
      } else {  // a kept table went out of date not long ago
        --trust_;
        WriteOut();
        mode_ = Mode::kLists;
      }
      return;
    }
    wait_ = wait_ ? wait_ * 2 : seen_ * 8;  // hardly any repeats: only spread. Later a table is tried again, more and more seldom.
    until_ = Spreads() + wait_;
    WriteOut();
    mode_ = Mode::kSpread;
  }

  // The groups of the table go into the partitions, in one stream while they are in L2, and it is empty again
  void WriteOut() {
    Held& t = part_.table;
    Spread& to = part_.spread[1];
    if (!to.Started()) to.Start(s_);
    const size_t size = SizeOf<S>(t), count = t.Count();
    for (size_t from = 0; from < count; from += kBatch) {
      const size_t n = std::min(kBatch, count - from);
      const KeysHeld keys{t.rows + (from + 2) * size, size};
      if (to.OnlyM()) {
        SpreadKeys<M, true, false>(s_, to, keys, s_.draw.k, nullptr, n, cells_);
      } else {
        SpreadKeys<M, true, true>(s_, to, keys, s_.draw.k, nullptr, n, cells_);
        SpreadGroups(to, keys, n);
      }
      to.rows += n;
    }
    Empty<S>(s_, t);
    seen_ = 0;
    quarter_ = half_ = {};
  }
  struct KeysHeld {  // groups of a table as rows
    using W = typename S::W;
    const char* rows;
    size_t size;
    FRESH_INLINE M At(size_t i) const { return Get<M>(rows + i * size); }
  };
  LAB_STEP(add) void SpreadGroups(const Spread& to, const KeysHeld& keys, size_t n) {
    const auto row = [&](size_t i) { return keys.rows + i * keys.size; };
    if constexpr (S::kHasW) SpreadColumn<M, W, true>(to.w, nullptr, n, cells_, [&](size_t i) { return Get<W>(row(i) + S::kW); });
    if constexpr (S::kText) SpreadColumn<M, u128, true>(to.text, nullptr, n, cells_, [&](size_t i) { return Get<u128>(row(i) + S::kT); });  // the bytes stay where they are
    if constexpr (S::kCounts) SpreadColumn<M, u32, true>(to.times, nullptr, n, cells_, [&](size_t i) { return static_cast<u32>(Get<u64>(row(i) + S::kC)); });
    if constexpr (S::kFunctions) {
      for (size_t a = 0; a < to.columns.size(); ++a)
        for (size_t i = 0; i < n; ++i) std::memcpy(to.CellOf(cells_[i], to.columns[a]), row(i) + s_.state_at[a], to.columns[a].width);
    } else {
      for (size_t c = 0; c < to.columns.size(); ++c) SpreadColumn<M, i64, true>(to.columns[c], nullptr, n, cells_, [&](size_t i) { return Get<i64>(row(i) + S::kS + 8 * c); });
    }
  }
  size_t Spreads() const { return part_.spread[0].rows + part_.spread[1].rows; }

  template <class Keys>
  void Rows(Keys keys, size_t n, Args args) {
    Held& t = part_.table;
    all_rows_ += kBatch;  // more than there are
    if (all_rows_ >= (u64{1} << 32) - kBatch && t.Count()) WriteOut(), all_rows_ = 0;  // counts of spread rows have 4 bytes
    while (true) {
      size_t done = n;
      switch (mode_) {
        case Mode::kJump: {
          size_t away = 0;
          const u32 before = t.next;
          Clean(t, n);
          done = FindWithJump<S>(t, keys, n, args, s_.draw.k, at_, away);
          seen_ += done;
          After(args, before, done);
          Mark();
          if (done < n) Full();
          if (mode_ == Mode::kJump && (t.cap > middle_ || away * 8 > n)) mode_ = Mode::kLists;
          break;
        }
        case Mode::kLists: {
          if (!t.HasRoom(n)) {
            if (t.cap > middle_) Full();
            else mode_ = Mode::kJump;
            continue;
          }
          InTable(t, keys, n, args);
          Mark();
          break;
        }
        case Mode::kAsk: Ask(t, keys, n, args); break;
        case Mode::kSpread:
          SpreadRows<true>(keys, nullptr, n, args, n);
          if (Spreads() > until_) mode_ = Mode::kLists;
          break;
      }
      if (done == n) return;
      n -= done;
      keys.Skip(done);
      if (args.text) args.text += done;
      if (args.runs) args.first += done;
      else for (auto& v : args.column) if (v) v += done;
    }
  }

  void Mark() {
    const Held& t = part_.table;
    const size_t groups = t.Count(), limit = t.Limit();
    const Point here{static_cast<double>(seen_), static_cast<double>(groups)};
    if (groups <= limit / 4) quarter_ = here;
    if (groups <= limit / 2) half_ = here;
  }

  // New groups keep their texts, functions do their part
  FRESH_INLINE void After(const Args& args, u32 before, size_t n) {
    Held& t = part_.table;
    if constexpr (S::kText) if (t.next != before) KeepTexts(t, before);
    if constexpr (S::kFunctions) {
      InitStates(s_, t.rows, before, t.next, t.Unit());
      CallUpdates(args, n, [&](size_t a, size_t i) { return reinterpret_cast<std::byte*>(RowOf(t.rows + s_.state_at[a], at_[i])); });
    }
  }
  // state(a, i): the state of aggregate a for row i of the rows at hand
  template <class F>
  LAB_STEP(update) void CallUpdates(const Args& args, size_t n, F state) {
    for (size_t a = 0; a < s_.setup.aggregates.size(); ++a) {
      const i64* in = s_.input_of[a] < 0 ? nullptr : args.column[s_.input_of[a]];
      size_t rows = n;
      if (args.runs) {
        const u16* start = args.runs->start + args.first;
        rows = start[n] - start[0];
        for (size_t j = 0; j < n; ++j) {  // all rows of a run get its state, eight at once: what is too much the next run writes over
          std::byte* const to = state(a, j);
          for (size_t i = start[j] - start[0], end = start[j + 1] - start[0]; i < end; i += 8)
            for (size_t k = 0; k < 8; ++k) call_.to[i + k] = to;
        }
        if (in) in += start[0];
      } else {
        for (size_t i = 0; i < n; ++i) call_.to[i] = state(a, i);
      }
      s_.setup.aggregates[a].update({in, nullptr}, call_.to, rows);
    }
  }
  LAB_STEP(add) void KeepTexts(Held& t, u32 before) {
    for (u32 at = before; at != t.next; at += t.Unit()) {
      char* text = RowOf(t.rows, at) + S::kT;
      const u32 size = Get<u32>(text);
      if (!IsLong(size)) continue;
      char* to = part_.texts.Room(s_, Padded(size));
      copies_.Add(ClassOf(size), to, Get<const char*>(text + 8), size);
      Put(text + 8, to);
      text_bytes_ += Padded(size);
    }
    texts_kept_ += (t.next - before) / t.Unit();
    copies_.Run();
  }

  bool Far(const Held& t) const { return t.DirBytes() + t.bytes > s_.setup.l2_bytes; }

  template <class Keys>
  void InTable(Held& t, const Keys& keys, size_t n, const Args& args) {
    const bool far = Far(t);
    const size_t piece = far ? 256 : n;
    size_t away = 0;
    const u32 before = t.next;
    Keys now = keys;
    for (size_t from = 0; from < n; from += piece, now.Skip(piece)) {
      Finder<S, false, false, Keys> find{t, 0, now, args.text ? args.text + from : nullptr, s_.draw.k, far, far, at_ + from, lists_};
      const size_t left = find.All(std::min(piece, n - from), 0, few_new_, away);
      if (left) [[unlikely]] {
        for (size_t j = 0; j < left; ++j) {
          lists_.left[j] = static_cast<u16>(lists_.left[j] + from);
          at_[lists_.left[j]] = 0;
        }
        SpreadRows<false>(keys, lists_.left, left, args, n);
      }
    }
    seen_ += n;
    After(args, before, n);
    if constexpr (S::kN != 0) UpdateSums<S>(t.rows, at_, args.column, n);
    few_new_ = (t.next - before) / t.Unit() * 8 < n * 3;
    if (away * 16 < n && t.cap <= middle_) mode_ = Mode::kJump;
  }

  template <class Keys>
  void Ask(Held& t, const Keys& keys, size_t n, const Args& args) {
    const bool far = Far(t);
    const size_t piece = far ? 256 : n;
    const u64 k = s_.draw.k;
    lists_.misses = 0;
    Keys now = keys;
    for (size_t from = 0; from < n; from += piece, now.Skip(piece)) {
      const size_t rows = std::min(piece, n - from), before = lists_.misses;
      if (far) FetchGroups<S, false>(t, 0, now, k, rows);
      u32* at = at_ + from;
      size_t left = 0;
      for (size_t step = 0; step < kTail && (left || !step); ++step) {
        left = step ? AskPass<S, false>(t, now, k, lists_.left, left, step, lists_.left, at, lists_) : AskPass<S, true>(t, now, k, nullptr, rows, 0, lists_.left, at, lists_);
        if constexpr (S::kText) {
          if (!lists_.checks) continue;
          const size_t passed = left;
          left = CompareTexts<S>(t, now, args.text + from, at, lists_, lists_.left, left, far);
          for (size_t j = passed; j < left; ++j) at[lists_.left[j]] = 0;
        }
      }
      for (size_t j = 0; j < left; ++j) lists_.missing[lists_.misses++] = lists_.left[j];
      if (from) for (size_t j = before; j < lists_.misses; ++j) lists_.missing[j] = static_cast<u16>(lists_.missing[j] + from);
    }
    After(args, t.next, n);
    if constexpr (S::kN != 0) UpdateSums<S>(t.rows, at_, args.column, n);
    if (lists_.misses) SpreadRows<false>(keys, lists_.missing, lists_.misses, args, n);
    asked_ += n;
    missed_ += lists_.misses;
    if (asked_ >= 8 * kBatch) {
      // A full table that finds less than it did while it was filled is out of date: the next one starts with the groups of today
      if (static_cast<double>(asked_ - missed_) < static_cast<double>(asked_) * filled_) WriteOut(), mode_ = Mode::kLists, trust_ = 8;
      asked_ = missed_ = 0;
    }
  }

  // The rows in the list, or all, of the n_all rows at hand
  template <bool kAll, class Keys>
  void SpreadRows(const Keys& keys, const u16* list, size_t n, const Args& args, size_t n_all) {
    constexpr bool kFolded = requires { keys.times; };
    Spread& to = part_.spread[kFolded];
    if (!to.Started()) to.Start(s_);
    if (to.OnlyM()) {
      SpreadKeys<M, kAll, false>(s_, to, keys, s_.draw.k, list, n, cells_);
    } else {
      SpreadKeys<M, kAll, true>(s_, to, keys, s_.draw.k, list, n, cells_);
      SpreadRest<S, kAll>(to, keys, list, n, cells_, S::kFunctions && kFolded ? nullptr : args.column);
      if constexpr (S::kText) SpreadTexts<kAll>(s_, to, args.text, list, n, cells_);
    }
    if constexpr (S::kFunctions && kFolded) {  // a folded row carries states: made, updated by all its rows
      for (size_t i = 0; i < n_all; ++i) cell_of_[i] = nullptr;
      for (size_t j = 0; j < n; ++j) cell_of_[kAll ? j : list[j]] = cells_[j];
      for (size_t a = 0; a < s_.setup.aggregates.size(); ++a)
        for (size_t j = 0; j < n; ++j) s_.setup.aggregates[a].init(reinterpret_cast<std::byte*>(to.CellOf(cells_[j], to.columns[a])));
      std::byte* dummy = reinterpret_cast<std::byte*>(dummy_.data());
      CallUpdates(args, n_all, [&](size_t a, size_t i) { return cell_of_[i] ? reinterpret_cast<std::byte*>(to.CellOf(cell_of_[i], to.columns[a])) : dummy + s_.state_at[a]; });
    }
    to.rows += n;
  }

  enum class Mode : u8 { kJump, kLists, kAsk, kSpread };
  struct Point {
    double rows, groups;
  };

  Setting& s_;
  WorkerData& part_;
  Mode mode_ = Mode::kJump;
  bool few_new_ = true, settled_ = false;
  double filled_ = 0;  // share of the rows that found their group while the table was filled
  u64 small_, middle_, in_l2_, most_;
  u64 seen_ = 0, asked_ = 0, missed_ = 0, wait_ = 0, until_ = 0, all_rows_ = 0;
  size_t text_bytes_ = 0, texts_kept_ = 0;
  int trust_ = 0;  // so many tables are emptied at once when they are full, before one is kept and asked again
  Point quarter_{}, half_{};
  u32 at_[kBatch];
  Lists lists_;
  char* cells_[kBatch];
  char* cell_of_[S::kFunctions ? kBatch : 1];
  std::vector<u64> dummy_;
  u64 words_[2][kBatch];
  u128 wide_[S::kText && kBytesOf<W> == 16 ? kBatch : 1];
  std::vector<Text> texts_, fold_text_;
  Runs runs_;
  u64 fold_k_[kBatch], fold_w_[kBatch * 2], before_[kBatch + 1];
  std::vector<i64> fold_columns_;
  Copies copies_;
  Pointers call_;
};

// ---------------------------------------------------------------- the second phase

template <class S>
size_t Table<S>::PartitionCount() {
  size_t groups = 0, tables = 0, spread = 0;
  for (auto& p : parts_) {
    groups += p->table.Count(), tables += p->table.Count() != 0;
    spread += p->spread[0].rows + p->spread[1].rows;
  }
  one_table_ = spread == 0 && tables <= 1;
  partitions_ = spread == 0 && (one_table_ || groups * s_.size * 4 <= s_.setup.l2_bytes) ? 1 : kParts;
  return partitions_;
}

template <class S>
typename Table<S>::Scratch* Table<S>::TakeScratch() {
  {
    std::lock_guard guard(lock_);
    if (!free_.empty()) {
      Scratch* c = free_.back();
      free_.pop_back();
      return c;
    }
  }
  auto made = std::make_unique<Scratch>(s_);
  s_.bytes.fetch_add(sizeof(Scratch) + made->rest_columns.size() * 8, std::memory_order_relaxed);
  std::lock_guard guard(lock_);
  scratch_.push_back(std::move(made));
  return scratch_.back().get();
}

template <class S>
FRESH_INLINE void Table<S>::Room(Scratch& c, int skip, size_t rows) {
  if (c.table.HasRoom(rows)) [[likely]] return;
  const size_t groups = std::max(c.table.Limit() * 2, c.table.Count() + rows);
  GrowHeld<S>(s_, c.table, groups * 2, groups, skip);
  c.far = c.table.DirBytes() + c.table.bytes > s_.setup.l2_bytes;
}

// Rows that found no place within kTail steps go around the whole directory until they do. Only for keys that somebody chose knowing K.
template <class S>
template <class Keys>
void Table<S>::Around(Scratch& c, int skip, const Keys& keys, const Text* text, size_t left) {
  Held& t = c.table;
  Args args{};
  args.text = text;
  for (size_t j = 0; j < left; ++j) {
    const size_t i = c.lists.left[j];
    const M m = keys.At(i);
    u64 place = PlaceOf(HashOf(m, s_.draw.k) << skip, t.cap);
    while (t.dir[place] && !Same<S>(RowOf(t.rows, t.dir[place]), m, keys, args, i)) place = place + 1 == t.cap + kTail ? 0 : place + 1;
    if (!t.dir[place]) {
      Clean(t, 1);
      char* row = RowOf(t.rows, t.next);
      Put(row, m);
      if constexpr (S::kHasW) Put(row + S::kW, keys.Rest(i));
      if constexpr (S::kText) Put(row + S::kT, text[i]);
      t.dir[place] = t.next;
      t.next += t.Unit();
    }
    c.at[i] = t.dir[place];
    if constexpr (S::kCounts) Put<u64>(RowOf(t.rows, c.at[i]) + S::kC, Get<u64>(RowOf(t.rows, c.at[i]) + S::kC) + TimesOf(keys, i, 1));
  }
}

template <class S>
FRESH_INLINE void Table<S>::NewStates(Scratch& c, u32 before) {
  if constexpr (S::kFunctions) InitStates(s_, c.table.rows, before, c.table.next, c.table.Unit());
}

// What the rows bring for their groups, beside the count: inputs or sums in columns, or states in the cells of a block
template <class S>
FRESH_INLINE void Table<S>::Update(Scratch& c, size_t kind, const u32* at, const i64* const* columns, size_t n, const Spread* spread, const char* cell) {
  if constexpr (S::kN != 0) UpdateSums<S>(c.table.rows, at, columns, n);
  if constexpr (S::kFunctions) {
    for (size_t a = 0; a < s_.setup.aggregates.size(); ++a) {
      const Aggregate& f = s_.setup.aggregates[a];
      char* to = c.table.rows + s_.state_at[a];
      for (size_t i = 0; i < n; ++i) c.call.to[i] = reinterpret_cast<std::byte*>(RowOf(to, at[i]));
      if (kind == 0) {
        f.update({s_.input_of[a] < 0 ? nullptr : columns[s_.input_of[a]], nullptr}, c.call.to, n);
      } else if (cell) {
        const char* from = spread->CellOf(cell, spread->columns[a]);
        for (size_t i = 0; i < n; ++i) c.call.from[i] = reinterpret_cast<const std::byte*>(from + i * spread->columns[a].width);
        f.combine(c.call.from, c.call.to, n);
      } else {
        for (size_t i = 0; i < n; ++i) c.call.from[i] = reinterpret_cast<const std::byte*>(c.rest_spread[i]->CellOf(c.rest_cell[i], c.rest_spread[i]->columns[a]));
        f.combine(c.call.from, c.call.to, n);
      }
    }
  }
}

// Rows of a block that have to look further wait until there are enough of them
template <class S>
LAB_STEP(merge) void Table<S>::Later(Scratch& c, const Block& b, const u16* list, size_t n) {
  const size_t to = c.rest;
  for (size_t j = 0; j < n; ++j) c.rest_m[to + j] = b.m[list[j]];
  if constexpr (S::kHasW) for (size_t j = 0; j < n; ++j) c.RestW()[to + j] = b.w[list[j]];
  if constexpr (S::kText) for (size_t j = 0; j < n; ++j) c.rest_text[to + j] = b.text[list[j]];
  if constexpr (S::kCounts) {
    if (b.times) for (size_t j = 0; j < n; ++j) c.rest_times[to + j] = b.times[list[j]];
    else for (size_t j = 0; j < n; ++j) c.rest_times[to + j] = 1;
  }
  if constexpr (S::kFunctions) {
    if (b.kind) for (size_t j = 0; j < n; ++j) c.rest_cell[to + j] = b.cell + list[j] * sizeof(M), c.rest_spread[to + j] = b.spread;
  }
  if (!S::kFunctions || !b.kind)
    for (size_t k = 0; k < s_.inputs; ++k) {
      i64* column = c.rest_columns.data() + k * kBatch + to;
      for (size_t j = 0; j < n; ++j) column[j] = b.columns[k][list[j]];
    }
  c.rest = to + n;
}

template <class S>
LAB_STEP(merge) void Table<S>::MergeRest(Scratch& c, int skip) {
  const size_t n = c.rest;
  if (!n) return;
  Room(c, skip, n);
  const u32 before = c.table.next;
  const Weighted<Ready, u32> keys{{c.rest_m, c.RestW()}, c.rest_times};
  size_t away = 0;
  // at most 256 rows at once if the lines have to be fetched
  const size_t piece = c.far ? 256 : n;
  Weighted<Ready, u32> now = keys;
  for (size_t from = 0; from < n; from += piece, now.Skip(piece)) {
    Finder<S, true, false, Weighted<Ready, u32>> find{c.table, skip, now, c.rest_text + (S::kText ? from : 0), s_.draw.k, c.far, true, c.at + from, c.lists};
    const size_t left = find.All(std::min(piece, n - from), c.rest_from, false, away);
    if (left) [[unlikely]] {
      for (size_t j = 0; j < left; ++j) c.lists.left[j] = static_cast<u16>(c.lists.left[j] + from);
      Around(c, skip, keys, c.rest_text, left);
    }
  }
  NewStates(c, before);
  const i64* columns[kMostColumns];
  for (size_t k = 0; k < s_.inputs; ++k) columns[k] = c.rest_columns.data() + k * kBatch;
  Update(c, c.rest_kind, c.at, columns, n, nullptr, nullptr);
  c.rest = 0;
}

template <class S>
LAB_STEP(merge) void Table<S>::MergeBlock(Scratch& c, int skip, const Block& b, size_t n) {
  if (c.rest && c.rest_kind != b.kind) MergeRest(c, skip);
  c.rest_kind = b.kind;
  Room(c, skip, n);
  const u32 before = c.table.next;
  const bool hits = c.few_new;
  const Ready keys{b.m, b.w};
  size_t left;
  if (S::kCounts && b.times) {
    const Weighted<Ready, u32> weighted{keys, b.times};
    left = Finder<S, true, false, Weighted<Ready, u32>>{c.table, skip, weighted, b.text, s_.draw.k, c.far, true, c.at, c.lists}.First(n, 0, hits);
  } else {
    left = Finder<S, true, false, Ready>{c.table, skip, keys, b.text, s_.draw.k, c.far, true, c.at, c.lists}.First(n, 0, hits);
  }
  NewStates(c, before);
  if constexpr (S::kAt) {
    for (size_t j = 0; j < left; ++j) c.at[c.lists.left[j]] = 0;
    Update(c, b.kind, c.at, b.columns, n, b.spread, b.cell);
  }
  c.few_new = (c.table.next - before) / c.table.Unit() * 8 < n * 3;
  if (!left) return;
  const size_t from = hits ? 0 : 1;
  if (c.rest && (c.rest_from != from || c.rest + left > kBatch)) {
    u16 list[kBlockRows];
    std::memcpy(list, c.lists.left, left * 2);
    MergeRest(c, skip);
    c.rest_from = from;
    Later(c, b, list, left);
  } else {
    c.rest_from = from;
    Later(c, b, c.lists.left, left);
  }
}

// groups of a table of the first phase, where they stand in c.offsets
template <class S>
void Table<S>::MergeGroups(Scratch& c, const Held& t, size_t n, int skip) {
  if (!n) return;
  Room(c, skip, n);
  for (size_t i = 0; i < n; ++i) c.rest_m[i] = Get<M>(RowOf(t.rows, c.offsets[i]));
  if constexpr (S::kHasW) for (size_t i = 0; i < n; ++i) c.RestW()[i] = Get<W>(RowOf(t.rows, c.offsets[i]) + S::kW);
  if constexpr (S::kText) for (size_t i = 0; i < n; ++i) c.rest_text[i] = Get<Text>(RowOf(t.rows, c.offsets[i]) + S::kT);
  if (c.by_map) See(c.map, skip, s_.draw.k, c.rest_m, n), See(c.map, skip, s_.draw.k, c.rest_m, n);  // rows with these places have to ask the table
  const u32 before = c.table.next;
  const Ready keys{c.rest_m, c.RestW()};
  size_t away = 0;
  for (size_t from = 0, piece = c.far ? 256 : n; from < n; from += piece) {
    Ready now = keys;
    now.Skip(from);
    Finder<S, true, true, Ready> find{c.table, skip, now, c.rest_text + (S::kText ? from : 0), s_.draw.k, c.far, true, c.at + from, c.lists};
    const size_t left = find.All(std::min(piece, n - from), 0, false, away);
    if (left) [[unlikely]] {
      for (size_t j = 0; j < left; ++j) c.lists.left[j] = static_cast<u16>(c.lists.left[j] + from);
      Around(c, skip, keys, c.rest_text, left);
    }
  }
  NewStates(c, before);
  char* rows = c.table.rows;
  if constexpr (S::kCounts)
    for (size_t i = 0; i < n; ++i) {
      char* to = RowOf(rows, c.at[i]) + S::kC;
      Put<u64>(to, Get<u64>(to) + Get<u64>(RowOf(t.rows, c.offsets[i]) + S::kC) - 1);  // finding has counted 1
    }
  for (size_t k = 0; k < S::kN; ++k)
    for (size_t i = 0; i < n; ++i) {
      char* to = RowOf(rows, c.at[i]) + S::kS + 8 * k;
      Put<i64>(to, Get<i64>(to) + Get<i64>(RowOf(t.rows, c.offsets[i]) + S::kS + 8 * k));
    }
  if constexpr (S::kFunctions)
    for (size_t a = 0; a < s_.setup.aggregates.size(); ++a) {
      for (size_t i = 0; i < n; ++i) {
        c.call.from[i] = reinterpret_cast<const std::byte*>(RowOf(t.rows, c.offsets[i]) + s_.state_at[a]);
        c.call.to[i] = reinterpret_cast<std::byte*>(RowOf(rows, c.at[i]) + s_.state_at[a]);
      }
      s_.setup.aggregates[a].combine(c.call.from, c.call.to, n);
    }
}

template <class S>
LAB_STEP(merge) void Table<S>::MergeHeld(Scratch& c, const Held& t, size_t partition, bool all, int skip) {
  if (!t.Count()) return;
  const u32 first = t.Unit() * 2;
  size_t n = 0;
  if (all) {
    for (u32 at = first; at != t.next; at += t.Unit()) {
      c.offsets[n++] = at;
      if (n == kBatch) MergeGroups(c, t, n, skip), n = 0;
    }
    return MergeGroups(c, t, n, skip);
  }
  // the directory is in the order of the hash, so a partition is a range of it; at its borders stand some groups of the neighbours
  const auto border = [&](size_t p) { return p >= kParts ? t.cap : PlaceOf(static_cast<u32>(p << (32 - kPartBits)), t.cap); };
  const u64 end = border(partition + 1);
  const auto flush = [&] {
    for (size_t i = 0; i < n; ++i) __builtin_prefetch(RowOf(t.rows, c.offsets[i]));
    size_t mine = 0;
    for (size_t i = 0; i < n; ++i) {
      const u32 at = c.offsets[i];
      c.offsets[mine] = at;
      mine += HashOf(Get<M>(RowOf(t.rows, at)), s_.draw.k) >> (32 - kPartBits) == partition;
    }
    MergeGroups(c, t, mine, skip);
    n = 0;
  };
  for (u64 place = border(partition); place < t.cap + kTail; ++place) {
    const u32 at = t.dir[place];
    if (at == 0 && place >= end) break;
    c.offsets[n] = at;
    n += at >= first;
    if (n == kBatch) flush();
  }
  flush();
}

// Fills the map from the spread rows. False: too many rows share their place with another one, the table is better.
template <class S>
bool Table<S>::MostlyAlone(Scratch& c, size_t partition, size_t rows, int skip) {
  if (alone_hint_.load(std::memory_order_relaxed) == 2 || rows == 0) return false;
  const size_t most = s_.setup.l2_bytes / 2 * 4;  // places, two bits each, in half of L2
  Map& map = c.map;
  map.places = (std::min(rows * 16, std::max(most, rows * 8)) + 63) / 64 * 64;
  const size_t bytes = map.Words() * 8;
  if (map.bytes < bytes) {
    Give(s_, reinterpret_cast<char*>(map.at), map.bytes, 64);
    map.bytes = bytes + bytes / 8;
    map.at = reinterpret_cast<u64*>(Take(s_, map.bytes, 64));
  }
  std::memset(map.at, 0, bytes);
  for (auto& p : parts_)
    for (Spread& r : p->spread) r.Each(partition, false, [&](const char* cell, size_t n) { See(map, skip, s_.draw.k, reinterpret_cast<const M*>(cell), n); });
  size_t once = 0, twice = 0;
  for (size_t i = 0; i < map.Words(); i += 2) once += static_cast<size_t>(__builtin_popcountll(map.at[i])), twice += static_cast<size_t>(__builtin_popcountll(map.at[i + 1]));
  const bool alone = (once - twice) * 2 >= rows;
  alone_hint_.store(alone ? 1 : 2, std::memory_order_relaxed);
  return alone;
}

template <class S>
void Table<S>::Merge(size_t partition) {
  if (one_table_) return;
  Scratch* c = of_[partition] = TakeScratch();
  const bool all = partitions_ == 1;
  const int skip = all ? 0 : kPartBits;
  size_t spread = 0, held = 0;
  for (auto& p : parts_) {
    for (Spread& r : p->spread) spread += r.RowsOf(partition);
    held += all ? p->table.Count() : p->table.Count() / kParts + 1;
  }
  c->by_map = MostlyAlone(*c, partition, spread, skip);
  // as many groups as the partitions before this one had, or what fits a quarter of L2
  const u64 hint = groups_hint_.load(std::memory_order_relaxed);
  const u64 groups = (hint ? hint + hint / 8 : std::min<u64>(held + (c->by_map ? spread / 4 : spread), s_.setup.l2_bytes / 4 / s_.size)) + kBatch;
  if (!c->table.dir || c->table.Limit() < groups || c->table.cap > groups * 16) {
    FreeHeld(s_, c->table);
    MakeHeld<S>(s_, c->table, groups * 4, groups);
  } else {
    Empty<S>(s_, c->table);
  }
  c->far = c->table.DirBytes() + c->table.bytes > s_.setup.l2_bytes;
  c->rest = c->out = 0;
  c->few_new = false;
  for (auto& p : parts_) MergeHeld(*c, p->table, partition, all, skip);
  if (!c->by_map) {
    for (size_t kind = 0; kind < 2; ++kind)
      for (auto& p : parts_) {
        const Spread& r = p->spread[kind];
        r.Each(partition, S::kText, [&](const char* cell, size_t n) { MergeBlock(*c, skip, BlockOf(r, cell, kind), n); });
      }
    MergeRest(*c, skip);
    const u64 count = c->table.Count();
    u64 seen = groups_hint_.load(std::memory_order_relaxed);
    while (seen < count && !groups_hint_.compare_exchange_weak(seen, count, std::memory_order_relaxed)) {}
  }
}

// Rows that are alone go out as they are, the others into the table
template <class S>
LAB_STEP(read) void Table<S>::ReadAlone(Scratch& c, const Spread& r, size_t kind, size_t partition, int skip, Sink& sink) {
  const std::byte* const* states[kMostColumns];
  for (size_t a = 0; a < s_.input_of.size(); ++a) {
    if constexpr (S::kFunctions) states[a] = c.pointers[a].data();
    else states[a] = c.pointers[s_.input_of[a] >= 0 ? static_cast<size_t>(s_.input_of[a]) + 1 : kind ? 0 : kMostSums + 1].data();
  }
  if constexpr (S::kFunctions) {
    if (c.single.empty()) c.single.resize(kEmit * s_.size + 8), c.single_columns.resize(s_.inputs * kEmit);
  }
  char* single = S::kFunctions ? reinterpret_cast<char*>((reinterpret_cast<uintptr_t>(c.single.data()) + 7) & ~uintptr_t{7}) : nullptr;
  const auto flush = [&] {
    if constexpr (S::kFunctions) {
      if (kind == 0)
        for (size_t a = 0; a < s_.setup.aggregates.size(); ++a) {
          for (size_t i = 0; i < c.out; ++i) {
            c.call.to[i] = reinterpret_cast<std::byte*>(single + i * s_.size + s_.state_at[a]);
            c.pointers[a][i] = c.call.to[i];
            s_.setup.aggregates[a].init(c.call.to[i]);
          }
          s_.setup.aggregates[a].update({s_.input_of[a] < 0 ? nullptr : c.single_columns.data() + static_cast<size_t>(s_.input_of[a]) * kEmit, nullptr}, c.call.to, c.out);
        }
    }
    Out(c, c.out, states, sink);
    c.out = 0;
  };
  c.rest_kind = kind;
  c.rest_from = 0;
  r.Each(partition, false, [&](const char* cell, size_t n) {
    const Block b = BlockOf(r, cell, kind);
    size_t alone = 0, others = 0;
    Part(c.map, skip, s_.draw.k, b.m, n, c.alone, alone, c.others, others);
    if (c.rest + others > kBatch) MergeRest(c, skip);
    Later(c, b, c.others, others);
    if (c.out + alone > kEmit) flush();
    const size_t to = c.out;
    for (size_t j = 0; j < alone; ++j) c.out_m[to + j] = b.m[c.alone[j]];
    if constexpr (S::kHasW) for (size_t j = 0; j < alone; ++j) c.OutW()[to + j] = b.w[c.alone[j]];
    if constexpr (S::kText) for (size_t j = 0; j < alone; ++j) c.out_text[to + j] = b.text[c.alone[j]];
    if constexpr (S::kCounts) if (b.times) for (size_t j = 0; j < alone; ++j) c.states[0][to + j][0] = b.times[c.alone[j]];
    if constexpr (S::kFunctions) {
      if (kind) {
        for (size_t a = 0; a < s_.setup.aggregates.size(); ++a) {
          const char* from = r.CellOf(cell, r.columns[a]);
          for (size_t j = 0; j < alone; ++j) c.pointers[a][to + j] = reinterpret_cast<const std::byte*>(from + c.alone[j] * r.columns[a].width);
        }
      } else {
        for (size_t k = 0; k < s_.inputs; ++k) for (size_t j = 0; j < alone; ++j) c.single_columns[k * kEmit + to + j] = b.columns[k][c.alone[j]];
      }
    }
    for (size_t k = 0; k < S::kN; ++k)
      for (size_t j = 0; j < alone; ++j) c.states[k + 1][to + j][0] = b.columns[k][c.alone[j]], c.states[k + 1][to + j][1] = 1;
    c.out = to + alone;
  });
  if (c.out) flush();
  MergeRest(c, skip);
}

template <class S>
void Table<S>::Read(size_t partition, Sink& sink) {
  Scratch* c;
  if (one_table_) {
    c = TakeScratch();
    for (auto& p : parts_) EmitHeld(*c, p->table, sink);
  } else {
    c = std::exchange(of_[partition], nullptr);
    if (c->by_map) {
      const int skip = partitions_ == 1 ? 0 : kPartBits;
      for (size_t kind = 0; kind < 2; ++kind)
        for (auto& p : parts_) if (p->spread[kind].RowsOf(partition)) ReadAlone(*c, p->spread[kind], kind, partition, skip, sink);
    }
    EmitHeld(*c, c->table, sink);
  }
  GiveScratch(c);
}

// The groups of a table, one after the other as they stand
template <class S>
LAB_STEP(read) void Table<S>::EmitHeld(Scratch& c, const Held& t, Sink& sink) {
  const size_t size = SizeOf<S>(t);
  const std::byte* const* states[kMostColumns];
  for (size_t a = 0; a < s_.input_of.size(); ++a) states[a] = c.pointers[S::kFunctions ? a : static_cast<size_t>(s_.input_of[a] + 1)].data();
  for (size_t from = 0, count = t.Count(); from < count; from += kEmit) {
    const size_t n = std::min(kEmit, count - from);
    const char* row = t.rows + (from + 2) * size;
    for (size_t i = 0; i < n; ++i) c.out_m[i] = Get<M>(row + i * size);
    if constexpr (S::kHasW) for (size_t i = 0; i < n; ++i) c.OutW()[i] = Get<W>(row + i * size + S::kW);
    if constexpr (S::kText) for (size_t i = 0; i < n; ++i) c.out_text[i] = Get<Text>(row + i * size + S::kT);
    if constexpr (S::kCounts) for (size_t i = 0; i < n; ++i) c.states[0][i][0] = Get<i64>(row + i * size + S::kC);
    for (size_t k = 0; k < S::kN; ++k)
      for (size_t i = 0; i < n; ++i) c.states[k + 1][i][0] = Get<i64>(row + i * size + S::kS + 8 * k), c.states[k + 1][i][1] = 1;
    if constexpr (S::kFunctions)
      for (size_t a = 0; a < s_.setup.aggregates.size(); ++a)
        for (size_t i = 0; i < n; ++i) c.pointers[a][i] = reinterpret_cast<const std::byte*>(row + i * size + s_.state_at[a]);
    Out(c, n, states, sink);
  }
}

template <class S>
void Table<S>::Out(Scratch& c, size_t n, const std::byte* const* const* states, Sink& sink) {
  Unpack(c, n);
  sink.Take({n, c.keys, std::span(states, s_.setup.aggregates.size())});
}

template <class S>
LAB_STEP(read) void Table<S>::Unpack(Scratch& c, size_t n) {
  c.keys.clear();
  const Draw& x = s_.draw;
  u64 *first = c.values[6], *second = c.values[7];
  if constexpr (std::is_same_v<M, u32>) {
    c.keys.push_back({s_.setup.keys[0], c.out_m, nullptr});
    return;
  } else if constexpr (S::kText) {
    if constexpr (kBytesOf<W> == 8) for (size_t i = 0; i < n; ++i) first[i] = c.OutW()[i];
    if constexpr (kBytesOf<W> == 16) for (size_t i = 0; i < n; ++i) first[i] = static_cast<u64>(c.OutW()[i]), second[i] = static_cast<u64>(c.OutW()[i] >> 64);
  } else if constexpr (S::kHasW) {
    for (size_t i = 0; i < n; ++i) first[i] = c.out_m[i] * x.back ^ c.OutW()[i] * x.k2, second[i] = c.OutW()[i];
  } else {
    for (size_t i = 0; i < n; ++i) first[i] = c.out_m[i] * x.back;
  }
  const u64* word[2] = {first, second};
  for (size_t k = 0; k < s_.words.fields.size(); ++k) {
    const Words::Field f = s_.words.fields[k];
    const u64* valid = nullptr;
    if (!f.bytes) {
      if (s_.setup.keys_have_nulls) {
        std::memset(c.valid[k], 0, sizeof(c.valid[k]));
        for (size_t i = 0; i < n; ++i) c.valid[k][i / 64] |= u64{c.out_text[S::kText ? i : 0].size != kNullText} << (i % 64);
        valid = c.valid[k];
      }
      c.keys.push_back({KeyType::kText, c.out_text, valid});
      continue;
    }
    const void* values = word[f.word];
    if (f.bytes == 4) {
      u32* to = reinterpret_cast<u32*>(c.values[k]);
      for (size_t i = 0; i < n; ++i) to[i] = static_cast<u32>(word[f.word][i] >> f.shift);
      values = to;
    }
    if (s_.words.nulls) {
      const u64* flags = word[s_.words.null_word];
      const size_t bit = s_.words.null_shift + k;
      std::memset(c.valid[k], 0, sizeof(c.valid[k]));
      for (size_t i = 0; i < n; ++i) c.valid[k][i / 64] |= (~flags[i] >> bit & 1) << (i % 64);
      valid = c.valid[k];
    }
    c.keys.push_back({s_.setup.keys[k], values, valid});
  }
}

// ---------------------------------------------------------------- which table a statement gets

struct Choice {
  bool functions = false;     // every aggregate through its functions, as any aggregate of the engine would be
};

template <class M, class W, bool kText>
std::unique_ptr<GroupBy> MakeFor(const Setup& setup, const Choice& choice) {
  size_t sums = 0;
  bool other = choice.functions && !setup.aggregates.empty();
  for (const Aggregate& a : setup.aggregates) {
    if (a.kind == AggregateKind::kSum) ++sums;
    else if (a.kind != AggregateKind::kCountRows) other = true;
  }
  if (other || (sums != 0 && sums != 2 && sums != 5)) return std::make_unique<Table<Shape<M, W, kText, StateShape::kFunctions>>>(setup);
  if (setup.aggregates.empty()) return std::make_unique<Table<Shape<M, W, kText, StateShape::kNone>>>(setup);
  if (sums == 0) return std::make_unique<Table<Shape<M, W, kText, StateShape::kCount>>>(setup);
  if (sums == 2) return std::make_unique<Table<Shape<M, W, kText, StateShape::kSums, 2>>>(setup);
  return std::make_unique<Table<Shape<M, W, kText, StateShape::kSums, 5>>>(setup);
}

inline std::unique_ptr<GroupBy> Make(const Setup& setup, const Choice& choice) {
  const Words words(setup.keys, setup.keys_have_nulls);
  if (words.texts > 1 || words.bits > 128) {
    std::fprintf(stderr, "fresh: more than one text or more than 16 bytes of numbers are not in this version\n");
    std::exit(1);
  }
  if (words.texts) {
    if (words.bits == 0) return MakeFor<u64, None, true>(setup, choice);
    if (words.bits <= 64) return MakeFor<u64, u64, true>(setup, choice);
    return MakeFor<u64, u128, true>(setup, choice);
  }
  if (setup.keys.size() == 1 && words.bits == 32) return MakeFor<u32, None, false>(setup, choice);
  if (words.bits <= 64) return MakeFor<u64, None, false>(setup, choice);
  if (words.bits <= 96) return MakeFor<u64, u32, false>(setup, choice);
  return MakeFor<u64, u64, false>(setup, choice);
}

}  // namespace fresh
