#pragma clang diagnostic ignored "-Weverything"
// grid: the search for the slot of a row, every form of it in one program. One table that stays at one fill level: after each chunk of 2,048 rows its new keys are taken out again, outside of the clock.
// grid [--slots 14,17,19] [--fill 5,25,39,50,60] [--known 0,50,90,100] [--runs 1,10] [--forms a,b] [--rows n] [--rounds n] [--kind mix|own|moved|free|taken]
// A line per cell and form: slots(log2) fill known run form ns cycles instructions branch-misses blocked-loads (per row; the counters only on x86 with rdpmc)
#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <random>
#include <string>
#include <vector>
#if defined(__x86_64__)
#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <x86intrin.h>
#endif
#include "bench_module.hpp"

namespace {
using u64 = uint64_t; using u32 = uint32_t; using u8 = uint8_t;
#define INLINE __attribute__((always_inline)) inline
static constexpr u64 kPointer = 0x0000FFFFFFFFFFFFull; static constexpr size_t kChunk = 2048, kAhead = 64;
template<size_t N> using Vec = u64 __attribute__((vector_size(N * 8), aligned(8), may_alias));
template<size_t N> INLINE Vec<N> LoadSlots(const u64* at) { Vec<N> v; memcpy(&v, at, sizeof(v)); return v; }
template<size_t N> using Bools = bool __attribute__((ext_vector_type(N)));
template<size_t N, typename V> INLINE u32 MoveMask(const V& v) { const auto b = __builtin_bit_cast(u8, __builtin_convertvector(v, Bools<N>)); return N < 8 ? b & ((1u << N) - 1) : b; }
struct Found { size_t empty = 0, compare = 0, done = 0; };  // done: so many rows of `compare` have their pointer already
static u64 ptr[kChunk];
static INLINE u64 NextLine(u64 line, u64 hash, u64 mask) { return (line + ((hash >> 59 | 1) * 8)) & mask; }
// the first slot that is free or has the salt, after `seen` slots of the own line in the order of the line
template<bool FREE_ONLY = false>
static INLINE u64 FindLine(const u64* e, u64 mask, u64 hash, u64 salt, u64 slot, u32 seen) {
  const u32 home = hash % 8;
  for (u64 line = slot - slot % 8;; line = NextLine(line, hash, mask), seen = 0) {
    const auto s = LoadSlots<8>(e + line); const u32 f = FREE_ONLY ? MoveMask<8>(s == 0) : MoveMask<8>((s == 0) | ((s | kPointer) == salt));
    const u32 from = (((f | f << 8) >> home) & 255) >> seen << seen;
    if (from) [[likely]] return line + (home + std::countr_zero(from)) % 8;
  }
}
// the same by halves: the half with the own slot, from that on, then the other one
static INLINE u64 FindHalf(const u64* e, u64 mask, u64 hash, u64 salt, u64 slot, u32 seen) {
  const u32 home = hash % 4; u64 half = slot - slot % 4; bool second = false;
  for (;;) {
    const auto s = LoadSlots<4>(e + half); const u32 f = MoveMask<4>((s == 0) | ((s | kPointer) == salt)); const u32 from = (((f | f << 4) >> home) & 15) >> seen << seen;
    if (from) [[likely]] return half + (home + std::countr_zero(from)) % 4;
    seen = 0; half = second ? NextLine(half, hash, mask) ^ 4 : half ^ 4; second = !second;
  }
}
// slot by slot in the order of the line
static INLINE u64 FindStep(const u64* e, u64 mask, u64 hash, u64 salt, u64 slot) {
  for (;;) { const u64 o = (slot + 1) % 8, line = slot - slot % 8; slot = o + (o == hash % 8 ? NextLine(line, hash, mask) : line); const u64 x = e[slot]; if (x == 0 || (x | kPointer) == salt) return slot; }
}
// the form of the pull request since 2027-01-01: the next slot after `slot` that is free or has the salt
static INLINE u64 NextSlot(const u64* e, u64 mask, u64 hash, u64 slot) {
  const u64 lines = hash >> 59 | 1, salt = hash | kPointer, home = hash % 8; u64 passed = (slot - home) % 8 + 1;
  for (u64 line = slot - slot % 8;; line = (line + lines * 8) & mask) {
    const auto s = LoadSlots<8>(e + line); const u8 f = MoveMask<8>((s == 0) | ((s | kPointer) == salt)); const u32 from = std::rotr(f, int(home)) >> passed << passed;
    if (from) [[likely]] return line + (home + std::countr_zero(from)) % 8;
    passed = 0;
  }
}
struct Hashes { const u32* sel; const u64* data; INLINE u64 operator[](size_t i) const { return data[sel ? sel[i] : i]; } };
static const u32* volatile kNoSelection = nullptr;
enum Mask { BITS, BYTES, TOPS_BITS, TOPS_BYTES, HIGH, ODD };
// the first set lane on the way around from `start`, without the first `skipped` ones; 8 when there is none. A bit per lane on x86, a byte elsewhere
template<typename V> static INLINE size_t FirstLane(const V& holds, size_t start, size_t skipped) {
#if defined(__x86_64__)
  const u32 rest = std::rotr(__builtin_bit_cast(u8, __builtin_convertvector(holds, Bools<8>)), int(start)) >> skipped; return rest != 0 ? (start + skipped + std::countr_zero(rest)) % 8 : 8;
#else
  using Bytes8 = u8 __attribute__((vector_size(8))); const u64 rest = std::rotr(__builtin_bit_cast(u64, __builtin_convertvector(holds, Bytes8)), int(8 * start)) >> 4 * skipped >> 4 * skipped; return rest != 0 ? (start + skipped + std::countr_zero(rest) / 8) % 8 : 8;
#endif
}
template<Mask MASK>
static INLINE u64 NextSlotBy(const u64* e, u64 mask, u64 hash, u64 slot) {
  if constexpr (MASK == BITS) return NextSlot(e, mask, hash, slot);
  if constexpr (MASK == HIGH || MASK == ODD) {
    using Halves = u32 __attribute__((vector_size(64))); using High = u32 __attribute__((vector_size(32))); using Words = uint16_t __attribute__((vector_size(32)));
    const u64 step = (hash >> 59 | 1) * 8, home = hash % 8; u64 passed = (slot - home) % 8 + 1;
    for (u64 line = slot - slot % 8;; line = (line + step) & mask) {
      Halves all; memcpy(&all, e + line, 64); const High h = __builtin_shufflevector(all, all, 1, 3, 5, 7, 9, 11, 13, 15); size_t first;
      if constexpr (MASK == HIGH) first = FirstLane((h == 0) | ((h | 0xFFFFu) == (u32(hash >> 32) | 0xFFFFu)), home, passed);
      else { const auto w = __builtin_bit_cast(Words, h); const auto t = __builtin_shufflevector(w, w, 1, 3, 5, 7, 9, 11, 13, 15); first = FirstLane((t == 0) | (t == uint16_t(hash >> 48)), home, passed); }
      if (first < 8) [[likely]] return line + first;
      passed = 0;
    }
  }
  const u64 lines = hash >> 59 | 1, salt = hash | kPointer, home = hash % 8; u64 passed = (slot - home) % 8 + 1, keep = ~u64{0xFF} << (passed - 1) * 8; const uint16_t top = hash >> 48;
  using Bytes8 = u8 __attribute__((vector_size(8))); using Tops32 = uint16_t __attribute__((vector_size(64)));
  for (u64 line = slot - slot % 8;; line = (line + lines * 8) & mask) {
    u64 from;
    const auto bits = [&](const auto& lanes) __attribute__((always_inline)) { return u64(u32(std::rotr(__builtin_bit_cast(u8, __builtin_convertvector(lanes, Bools<8>)), int(home))) >> passed << passed); };
    const auto bytes = [&](const auto& lanes) __attribute__((always_inline)) { return std::rotr(__builtin_bit_cast(u64, __builtin_convertvector(lanes, Bytes8)), int(home * 8)) & keep; };
    if constexpr (MASK == BYTES) { const auto s = LoadSlots<8>(e + line); from = bytes((s == 0) | ((s | kPointer) == salt)); }
    else { Tops32 s; memcpy(&s, e + line, 64); const auto t = __builtin_shufflevector(s, s, 3, 7, 11, 15, 19, 23, 27, 31); if constexpr (MASK == TOPS_BITS) from = bits((t == 0) | (t == top)); else from = bytes((t == 0) | (t == top)); }
    if (from) [[likely]] return line + (home + std::countr_zero(from) / (MASK == BYTES || MASK == TOPS_BYTES ? 8 : 1)) % 8;
    passed = 0; keep = ~u64{0};
  }
}
template<bool FLAT, bool BEFORE, Mask MASK = BITS>
__attribute__((noinline)) static Found FindNext(u64* e, u64 mask, const u64* hh, size_t n, u64* off, u32* empty, u32* compare) {
  const Hashes sel{kNoSelection, hh}; const auto h = [&](size_t i) __attribute__((always_inline)) { if constexpr (FLAT) return hh[i]; else return sel[i]; };
  Found found; const size_t fetched = n > kAhead ? n - kAhead : 0;
  const auto visit = [&](size_t i) __attribute__((always_inline)) {
    const u64 hash = h(i), salt = hash | kPointer; u64 slot = hash & mask, x = e[slot];
    if (x != 0 && (x | kPointer) != salt) { slot = BEFORE && i != 0 && hash == h(i - 1) ? off[i - 1] : NextSlotBy<MASK>(e, mask, hash, slot); x = e[slot]; }
    off[i] = slot; if (x != 0) { compare[found.compare++] = i; return; } e[slot] = salt; empty[found.empty++] = i;
  };
  size_t i = 0; for (; i < fetched; ++i) { __builtin_prefetch(e + (h(i + kAhead) & mask), 0, 3); visit(i); } for (; i < n; ++i) visit(i);
  return found;
}
// two loops: the first one sorts without a jump, a row whose own slot has its salt is done; the second one looks at the line of the others. `empty` holds the others meanwhile.
// OWN: the second loop looks at the own slot alone first. BEFORE: it takes the slot of the row before (of the others) when the hashes agree
template<bool OWN, bool BEFORE, bool FLAT = true>
__attribute__((noinline)) static Found FindTwo(u64* e, u64 mask, const u64* hh, size_t n, u64* off, u32* empty, u32* compare) {
  const Hashes sel{kNoSelection, hh}; const auto h = [&](size_t i) __attribute__((always_inline)) { if constexpr (FLAT) return hh[i]; else return sel[i]; };
  Found found; size_t others = 0; const size_t fetched = n > kAhead ? n - kAhead : 0;
  const auto sort = [&](size_t i) __attribute__((always_inline)) { const u64 hash = h(i), slot = hash & mask; off[i] = slot; const bool known = (e[slot] | kPointer) == (hash | kPointer); empty[i - found.compare] = i; compare[found.compare] = i; found.compare += known; };
  size_t i = 0; for (; i < fetched; ++i) { __builtin_prefetch(e + (h(i + kAhead) & mask), 0, 3); sort(i); } for (; i < n; ++i) sort(i);
  others = n - found.compare; u64 last_hash = 0, last_slot = 0;
  for (size_t j = 0; j < others; ++j) {
    const u32 row = empty[j]; const u64 hash = h(row), salt = hash | kPointer; u64 slot;
    if (BEFORE && hash == last_hash && j != 0) slot = last_slot;
    else { slot = off[row]; if (OWN) { const u64 own = e[slot]; if (own != 0 && (own | kPointer) != salt) slot = FindLine(e, mask, hash, salt, slot, 0); } else slot = FindLine(e, mask, hash, salt, slot, 0); off[row] = slot; }
    if (BEFORE) { off[row] = slot; last_hash = hash; last_slot = slot; }
    u64& x = e[slot]; if (x != 0) { compare[found.compare++] = row; continue; } x = salt; empty[found.empty++] = row;
  }
  return found;
}
// two loops: the first one looks at every row's own slot and has no jump at all: its group is there, it is free and the row takes it, or another key has it. Those rows wait for the second loop, which looks at the line
// BEFORE: the second loop takes the slot of the row before (of those) when the hashes agree
template<bool BEFORE, bool FLAT = false>
__attribute__((noinline)) static Found FindOwn(u64* e, u64 mask, const u64* hh, size_t n, u64* off, u32* empty, u32* compare) {
  const Hashes sel{kNoSelection, hh}; const auto h = [&](size_t i) __attribute__((always_inline)) { if constexpr (FLAT) return hh[i]; else return sel[i]; };
  static u32 wait[kChunk]; Found found; size_t others = 0; const size_t fetched = n > kAhead ? n - kAhead : 0; u64 nowhere;
  const auto own = [&](size_t i) __attribute__((always_inline)) {
    const u64 hash = h(i), slot = hash & mask, salt = hash | kPointer, x = e[slot]; const bool free = x == 0, known = (x | kPointer) == salt;
    off[i] = slot; *(__builtin_unpredictable(free) ? e + slot : &nowhere) = salt; compare[found.compare] = i; found.compare += known; empty[found.empty] = i; found.empty += free; wait[others] = i; others += !(known | free);
  };
  size_t i = 0; for (; i < fetched; ++i) { __builtin_prefetch(e + (h(i + kAhead) & mask), 0, 3); own(i); } for (; i < n; ++i) own(i);
  asm volatile("" : : "m"(nowhere));
  for (size_t j = 0; j < others; ++j) {
    const u32 row = wait[j]; const u64 hash = h(row), salt = hash | kPointer;
    const u64 slot = BEFORE && row != 0 && hash == h(row - 1) ? off[row - 1] : FindLine(e, mask, hash, salt, off[row], 0); off[row] = slot;
    u64& x = e[slot]; if (x != 0) { compare[found.compare++] = row; continue; } x = salt; empty[found.empty++] = row;
  }
  return found;
}
// the same idea, written for the engine: hashes through a selection, the salt of a free slot is no match, one store of the slot per row.
// A: the loop without a jump that takes out the rows whose group is in their own slot. B, for the others: 0 own slot, row before, line; 1 row before, line; 2 own slot, line; 3 line; 4 take the free ones without a jump, then row before and line for the rest
// WHEN: 0 always sort, 1 only when `mostly` says that most rows have found their group so far; otherwise the others are all rows and B fetches ahead
static bool mostly = true;
template<int B, int WHEN>
__attribute__((noinline)) static Found FindSorted(u64* e, u64 mask, const u64* hh, size_t n, u64* off, u32* empty, u32* compare) {
  static u32 rest[kChunk], wait[kChunk]; const Hashes h{kNoSelection, hh}; Found found; size_t others = 0; const size_t fetched = n > kAhead ? n - kAhead : 0; const bool sort = WHEN == 0 || mostly;
  if (sort) {
    const auto a = [&](size_t i) __attribute__((always_inline)) { const u64 hash = h[i], slot = hash & mask, x = e[slot]; const bool known = (x != 0) & ((x | kPointer) == (hash | kPointer)); off[i] = slot; compare[found.compare] = i; found.compare += known; rest[others] = i; others += !known; };
    size_t i = 0; for (; i < fetched; ++i) { __builtin_prefetch(e + (h[i + kAhead] & mask), 0, 3); a(i); } for (; i < n; ++i) a(i);
  }
  const auto line = [&](u32 row, u64 hash, u64 salt, u64 slot) __attribute__((always_inline)) { return (B == 0 || B == 1 || B == 4) && row != 0 && hash == h[row - 1] ? off[row - 1] : FindLine(e, mask, hash, salt, slot, 0); };
  const auto note = [&](u32 row, u64 slot, u64 x, u64 salt) __attribute__((always_inline)) { off[row] = slot; if (x != 0) { compare[found.compare++] = row; return; } e[slot] = salt; empty[found.empty++] = row; };
  const auto b = [&](u32 row) __attribute__((always_inline)) {
    const u64 hash = h[row], salt = hash | kPointer; u64 slot = hash & mask;
    if (B == 0 || B == 2) { u64 x = e[slot]; if (x != 0 && (x | kPointer) != salt) { slot = line(row, hash, salt, slot); x = e[slot]; } note(row, slot, x, salt); }
    else { slot = line(row, hash, salt, slot); note(row, slot, e[slot], salt); }
  };
  if (!sort) { size_t i = 0; for (; i < fetched; ++i) { __builtin_prefetch(e + (h[i + kAhead] & mask), 0, 3); b(i); } for (; i < n; ++i) b(i); return found; }
  if constexpr (B == 4) {
    size_t left = 0; u64 nowhere;
    for (size_t j = 0; j < others; ++j) { const u32 row = rest[j]; const u64 hash = h[row], salt = hash | kPointer, slot = hash & mask, x = e[slot]; const bool free = x == 0, known = (x | kPointer) == salt; *(__builtin_unpredictable(free) ? e + slot : &nowhere) = salt; compare[found.compare] = row; found.compare += known & !free; empty[found.empty] = row; found.empty += free; wait[left] = row; left += !(known | free); }
    asm volatile("" : : "m"(nowhere)); for (size_t j = 0; j < left; ++j) b(wait[j]);
  } else for (size_t j = 0; j < others; ++j) b(rest[j]);
  return found;
}
// S: the sorting loop with an exact comparison that costs one xor, `(entry ^ salt) < pointer mask`, and with the pointer of every row noted at once. B and WHEN as above, flat or not decided once per chunk
template<int B, int WHEN>
__attribute__((noinline)) static Found FindS(u64* e, u64 mask, const u64* hh, size_t n, u64* off, u32* empty, u32* compare) {
  static u32 rest[kChunk]; const Hashes sel{kNoSelection, hh}; Found found; const size_t fetched = n > kAhead ? n - kAhead : 0;
  const auto b = [&](u32 row, const auto& h) __attribute__((always_inline)) {
    const u64 hash = h(row), salt = hash | kPointer; u64 slot = hash & mask, x;
    const auto line = [&]() __attribute__((always_inline)) { return row != 0 && hash == h(row - 1) ? off[row - 1] : FindLine(e, mask, hash, salt, slot, 0); };
    if (B == 0) { x = e[slot]; if (x != 0 && (x | kPointer) != salt) { slot = line(); x = e[slot]; } } else { slot = line(); x = e[slot]; }
    off[row] = slot; if (x != 0) { compare[found.compare++] = row; return; } e[slot] = salt; empty[found.empty++] = row;
  };
  const auto run = [&](const auto& h) __attribute__((always_inline)) {
    if (WHEN == 1 && !mostly) { size_t i = 0; for (; i < fetched; ++i) { __builtin_prefetch(e + (h(i + kAhead) & mask), 0, 3); b(i, h); } for (; i < n; ++i) b(i, h); return; }
    size_t known = 0; const auto a = [&](size_t i) __attribute__((always_inline)) { const u64 hash = h(i), slot = hash & mask, x = e[slot]; off[i] = slot; ptr[i] = x & kPointer; rest[i - known] = i; compare[known] = i; known += (x ^ (hash | kPointer)) < kPointer; };
    size_t i = 0; for (; i < fetched; ++i) { __builtin_prefetch(e + (h(i + kAhead) & mask), 0, 3); a(i); } for (; i < n; ++i) a(i);
    found.compare = found.done = known; for (size_t j = 0; j < n - known; ++j) b(rest[j], h);
  };
  if (sel.sel) run([&](size_t i) __attribute__((always_inline)) { return sel[i]; }); else run([&](size_t i) __attribute__((always_inline)) { return hh[i]; });
  return found;
}
// T: the sorting loop makes three lists without a jump: the own slot has the salt, is free, or belongs to another key. Then the free ones are taken (one jump, nearly always the same way), then the line for the rest
// BEFORE: a row of the third list takes the slot of the row before when the hashes agree. ORDER: new rows come out in the order of the chunk
template<bool BEFORE, bool ORDER>
__attribute__((noinline)) static Found FindT(u64* e, u64 mask, const u64* hh, size_t n, u64* off, u32* empty, u32* compare) {
  static u32 free[kChunk], taken[kChunk]; const Hashes sel{kNoSelection, hh}; Found found; const size_t fetched = n > kAhead ? n - kAhead : 0; u64 fresh[kChunk / 64] = {};
  const auto claim = [&](u32 row, u64 slot, u64 salt) __attribute__((always_inline)) { e[slot] = salt; if (ORDER) { fresh[row / 64] |= 1ull << row % 64; ++found.empty; } else empty[found.empty++] = row; };
  const auto run = [&](const auto& h) __attribute__((always_inline)) {
    size_t known = 0, frees = 0;
    const auto a = [&](size_t i) __attribute__((always_inline)) { const u64 hash = h(i), slot = hash & mask, x = e[slot]; off[i] = slot; ptr[i] = x & kPointer; compare[known] = i; free[frees] = i; taken[i - known - frees] = i; known += (x ^ (hash | kPointer)) < kPointer; frees += x == 0; };
    size_t i = 0; for (; i < fetched; ++i) { __builtin_prefetch(e + (h(i + kAhead) & mask), 0, 3); a(i); } for (; i < n; ++i) a(i);
    size_t others = n - known - frees; found.compare = found.done = known;
    for (size_t j = 0; j < frees; ++j) { const u32 row = free[j]; const u64 slot = off[row], salt = h(row) | kPointer, x = e[slot]; if (x == 0) [[likely]] claim(row, slot, salt); else if ((x ^ salt) < kPointer) compare[found.compare++] = row; else taken[others++] = row; }
    for (size_t j = 0; j < others; ++j) { const u32 row = taken[j]; const u64 hash = h(row), salt = hash | kPointer; const u64 slot = BEFORE && row != 0 && hash == h(row - 1) ? off[row - 1] : FindLine(e, mask, hash, salt, off[row], 0); off[row] = slot; if (e[slot] != 0) compare[found.compare++] = row; else claim(row, slot, salt); }
    if (ORDER && found.empty) { size_t at = 0; for (size_t w = 0; w * 64 < n; ++w) for (u64 bits = fresh[w]; bits; bits &= bits - 1) empty[at++] = w * 64 + std::countr_zero(bits); }
  };
  if (sel.sel) run([&](size_t i) __attribute__((always_inline)) { return sel[i]; }); else run([&](size_t i) __attribute__((always_inline)) { return hh[i]; });
  return found;
}
static INLINE u64 FindFour(const u64* e, u64 salt, u64 slot) {
  for (;; slot += 4) { const auto s = LoadSlots<4>(e + slot); const u32 f = MoveMask<4>((s == 0) | ((s | kPointer) == salt)); if (f) [[likely]] return slot + std::countr_zero(f); }
}
enum How { LINE, HALF, STEP, FOUR };
// OWN: look at the own slot alone first. BEFORE 0: never ask the row before, 1: when the own slot is taken, 2: first of all
template<bool OWN, int BEFORE, How HOW, bool FETCH = true>
__attribute__((noinline)) static Found Find(u64* e, u64 mask, const u64* h, size_t n, u64* off, u32* empty, u32* compare) {
  Found found; const size_t fetched = FETCH && n > kAhead ? n - kAhead : 0;
  const auto visit = [&](size_t i) __attribute__((always_inline)) {
    const u64 hash = h[i], salt = hash | kPointer; u64 slot = hash & mask, x;
    if (BEFORE == 2 && i != 0 && hash == h[i - 1]) { slot = off[i - 1]; x = e[slot]; }
    else if (OWN) { x = e[slot]; if (x != 0 && (x | kPointer) != salt) { if (BEFORE == 1 && i != 0 && hash == h[i - 1]) slot = off[i - 1]; else slot = HOW == LINE ? FindLine(e, mask, hash, salt, slot, 0) : HOW == HALF ? FindHalf(e, mask, hash, salt, slot, 0) : HOW == FOUR ? FindFour(e, salt, slot) : FindStep(e, mask, hash, salt, slot); x = e[slot]; } }
    else { slot = HOW == LINE ? FindLine(e, mask, hash, salt, slot, 0) : HOW == FOUR ? FindFour(e, salt, slot) : FindHalf(e, mask, hash, salt, slot, 0); x = e[slot]; }
    off[i] = slot; if (x != 0) { compare[found.compare++] = i; return; } e[slot] = salt; empty[found.empty++] = i;
  };
  size_t i = 0; for (; i < fetched; ++i) { __builtin_prefetch(e + (h[i + kAhead] & mask), 0, 3); visit(i); } for (; i < n; ++i) visit(i);
  return found;
}
// main before #5766: a loop that warms the first slots, then slot by slot with a step by the salt
__attribute__((noinline)) static Found FindMain(u64* e, u64 mask, const u64* h, size_t n, u64* off, u32* empty, u32* compare) {
  static u64 salts[kChunk]; size_t occupied = 0; for (size_t i = 0; i < n; ++i) { off[i] = h[i] & mask; occupied += e[off[i]] != 0; salts[i] = h[i] | kPointer; }
  Found f; for (size_t i = 0; i < n; ++i) { const u64 salt = salts[i]; auto& slot = off[i]; for (size_t c = 0; c <= mask; ++c) { auto& x = e[slot]; if (x == 0) { x = salt; empty[f.empty++] = i; break; } if ((x | kPointer) == salt) [[likely]] { compare[f.compare++] = i; break; } slot = (slot + (salt >> 59 | 1)) & mask; } }
  if (occupied > f.empty + f.compare) abort(); return f;
}
// the least: every row is known and in its own slot, nothing else is asked
__attribute__((noinline)) static Found FindLeast(u64* e, u64 mask, const u64* h, size_t n, u64* off, u32*, u32* compare) {
  Found f; size_t i = 0; const size_t fetched = n > kAhead ? n - kAhead : 0; const auto visit = [&](size_t i) __attribute__((always_inline)) { const u64 slot = h[i] & mask; off[i] = slot; compare[f.compare] = i; f.compare += (e[slot] | kPointer) == (h[i] | kPointer); };
  for (; i < fetched; ++i) { __builtin_prefetch(e + (h[i + kAhead] & mask), 0, 3); visit(i); } for (; i < n; ++i) visit(i); return f;
}
using Fn = Found (*)(u64*, u64, const u64*, size_t, u64*, u32*, u32*); enum Order { BY_SALT, BY_LINE, BY_HALF, BY_ONE };
struct Form { const char* name; Fn fn; Order order; };
static const Form kForms[] = {{"main", FindMain, BY_SALT}, {"step", Find<true, 0, STEP>, BY_LINE}, {"step-before", Find<true, 1, STEP>, BY_LINE}, {"line", Find<false, 0, LINE>, BY_LINE}, {"own-line", Find<true, 0, LINE>, BY_LINE}, {"own-before-line", Find<true, 1, LINE>, BY_LINE}, {"before-line", Find<false, 2, LINE>, BY_LINE}, {"before-own-line", Find<true, 2, LINE>, BY_LINE},
  {"half", Find<false, 0, HALF>, BY_HALF}, {"own-half", Find<true, 0, HALF>, BY_HALF}, {"own-before-half", Find<true, 1, HALF>, BY_HALF}, {"before-half", Find<false, 2, HALF>, BY_HALF}, {"next", FindNext<false, true>, BY_LINE}, {"now", FindNext<true, true>, BY_LINE}, {"now-alone", FindNext<true, false>, BY_LINE}, {"now-bytes", FindNext<true, true, BYTES>, BY_LINE}, {"now-tops-bits", FindNext<true, true, TOPS_BITS>, BY_LINE}, {"now-tops-bytes", FindNext<true, true, TOPS_BYTES>, BY_LINE}, {"now-high", FindNext<true, true, HIGH>, BY_LINE}, {"now-odd", FindNext<true, true, ODD>, BY_LINE}, {"sort-line", FindTwo<false, true>, BY_LINE}, {"sort-line-alone", FindTwo<false, false>, BY_LINE}, {"sort-own-line", FindTwo<true, true>, BY_LINE}, {"sort-line-values", FindTwo<false, true, false>, BY_LINE}, {"loops", FindOwn<true>, BY_LINE}, {"loops-alone", FindOwn<false>, BY_LINE}, {"loops-flat", FindOwn<true, true>, BY_LINE}, {"A+own-before-line", FindSorted<0, 0>, BY_LINE}, {"A+before-line", FindSorted<1, 0>, BY_LINE}, {"A+own-line", FindSorted<2, 0>, BY_LINE}, {"A+line", FindSorted<3, 0>, BY_LINE}, {"A+take+line", FindSorted<4, 0>, BY_LINE}, {"A?own-before-line", FindSorted<0, 1>, BY_LINE}, {"A?before-line", FindSorted<1, 1>, BY_LINE}, {"S+own-before-line", FindS<0, 0>, BY_LINE}, {"S+before-line", FindS<1, 0>, BY_LINE}, {"S?own-before-line", FindS<0, 1>, BY_LINE}, {"T", FindT<true, false>, BY_LINE}, {"T-ordered", FindT<true, true>, BY_LINE}, {"T-alone", FindT<false, true>, BY_LINE}, {"four", Find<false, 0, FOUR>, BY_ONE}, {"own-four", Find<true, 0, FOUR>, BY_ONE}, {"own-before-four", Find<true, 1, FOUR>, BY_ONE}, {"own-before-line-nofetch", Find<true, 1, LINE, false>, BY_LINE}, {"least", FindLeast, BY_LINE}};
#if defined(__x86_64__)
struct Counters { int fd[4]; perf_event_mmap_page* page[4]; bool on = false;
  void Open() { const u64 raw = getenv("BLOCKED") ? strtoull(getenv("BLOCKED"), nullptr, 16) : 0x0224; const std::pair<u32, u64> ev[4] = {{PERF_TYPE_HARDWARE, PERF_COUNT_HW_CPU_CYCLES}, {PERF_TYPE_HARDWARE, PERF_COUNT_HW_INSTRUCTIONS}, {PERF_TYPE_HARDWARE, PERF_COUNT_HW_BRANCH_MISSES}, {PERF_TYPE_RAW, raw}};
    for (int i = 0; i < 4; ++i) { perf_event_attr a{}; a.size = sizeof(a); a.type = ev[i].first; a.config = ev[i].second; a.exclude_kernel = 1; a.exclude_hv = 1; fd[i] = syscall(SYS_perf_event_open, &a, 0, -1, i ? fd[0] : -1, 0); if (fd[i] < 0) return; page[i] = (perf_event_mmap_page*)mmap(nullptr, 4096, PROT_READ, MAP_SHARED, fd[i], 0); if (page[i] == MAP_FAILED) return; } on = page[0]->cap_user_rdpmc; }
  INLINE void Read(u64* out) const { for (int i = 0; i < 4; ++i) { const auto* p = page[i]; u32 seq; u64 v; do { seq = p->lock; asm volatile("" ::: "memory"); const u32 idx = p->index; v = p->offset; if (idx) { const int shift = 64 - p->pmc_width; v += (int64_t)(_rdpmc(idx - 1) << shift) >> shift; } asm volatile("" ::: "memory"); } while (p->lock != seq); out[i] = v; } } };
static INLINE u64 Ticks() { _mm_lfence(); return __rdtsc(); }
#else
struct Counters { bool on = false; void Open() {} void Read(u64*) const {} };
static INLINE u64 Ticks() { u64 t; asm volatile("isb; mrs %0, cntvct_el0" : "=r"(t)); return t; }
#endif
static double NsPerTick() { timespec a, b; clock_gettime(CLOCK_MONOTONIC, &a); const u64 t = Ticks(); do clock_gettime(CLOCK_MONOTONIC, &b); while ((b.tv_sec - a.tv_sec) * 1e9 + b.tv_nsec - a.tv_nsec < 2e7); const u64 u = Ticks(); return ((b.tv_sec - a.tv_sec) * 1e9 + b.tv_nsec - a.tv_nsec) / double(u - t); }
static std::vector<double> List(const char* s) { std::vector<double> v; for (const char* p = s; *p;) { char* q; v.push_back(strtod(p, &q)); p = *q ? q + 1 : q; } return v; }
// a group moves into the table, in the order of slots that its form looks for it
static void Place(u64* e, u64 mask, u64 x, Order order) {
  u64 at = x & mask;
  if (order == BY_ONE) while (e[at]) ++at;
  else if (order == BY_SALT) while (e[at]) at = (at + (x >> 59 | 1)) & mask;
  else if (e[at] && order == BY_LINE) at = FindLine<true>(e, mask, x, x | kPointer, at, 0);
  else if (e[at]) { u64 half = at - at % 4; bool second = false; for (;;) { u32 o = 0; for (; o < 4 && e[half + (x + o) % 4]; ++o); if (o < 4) { at = half + (x + o) % 4; break; } half = second ? NextLine(half, x, mask) ^ 4 : half ^ 4; second = !second; } }
  e[at] = (x & ~kPointer) | 1;
}
int GridMain(int argc, char** argv) {
  std::vector<double> S = {14, 17, 19}, F = {5, 25, 39, 50, 60}, K = {0, 50, 90, 100}, R = {1, 10}; std::string forms; size_t rows = 1 << 20, rounds = 5; std::string kind = "mix";
  for (int i = 1; i < argc; ++i) { const std::string a = argv[i]; const auto next = [&] { return argv[++i]; }; if (a == "--slots") S = List(next()); else if (a == "--fill") F = List(next()); else if (a == "--known") K = List(next()); else if (a == "--runs") R = List(next()); else if (a == "--forms") forms = std::string(",") + next() + ","; else if (a == "--rows") rows = atol(next()); else if (a == "--rounds") rounds = atol(next()); else if (a == "--kind") kind = next(); }
  Counters counters; counters.Open(); const double ns = NsPerTick(); printf("slots\tfill\tknown\trun\tform\tns\tcycles\tinstructions\tmisses\tblocked\n");
  std::mt19937_64 rng(42);
  for (double s : S) for (double f : F) {
    const u64 slots = u64{1} << int(s), mask = slots - 1; const size_t groups = slots * f / 100; u64* e = (u64*)aligned_alloc(1 << 21, std::max<size_t>((slots + 64) * 8, 1 << 21));
    std::vector<u64> keys(groups); for (auto& k : keys) k = rng() | 1ull << 48;
    for (double k : K) for (double r : R) {
      // the keys a cell looks up; with --moved only known keys that don't lie in their own slot
      std::vector<u64> h(rows); std::vector<u64> pick = keys;
      std::vector<u64> own, moved; memset(e, 0, (slots + 64) * 8);
      for (u64 x : keys) { u64 at = x & mask; if (e[at]) { at = FindLine<true>(e, mask, x, x | kPointer, at, 0); (at - at % 8 == (x & mask) - x % 8 ? moved : pick).push_back(x); } else own.push_back(x); e[at] = (x & ~kPointer) | 1; }
      pick = kind == "own" ? own : kind == "moved" ? moved : keys; if (pick.empty()) continue;
      const bool distinct = (kind == "taken" ? groups : slots - groups) > kChunk * 2;
      auto fresh = [&, chunk = std::vector<u64>()](size_t i) mutable { if (i % kChunk == 0) chunk.assign(slots / 64 + 1, 0); for (;;) { const u64 x = rng() | 1ull << 48, at = x & mask; if (kind == "free" || kind == "taken") { if ((e[at] != 0) != (kind == "taken") || (distinct && chunk[at / 64] >> at % 64 & 1)) continue; chunk[at / 64] |= 1ull << at % 64; } return x; } };
      for (size_t i = 0; i < rows;) { const u64 x = kind == "own" || kind == "moved" || (kind == "mix" && rng() % 1000 < k * 10) ? pick[rng() % pick.size()] : fresh(i); for (size_t j = 0; j < size_t(r) && i < rows; ++j) h[i++] = x; }
      const size_t chunks = rows / kChunk; std::vector<std::vector<std::array<u64, 5>>> best(std::size(kForms));
      for (size_t round = 0; round < rounds; ++round) for (size_t w = 0; w < std::size(kForms); ++w) {
        const size_t f = (w + round) % std::size(kForms); const auto& form = kForms[f]; if (!forms.empty() && forms.find("," + std::string(form.name) + ",") == std::string::npos) continue;
        memset(e, 0, (slots + 64) * 8); for (u64 x : keys) Place(e, mask, x, form.order);
        static u64 off[kChunk]; static u32 empty[kChunk], compare[kChunk]; u64 a[4] = {}, b[4] = {}; best[f].resize(chunks, {~u64{0}, ~u64{0}, 0, 0, 0}); size_t seen = 0, fresh_rows = 0; mostly = false;
        for (size_t c = 0; c < chunks; ++c) {
          const u64* hh = h.data() + c * kChunk; if (counters.on) counters.Read(a); const u64 t = Ticks();
          const Found n = form.fn(e, mask, hh, kChunk, off, empty, compare); for (size_t i = 0; i < n.empty; ++i) { auto& x = e[off[empty[i]]]; x &= ~kPointer | (i + 1); } for (size_t i = n.done; i < n.compare; ++i) ptr[compare[i]] = e[off[compare[i]]] & kPointer;
          asm volatile("" ::: "memory"); const u64 ticks = Ticks() - t; if (counters.on) counters.Read(b);
          if (round) { auto& m = best[f][c]; m[0] = std::min(m[0], ticks); if (counters.on && b[0] - a[0] < m[1]) m = {m[0], b[0] - a[0], b[1] - a[1], b[2] - a[2], b[3] - a[3]}; }
          for (size_t i = 0; i < n.empty; ++i) e[off[empty[i]]] = 0; seen += kChunk; fresh_rows += n.empty; mostly = 2 * fresh_rows < seen; } }
      for (size_t w = 0; w < std::size(kForms); ++w) if (!best[w].empty()) { double m[5] = {}; for (auto& c : best[w]) for (int x = 0; x < 5; ++x) m[x] += c[x]; const double d = double(chunks * kChunk); printf("%g\t%g\t%g\t%g\t%s\t%.3f\t%.2f\t%.2f\t%.3f\t%.3f\n", s, f, k, r, kForms[w].name, m[0] * ns / d, counters.on ? m[1] / d : 0, m[2] / d, m[3] / d, m[4] / d); } fflush(stdout);
    }
    free(e);
  }
  return 0;
}
[[maybe_unused]] const bool kGrid = sdb::bench::AddMain(SDB_BENCH_MODULE, &GridMain);
}  // namespace
