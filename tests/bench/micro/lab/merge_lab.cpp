// lab.cpp: how should the merge of a GROUP BY be divided among all threads? A trial beside the engine, no product code.
// The rows lie as the engine leaves them after collecting: 64 partitions, in each of them a block of 256 KB or more of every collecting thread, rows of 8 to 64 bytes or with a text of 20 to 80 bytes elsewhere.
// Ways: today = one thread per partition, it counts and copies its rows into slices (texts: one large table); shared = ranges of rows and slices are tasks that any thread takes.
//   last = like today while more partitions are left than threads, then shared; entry: row | ptr | hptr (hash and pointer); pass: one (small blocks) | two (counted first); order: slices (a ready slice before the next range) | ranges (all ranges first)
// Tables: now = 8 bytes per slot, salt and pointer, the row is the group (the engine's way); own = hash and states in the slot (the designer's small table), not for texts
// Measured: from the start of the merge to the last group handed out. Every way has to find the same groups and the same sum.
#include <sys/mman.h>
#include <algorithm>
#include <atomic>
#include <barrier>
#include <bit>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>
using u8 = uint8_t; using u32 = uint32_t; using u64 = uint64_t;
#define INLINE [[gnu::always_inline]] inline
constexpr size_t kParts = 64, kBlock = 256 << 10, kRange = 65536, kBatch = 2048, kSmall = 256;

INLINE void Pause() {
#if defined(__x86_64__)
  __builtin_ia32_pause();
#else
  asm volatile("yield");
#endif
}
INLINE u64 Mix(u64 x) { x ^= x >> 32; x *= 0xe9846af9b1a615dull; x ^= x >> 32; x *= 0xe9846af9b1a615dull; x ^= x >> 28; return x; }
struct Text { u32 size; char head[4]; const char* data; };
// [keys][hash][states]; text: [Text][hash][count]
struct Layout { const char* name; u32 width, keys, states; bool text; u32 HashAt() const { return width - 8 - states * 8; } u32 StateAt() const { return width - states * 8; } };
constexpr Layout kLayouts[] = {{"8", 8, 0, 0, false}, {"16", 16, 0, 1, false}, {"24", 24, 1, 1, false}, {"32", 32, 2, 1, false}, {"48", 48, 2, 3, false}, {"64", 64, 3, 4, false}, {"text", 32, 0, 1, true}};

void* Map(size_t bytes) {
  void* p = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (p == MAP_FAILED) { perror("mmap"); exit(1); }
  return p;
}
struct Arena {  // a thread's memory, kept between runs, as the engine's pool keeps blocks
  u8 *begin, *at, *end;
  explicit Arena(size_t bytes) : begin(static_cast<u8*>(Map(bytes))), at(begin), end(begin + bytes) {}
  INLINE void* Take(size_t bytes) { u8* p = at; at += (bytes + 63) & ~size_t{63}; if (at > end) [[unlikely]] { fprintf(stderr, "arena is full\n"); exit(1); } return p; }
  void Reset() { at = begin; }
};
struct Piece { u8* rows; u32 count; };
struct Partition { std::vector<Piece> pieces; size_t rows = 0; };
struct Data { const Layout* layout; std::vector<Partition> parts; size_t rows = 0, groups = 0; };

int T = 16;
struct Pool {
  std::vector<std::jthread> threads; std::barrier<> start, stop; void (*job)(void*, int) = nullptr; void* arg = nullptr; bool quit = false;
  explicit Pool(int n) : start(n + 1), stop(n + 1) { for (int t = 0; t < n; ++t) threads.emplace_back([this, t] { for (;;) { start.arrive_and_wait(); if (quit) return; job(arg, t); stop.arrive_and_wait(); } }); }
  ~Pool() { quit = true; start.arrive_and_wait(); }
  template <class F> double Run(F&& f) {
    job = [](void* a, int t) { (*static_cast<std::remove_reference_t<F>*>(a))(t); }; arg = &f;
    const auto a = std::chrono::steady_clock::now(); start.arrive_and_wait(); stop.arrive_and_wait();
    return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - a).count();
  }
};

// every thread collects its share: rows whose key comes `dup` times on average all over the data
Data Collect(Pool& pool, const Layout& l, size_t n, double dup) {
  Data d{&l, std::vector<Partition>(kParts), n, 0}; const size_t keys = std::max<size_t>(1, size_t(double(n) / dup));
  std::vector<std::vector<std::vector<Piece>>> mine(T, std::vector<std::vector<Piece>>(kParts));
  pool.Run([&](int t) {
    const size_t a = n * t / T, b = n * (t + 1) / T, per = kBlock / l.width; u8* at[kParts] = {}; u32 left[kParts] = {}; char *heap[kParts] = {}, *heap_end[kParts] = {};
    for (size_t i = a; i < b; ++i) {
      const u64 key = dup <= 1 ? i : Mix(i * 2 + 1) % keys, h = Mix(key + 0x9e3779b97f4a7c15ull); const size_t p = h >> 58;
      if (!left[p]) { at[p] = static_cast<u8*>(Map(kBlock)); left[p] = u32(per); mine[t][p].push_back({at[p], 0}); }
      u8* r = at[p]; u64* w = reinterpret_cast<u64*>(r);
      if (l.text) {
        const u32 size = 20 + u32(Mix(key) % 61);
        if (heap[p] + size > heap_end[p]) { heap[p] = static_cast<char*>(Map(kBlock)); heap_end[p] = heap[p] + kBlock; }
        for (u32 j = 0; j < size; j += 8) { const u64 x = Mix(key * 31 + j); memcpy(heap[p] + j, &x, std::min<u32>(8, size - j)); }
        Text x{size, {}, heap[p]}; memcpy(x.head, heap[p], 4); memcpy(r, &x, 16); heap[p] += size;
      } else for (u32 k = 0; k < l.keys; ++k) w[k] = key + k;
      memcpy(r + l.HashAt(), &h, 8); for (u32 s = 0; s < l.states; ++s) w[l.StateAt() / 8 + s] = 1;
      at[p] += l.width; --left[p]; ++mine[t][p].back().count;
    }
  });
  for (size_t p = 0; p < kParts; ++p) for (int t = 0; t < T; ++t) for (auto& x : mine[t][p]) d.parts[p].pieces.push_back(x), d.parts[p].rows += x.count;
  return d;
}
void Restore(Pool& pool, Data& d) {  // the merge of the engine changes the states of the rows that become groups
  const Layout& l = *d.layout; if (!l.states) return; std::atomic<size_t> next{0};
  pool.Run([&](int) { for (size_t p; (p = next++) < kParts;) for (auto& x : d.parts[p].pieces) for (u32 i = 0; i < x.count; ++i) { u64* s = reinterpret_cast<u64*>(x.rows + size_t(i) * l.width + l.StateAt()); for (u32 k = 0; k < l.states; ++k) s[k] = 1; } });
}

// ---- what comes out of a slice: batches of row pointers and hashes, as agreed with the designer
enum class Entry { Row, Ptr, HPtr };
struct Batch { u32 count; const u8* const* rows; const u64* hashes; };
struct Out { u64 groups = 0, sum = 0; u64 keys[kBatch], values[kBatch]; u32 n = 0; INLINE void Add(u64 k, u64 v) { keys[n] = k; values[n] = v; if (++n == kBatch) Flush(); } void Flush() { u64 a = 0, b = 0; for (u32 i = 0; i < n; ++i) a += values[i], b ^= keys[i]; sum += a; groups += n; n = 0; asm volatile("" : : "r"(b)); } };

// the engine's table: salt and pointer, a row in its place is the group
template <bool kText> struct TableNow {
  std::vector<u64> slots; size_t mask = 0; std::vector<u8*> groups;
  void Start(size_t rows) { size_t c = std::bit_ceil(std::max<size_t>(1024, rows + rows / 2)); if (slots.size() < c) slots.resize(c); std::fill_n(slots.data(), c, 0); mask = c - 1; groups.clear(); if (groups.capacity() < rows) groups.reserve(rows); }
  INLINE static bool Same(const Layout& l, const u8* a, const u8* b) {
    if constexpr (kText) { Text x, y; memcpy(&x, a, 16); memcpy(&y, b, 16); return x.size == y.size && !memcmp(x.head, y.head, 4) && !memcmp(x.data, y.data, x.size); }
    else { for (u32 k = 0; k < l.keys; ++k) if (reinterpret_cast<const u64*>(a)[k] != reinterpret_cast<const u64*>(b)[k]) return false; return true; }
  }
  void Add(const Layout& l, const Batch& b) {
    for (u32 i = 0; i < b.count; ++i) {
      if (i + 16 < b.count) __builtin_prefetch(slots.data() + (b.hashes[i + 16] & mask));
      const u64 h = b.hashes[i], salt = (h >> 40 & 0xffff) << 48; u8* row = const_cast<u8*>(b.rows[i]);
      for (size_t at = h & mask;; at = (at + 1) & mask) {
        const u64 s = slots[at];
        if (!s) { slots[at] = salt | reinterpret_cast<u64>(row); groups.push_back(row); break; }
        if ((s & 0xffffull << 48) == salt) {
          u8* g = reinterpret_cast<u8*>(s & 0xffffffffffffull); u64 gh; memcpy(&gh, g + l.HashAt(), 8);
          if (gh == h && Same(l, row, g)) { u64* x = reinterpret_cast<u64*>(g + l.StateAt()); const u64* y = reinterpret_cast<const u64*>(row + l.StateAt()); for (u32 k = 0; k < l.states; ++k) x[k] += y[k]; break; }
        }
      }
    }
  }
  void Finish(const Layout& l, Out& o) {
    for (size_t i = 0; i < groups.size(); ++i) { if (i + 16 < groups.size()) __builtin_prefetch(groups[i + 16]); const u8* g = groups[i]; u64 k, v = 1; memcpy(&k, g, 8); if (l.states) memcpy(&v, g + l.StateAt(), 8); o.Add(k, v); }
  }
};
// the designer's: hash and states side by side, no pointers
struct TableOwn {
  std::vector<u64> slots; size_t mask = 0; u32 unit = 1;
  void Start(const Layout& l, size_t rows) { unit = std::bit_ceil(1 + l.states); size_t c = std::bit_ceil(std::max<size_t>(1024, rows + rows / 2)); if (slots.size() < c * unit) slots.resize(c * unit); std::fill_n(slots.data(), c * unit, 0); mask = c - 1; }
  INLINE void Add(const Layout& l, const Batch& b) {
    for (u32 i = 0; i < b.count; ++i) {
      if (i + 16 < b.count) __builtin_prefetch(slots.data() + (b.hashes[i + 16] & mask) * unit);
      const u64 h = b.hashes[i];
      for (size_t at = h & mask;; at = (at + 1) & mask) {
        u64* s = slots.data() + at * unit;
        if (!s[0]) { s[0] = h; if (l.states) memcpy(s + 1, b.rows[i] + l.StateAt(), l.states * 8); break; }
        if (s[0] == h) { const u64* y = reinterpret_cast<const u64*>(b.rows[i] + l.StateAt()); for (u32 k = 0; k < l.states; ++k) s[1 + k] += y[k]; break; }
      }
    }
  }
  void Finish(const Layout& l, Out& o) { for (size_t at = 0; at <= mask; ++at) if (const u64* s = slots.data() + at * unit; s[0]) o.Add(s[0], l.states ? s[1] : 1); }
};
struct Worker { Arena arena; TableNow<false> now; TableNow<true> text; TableOwn own; Out out; const u8* rows[kBatch]; u64 hashes[kBatch]; explicit Worker(size_t bytes) : arena(bytes) {} };

struct Small { Small* next; u32 count; u32 pad; u8 data[]; };
struct Way { bool shared, one_pass, slices_first, own; Entry entry; bool last = false; };  // last: one thread per partition as today while more partitions are left than threads, the last ones are shared
struct Range { u32 part; u32 first, last; /* pieces */ u32 rows; Small** first_of = nullptr; u8* all = nullptr; u32* ends = nullptr; };

template <Entry E, u32 W> INLINE void Put(u8* to, const u8* row, u64 h) {
  if constexpr (E == Entry::Row) memcpy(to, row, W); else if constexpr (E == Entry::Ptr) memcpy(to, &row, 8); else { memcpy(to, &h, 8); memcpy(to + 8, &row, 8); }
}
template <Entry E, u32 W> void Divide(const Layout& l, const Partition& p, Range& r, u32 bits, bool one_pass, Arena& a) {
  constexpr u32 U = E == Entry::Row ? W : E == Entry::Ptr ? 8 : 16; const u32 S = 1u << bits, shift = 58 - bits, last = S - 1, hash_at = l.HashAt();
  if (one_pass) {
    Small** first = r.first_of = static_cast<Small**>(a.Take(S * 8)); Small* open[256]; u8* at[256];
    const auto fresh = [&] { auto* b = static_cast<Small*>(a.Take(sizeof(Small) + kSmall * U)); b->next = nullptr; b->count = 0; return b; };
    for (u32 s = 0; s < S; ++s) first[s] = open[s] = fresh(), at[s] = open[s]->data;
    for (u32 x = r.first; x < r.last; ++x) for (const u8 *row = p.pieces[x].rows, *end = row + size_t(p.pieces[x].count) * W; row < end; row += W) {
      u64 h; memcpy(&h, row + hash_at, 8); const u32 s = u32(h >> shift) & last;
      if (at[s] == open[s]->data + kSmall * U) [[unlikely]] { open[s]->count = kSmall; Small* b = fresh(); open[s]->next = b; open[s] = b; at[s] = b->data; }
      Put<E, W>(at[s], row, h); at[s] += U;
    }
    for (u32 s = 0; s < S; ++s) open[s]->count = u32((at[s] - open[s]->data) / U);
  } else {
    u32* ends = r.ends = static_cast<u32*>(a.Take((S + 1) * 4)); u32 next[256] = {};
    for (u32 x = r.first; x < r.last; ++x) for (const u8 *row = p.pieces[x].rows, *end = row + size_t(p.pieces[x].count) * W; row < end; row += W) { u64 h; memcpy(&h, row + hash_at, 8); ++next[u32(h >> shift) & last]; }
    u32 sum = 0; for (u32 s = 0; s < S; ++s) { const u32 c = next[s]; next[s] = ends[s] = sum; sum += c; } ends[S] = sum;
    u8* all = r.all = static_cast<u8*>(a.Take(size_t(sum) * U));
    for (u32 x = r.first; x < r.last; ++x) for (const u8 *row = p.pieces[x].rows, *end = row + size_t(p.pieces[x].count) * W; row < end; row += W) { u64 h; memcpy(&h, row + hash_at, 8); Put<E, W>(all + size_t(next[u32(h >> shift) & last]++) * U, row, h); }
  }
}
template <Entry E, u32 W, class F> INLINE void Read(const Layout& l, const u8* from, u32 n, Worker& w, F&& take) {  // entries -> batches
  constexpr u32 U = E == Entry::Row ? W : E == Entry::Ptr ? 8 : 16; const u32 hash_at = l.HashAt();
  for (u32 b = 0; b < n; b += kBatch) {
    const u32 c = std::min<u32>(kBatch, n - b); const u8* e = from + size_t(b) * U;
    if constexpr (E == Entry::Row) for (u32 i = 0; i < c; ++i) { w.rows[i] = e + size_t(i) * W; memcpy(&w.hashes[i], w.rows[i] + hash_at, 8); }
    else if constexpr (E == Entry::HPtr) for (u32 i = 0; i < c; ++i) { memcpy(&w.hashes[i], e + i * 16, 8); memcpy(&w.rows[i], e + i * 16 + 8, 8); }
    else { memcpy(w.rows, e, c * 8); for (u32 i = 0; i < c; ++i) { if (i + 16 < c) __builtin_prefetch(w.rows[i + 16] + hash_at); memcpy(&w.hashes[i], w.rows[i] + hash_at, 8); } }
    take(Batch{c, w.rows, w.hashes});
  }
}
template <u32 W> struct Merge {
  Data& d; const Layout& l; Way way; std::vector<std::unique_ptr<Worker>>& workers; std::vector<Range> ranges; std::vector<u32> first_range, bits; size_t table_rows; u32 whole;
  Entry EntryOf(u32 p) const { return p < whole ? Entry::Row : way.entry; }
  Merge(Data& data, Way w, std::vector<std::unique_ptr<Worker>>& ws) : d(data), l(*data.layout), way(w), workers(ws) {
    table_rows = l.width == 8 ? 87381 : w.own ? (size_t(1) << 20) / (8 * std::bit_ceil(1 + l.states)) * 2 / 3 : 32768;
    whole = !w.shared ? u32(kParts) : w.last && T < int(kParts) ? u32(kParts) - u32(T) : 0;
    for (u32 p = 0; p < kParts; ++p) {
      first_range.push_back(u32(ranges.size())); auto& q = d.parts[p]; u32 b = 0; while ((q.rows >> b) > table_rows && b < 8) ++b; if (l.text && p < whole) b = 0; bits.push_back(b); Range r{p, 0, 0, 0};
      for (u32 x = 0; x < q.pieces.size(); ++x) { r.rows += q.pieces[x].count; r.last = x + 1; if (r.rows >= kRange && p >= whole) { ranges.push_back(r); r = {p, x + 1, x + 1, 0}; } }
      if (r.last > r.first) ranges.push_back(r);
    }
    first_range.push_back(u32(ranges.size()));
  }
  template <class Table, class... A> void Fill(Worker& w, Table& t, u32 p, u32 s, A&&... start) {
    const u32 a = first_range[p], z = first_range[p + 1]; size_t rows = 0;
    if (!bits[p]) rows = d.parts[p].rows; else for (u32 r = a; r < z; ++r) if (ranges[r].ends) rows += ranges[r].ends[s + 1] - ranges[r].ends[s]; else for (Small* b = ranges[r].first_of[s]; b; b = b->next) rows += b->count;
    t.Start(start..., rows); const auto take = [&](const Batch& b) { t.Add(l, b); };
    if (!bits[p]) for (auto& x : d.parts[p].pieces) Read<Entry::Row, W>(l, x.rows, x.count, w, take);
    else for (u32 r = a; r < z; ++r) {
      const auto each = [&]<Entry E> { constexpr u32 U = E == Entry::Row ? W : E == Entry::Ptr ? 8 : 16; if (auto& g = ranges[r]; g.ends) Read<E, W>(l, g.all + size_t(g.ends[s]) * U, g.ends[s + 1] - g.ends[s], w, take); else for (Small* b = g.first_of[s]; b; b = b->next) { if (b->next) __builtin_prefetch(b->next); Read<E, W>(l, b->data, b->count, w, take); } };
      if (EntryOf(p) == Entry::Row) each.template operator()<Entry::Row>(); else if (EntryOf(p) == Entry::Ptr) each.template operator()<Entry::Ptr>(); else each.template operator()<Entry::HPtr>();
    }
    t.Finish(l, w.out);
  }
  void MergeSlice(Worker& w, u32 p, u32 s) { if (l.text) Fill(w, w.text, p, s); else if (way.own) Fill(w, w.own, p, s, l); else Fill(w, w.now, p, s); }
  void DivideRange(Worker& w, Range& r) { auto& p = d.parts[r.part]; const u32 b = bits[r.part]; if (r.part < whole) Divide<Entry::Row, W>(l, p, r, b, false, w.arena); else if (way.entry == Entry::Row) Divide<Entry::Row, W>(l, p, r, b, way.one_pass, w.arena); else if (way.entry == Entry::Ptr) Divide<Entry::Ptr, W>(l, p, r, b, way.one_pass, w.arena); else Divide<Entry::HPtr, W>(l, p, r, b, way.one_pass, w.arena); }
  double Run(Pool& pool) {
    for (auto& w : workers) w->arena.Reset(), w->out = Out{};
    std::atomic<u32> next{0};
    const auto alone = [&](Worker& w) { for (u32 p; (p = next++) < whole;) { if (bits[p]) for (u32 r = first_range[p]; r < first_range[p + 1]; ++r) DivideRange(w, ranges[r]); for (u32 s = 0; s < (1u << bits[p]); ++s) MergeSlice(w, p, s); } };  // today: a thread per partition; texts aren't divided
    if (!way.shared) return pool.Run([&](int t) { Worker& w = *workers[t]; alone(w); w.out.Flush(); });
    std::atomic<u32> next_range{first_range[whole]}, ready_count{0}, done{0}; std::atomic<u32> left[kParts], next_slice[kParts], ready[kParts]; u32 total = 0;
    for (u32 p = 0; p < kParts; ++p) { left[p] = first_range[p + 1] - first_range[p], next_slice[p] = 0, ready[p] = ~0u; if (p >= whole) total += 1u << bits[p]; }
    const auto publish = [&](u32 p) { ready[ready_count.fetch_add(1)].store(p, std::memory_order_release); };
    for (u32 p = whole; p < kParts; ++p) if (!bits[p]) publish(p);
    return pool.Run([&](int t) {
      Worker& w = *workers[t]; u32 head = 0; alone(w);
      const auto slice = [&] {
        while (head < ready_count.load(std::memory_order_relaxed)) { u32 p; while ((p = ready[head].load(std::memory_order_acquire)) == ~0u) Pause(); if (next_slice[p].load(std::memory_order_relaxed) < (1u << bits[p])) if (const u32 s = next_slice[p]++; s < (1u << bits[p])) { MergeSlice(w, p, s); ++done; return true; } ++head; }
        return false;
      };
      const auto range = [&] { for (;;) { if (next_range.load(std::memory_order_relaxed) >= ranges.size()) return false; const u32 r = next_range++; if (r >= ranges.size()) return false; auto& x = ranges[r]; if (!bits[x.part]) { --left[x.part]; continue; } DivideRange(w, x); if (--left[x.part] == 0) publish(x.part); return true; } };
      while (done.load(std::memory_order_relaxed) < total) { if (way.slices_first ? slice() || range() : range() || slice()) continue; if (ready_count == kParts - whole && head == kParts - whole) break; Pause(); }
      w.out.Flush();
    });
  }
};
template <class F> void ByWidth(const Layout& l, F&& f) { switch (l.width) { case 8: f.template operator()<8>(); break; case 16: f.template operator()<16>(); break; case 24: f.template operator()<24>(); break; case 32: f.template operator()<32>(); break; case 48: f.template operator()<48>(); break; case 64: f.template operator()<64>(); break; } }

int MergeLabMain(int argc, char** argv) {  // lab <threads> <million rows> <rows per key> <runs> [layouts, e.g. 24,text]
  T = atoi(argv[1]); const size_t n = size_t(atof(argv[2]) * 1e6); const double dup = atof(argv[3]); const int runs = atoi(argv[4]); const std::string only = argc > 5 ? std::string(",") + argv[5] + "," : "";
  Pool pool(T); std::vector<std::unique_ptr<Worker>> workers; for (int t = 0; t < T; ++t) workers.push_back(std::make_unique<Worker>(size_t(8) << 30));
  const char* const entries[] = {"row", "ptr", "hptr"};
  for (const Layout& l : kLayouts) {
    if (!only.empty() && only.find("," + std::string(l.name) + ",") == std::string::npos) continue;
    Data d = Collect(pool, l, n, dup); std::vector<std::pair<std::string, Way>> ways;
    for (int own = 0; own < (l.text ? 1 : 2); ++own) {
      if (l.width == 8 && !own) continue;  // bare hashes have a set of their own
      const std::string table = own ? "own" : "now"; ways.push_back({"today        " + table, {false, false, true, bool(own), Entry::Row}});
      for (Entry e : {Entry::Row, Entry::Ptr, Entry::HPtr}) {
        if (l.width <= 16 && e != Entry::Row) continue;
        for (int one : {1, 0}) for (int first : {1, 0}) { if (!one && !first) continue; ways.push_back({std::string("shared ") + entries[int(e)] + (one ? " one " : " two ") + (first ? "slices " : "ranges ") + table, {true, bool(one), bool(first), bool(own), e}}); if (one && first && T < int(kParts)) ways.push_back({std::string("last   ") + entries[int(e)] + " one slices " + table, {true, true, true, bool(own), e, true}}); }
      }
    }
    std::map<std::string, std::vector<double>> times; u64 groups = 0, sum = 0;
    for (int r = 0; r < runs + 1; ++r) for (size_t k = 0; k < ways.size(); ++k) {
      auto& [name, way] = ways[r % 2 ? ways.size() - 1 - k : k]; double ms = 0;
      ByWidth(l, [&]<u32 W> { Merge<W> m(d, way, workers); ms = m.Run(pool); }); u64 g = 0, s = 0; for (auto& w : workers) g += w->out.groups, s += w->out.sum;
      if (!groups) groups = g, sum = s; if (g != groups || (l.states && s != n) || (l.states && sum != n)) { printf("WRONG %s %s: %lu groups, sum %lu, expected %lu, %zu\n", l.name, name.c_str(), g, s, groups, n); return 1; }
      if (!way.own && l.states) Restore(pool, d); if (r) times[name].push_back(ms);
    }
    double base[2] = {};
    for (auto& [name, way] : ways) { auto& v = times[name]; std::sort(v.begin(), v.end()); const double m = v[v.size() / 2]; if (!way.shared) base[way.own] = m; printf("%3d threads, rows of %-4s %5.1fM, %5.1fM groups | %-28s %7.2f ms (%.2f..%.2f) %+5.0f%%\n", T, l.name, n / 1e6, groups / 1e6, name.c_str(), m, v.front(), v.back(), (m / base[way.own] - 1) * 100); }
    fflush(stdout);
    for (auto& p : d.parts) for (auto& x : p.pieces) munmap(x.rows, kBlock);
  }
  return 0;
}
