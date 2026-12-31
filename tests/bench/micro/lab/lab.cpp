// Workloads, the plain reference, counters and the main loop. Knows nothing about any table and nothing about the engine.
#include "lab.hpp"
#include "version.inc"

#include <fcntl.h>
#include <linux/perf_event.h>
#include <sched.h>
#include <signal.h>
#include <sys/file.h>
#include <sys/ioctl.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <barrier>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <numeric>
#include <string_view>
#include <thread>

namespace lab {
namespace {

// ---------------------------------------------------------------- numbers

constexpr uint64_t Mix(uint64_t x) {
  x = (x ^ x >> 30) * 0xbf58476d1ce4e5b9;
  x = (x ^ x >> 27) * 0x94d049bb133111eb;
  return x ^ x >> 31;
}
constexpr uint64_t Draw(uint64_t seed, uint64_t i) { return Mix(seed * 0xd1342543de82ef95 + i * 0x9e3779b97f4a7c15 + 1); }
constexpr uint64_t Below(uint64_t random, uint64_t n) { return static_cast<uint64_t>(static_cast<unsigned __int128>(random) * n >> 64); }
constexpr uint32_t Mix32(uint32_t x) { x *= 0x9e3779b1; x ^= x >> 15; x *= 0x85ebca77; return x ^ x >> 13; }
constexpr uint64_t Mix48(uint64_t x) {
  constexpr uint64_t kMask = (uint64_t{1} << 48) - 1;
  x = x * 0x9e3779b97f4a7c15 & kMask; x ^= x >> 23; x = x * 0xd1342543de82ef95 & kMask;
  return x ^ x >> 25;
}

size_t Status(const char* what) {
  FILE* f = fopen("/proc/self/status", "r"); char line[256]; size_t kb = 0; const size_t n = std::strlen(what);
  while (f && fgets(line, sizeof line, f)) if (!strncmp(line, what, n)) { kb = std::strtoull(line + n + 1, nullptr, 10); break; }
  if (f) fclose(f); return kb * 1024;
}
void ForgetPeak() { if (FILE* f = fopen("/proc/self/clear_refs", "w")) { fputs("5", f); fclose(f); } }

double Now() { return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

// data is made by several threads (LAB_GEN of them, 4 by default); f(begin, end) gets blocks of whole words of 64 rows
template<typename F> void Each(size_t n, const F& f) {
  static const size_t most = [] { const char* e = std::getenv("LAB_GEN"); return e ? std::max(1, std::atoi(e)) : 4; }();
  const size_t threads = std::min(most, n / 100000 + 1), step = (n / threads / 64 + 1) * 64; std::vector<std::thread> t;
  for (size_t b = 0; b < n; b += step) t.emplace_back([&f, b, e = std::min(n, b + step)] { f(b, e); });
  for (auto& x : t) x.join();
}

[[noreturn]] void Fail(const std::string& what) { std::fprintf(stderr, "lab: %s\n", what.c_str()); std::exit(1); }

// ---------------------------------------------------------------- the states: count 8 bytes, sum and min 16 (value, seen)

int64_t LoadInt(const std::byte* p) { int64_t v; std::memcpy(&v, p, 8); return v; }
void StoreInt(std::byte* p, int64_t v) { std::memcpy(p, &v, 8); }

void InitCount(std::byte* s) { StoreInt(s, 0); }
void UpdateCount(const Input&, std::byte* const states[], size_t rows) { for (size_t i = 0; i < rows; i++) StoreInt(states[i], LoadInt(states[i]) + 1); }
void CombineCount(const std::byte* const from[], std::byte* const to[], size_t n) { for (size_t i = 0; i < n; i++) StoreInt(to[i], LoadInt(to[i]) + LoadInt(from[i])); }
void InitSum(std::byte* s) { StoreInt(s, 0); StoreInt(s + 8, 0); }
void UpdateSum(const Input& in, std::byte* const states[], size_t rows) {
  if (!in.valid) { for (size_t i = 0; i < rows; i++) { StoreInt(states[i] + 8, 1); StoreInt(states[i], LoadInt(states[i]) + in.values[i]); } return; }
  for (size_t i = 0; i < rows; i++) if (in.valid[i / 64] >> (i % 64) & 1) { StoreInt(states[i] + 8, 1); StoreInt(states[i], LoadInt(states[i]) + in.values[i]); }
}
void CombineSum(const std::byte* const from[], std::byte* const to[], size_t n) {
  for (size_t i = 0; i < n; i++) if (LoadInt(from[i] + 8)) { StoreInt(to[i] + 8, 1); StoreInt(to[i], LoadInt(to[i]) + LoadInt(from[i])); }
}

std::vector<Aggregate> AggregatesOf(States states) {
  const Aggregate count{AggregateKind::kCountRows, 8, InitCount, UpdateCount, CombineCount}, sum{AggregateKind::kSum, 16, InitSum, UpdateSum, CombineSum};
  if (states == States::kNone) return {};
  if (states == States::kCount) return {count};
  return {count, sum, sum};
}

// ---------------------------------------------------------------- the data

struct Spec { std::string keys, groups; States states; size_t rows; };
std::string NameOf(const Spec& s) { return s.keys + "/" + s.groups + "/" + (s.states == States::kNone ? "none" : s.states == States::kCount ? "count" : "sums"); }

size_t TextLength(uint64_t id) { return 10 + Below(Draw(77, id), 71); }
void WriteText(uint64_t id, char* to, size_t size) {
  constexpr uint64_t kSpace = 208827064576;  // 26^8
  uint64_t n = static_cast<uint64_t>(static_cast<unsigned __int128>(id) * 100000000003 % kSpace);
  for (size_t i = 0; i < 8; i++, n /= 26) to[i] = static_cast<char>('a' + n % 26);
  uint64_t r = Draw(78, id);
  for (size_t i = 8; i < size; i++) { to[i] = static_cast<char>('a' + (r & 15)); r = i % 16 == 15 ? Mix(r) : r >> 4; }
}
Text MakeText(const char* data, size_t size) {
  Text t; std::memset(&t, 0, sizeof t); t.size = static_cast<uint32_t>(size);
  if (size <= Text::kInline) { char all[12] = {}; std::memcpy(all, data, size); std::memcpy(t.head, all, 4); std::memcpy(t.rest, all + 4, 8); }
  else { std::memcpy(t.head, data, 4); t.data = data; }
  return t;
}

size_t GroupsOf(const std::string& g, size_t rows) {
  if (g == "1" || g == "3" || g == "10" || g == "30" || g == "100") return std::stoul(g);
  if (g == "1k" || g == "nulls") return 1000;
  if (g == "30k") return 30000;
  if (g == "10m") return 10000000;
  if (g == "300k") return 300000;  // with 60M rows: far more rows than groups, and more groups than fit into L2
  if (g == "all") return rows;
  return 1000000;  // 1m, skew, runs, chosen, adversary, and keys with a structure: seq 1 2 3, step of a million, high (only the upper half differs), cents (doubles 0.01 0.02)
}

Column NewColumn(KeyType type, size_t rows) { Column c{type, {}, {}}; c.bytes.resize(rows * c.Width() + 64); return c; }
template<typename T> T* Values(Column& c) { return reinterpret_cast<T*>(c.bytes.data()); }

Data Generate(const Spec& spec) {
  Data d; d.name = NameOf(spec); d.rows = spec.rows; const size_t n = spec.rows, groups = GroupsOf(spec.groups, n);
  d.ids.resize(n);
  const bool runs = spec.groups == "runs", all = spec.groups == "all", skew = spec.groups == "skew";
  Each(n, [&](size_t b, size_t e) { for (size_t i = b; i < e; i++) {
    const uint64_t r = Draw(1, runs ? i / 5 : i);
    d.ids[i] = static_cast<uint32_t>(all ? i : skew ? std::min<double>(groups - 1, std::exp(static_cast<double>(r >> 11) * 0x1p-53 * std::log(groups + 1.0)) - 1) : Below(r, groups));
  } });
  const auto texts = [&](auto of) {
    Column c = NewColumn(KeyType::kText, n); size_t size = 0;
    std::vector<size_t> at(n); for (size_t i = 0; i < n; i++) { at[i] = size; size += TextLength(of(d.ids[i])); }
    d.heap.resize(size);
    Each(n, [&](size_t b, size_t e) { for (size_t i = b; i < e; i++) { const uint64_t id = of(d.ids[i]); const size_t length = TextLength(id); char* to = d.heap.data() + at[i]; WriteText(id, to, length); Values<Text>(c)[i] = MakeText(to, length); } });
    d.keys.push_back(std::move(c));
  };
  if (spec.keys == "i64") {
    Column c = NewColumn(KeyType::kInt64, n); auto* v = Values<uint64_t>(c);
    enum { kPlain, kChosen, kAdversary, kSeq, kStep, kHigh, kCents } shape = spec.groups == "chosen" ? kChosen : spec.groups == "adversary" ? kAdversary : spec.groups == "seq" ? kSeq : spec.groups == "step" ? kStep : spec.groups == "high" ? kHigh : spec.groups == "cents" ? kCents : kPlain;
    Each(n, [&](size_t b, size_t e) { for (size_t i = b; i < e; i++) {
      const uint64_t id = d.ids[i];
      v[i] = shape == kChosen ? UnhashWord(Mix48(id + 1) << 16)
             : shape == kSeq ? id + 1 : shape == kStep ? 1700000000000000 + id * 1000000 : shape == kHigh ? id << 32 : shape == kCents ? std::bit_cast<uint64_t>(static_cast<double>(id + 1) / 100)
             : shape == kAdversary ? UnhashWord(uint64_t{0xabcd} << 48 | uint64_t{Mix32(static_cast<uint32_t>(id))} << 16 | 0x1234) : Mix(id + 1);
    } });
    if (spec.groups == "nulls") {
      c.valid.assign(n / 64 + 1, ~uint64_t{0});
      for (size_t i = 0; i < n; i++) if (Below(Draw(5, i), 10) == 0) { c.valid[i / 64] &= ~(uint64_t{1} << i % 64); v[i] = Draw(6, i); d.ids[i] = static_cast<uint32_t>(groups); }
    }
    d.keys.push_back(std::move(c));
  } else if (spec.keys == "i32") {
    Column c = NewColumn(KeyType::kInt32, n); Each(n, [&](size_t b, size_t e) { for (size_t i = b; i < e; i++) Values<uint32_t>(c)[i] = Mix32(d.ids[i]); }); d.keys.push_back(std::move(c));
  } else if (spec.keys == "i32i64") {
    Column a = NewColumn(KeyType::kInt32, n), b = NewColumn(KeyType::kInt64, n);
    Each(n, [&](size_t from, size_t e) { for (size_t i = from; i < e; i++) { Values<uint32_t>(a)[i] = d.ids[i] % 1000; Values<uint64_t>(b)[i] = Mix(d.ids[i] / 1000 + 1); } });
    d.keys.push_back(std::move(a)); d.keys.push_back(std::move(b));
  } else if (spec.keys == "text") {
    texts([](uint64_t id) { return id; });
  } else if (spec.keys == "i64text") {
    Column a = NewColumn(KeyType::kInt64, n); for (size_t i = 0; i < n; i++) Values<uint64_t>(a)[i] = Mix(d.ids[i] / 10 + 1); d.keys.push_back(std::move(a));
    texts([](uint64_t id) { return id % 10 + id / 10 % 50000 * 10; });
  } else {
    Fail("no such keys: " + spec.keys);
  }
  for (uint64_t k = 0; k < 2; k++) { auto& in = d.inputs.emplace_back(n); Each(n, [&](size_t b, size_t e) { for (size_t i = b; i < e; i++) in[i] = static_cast<int64_t>(Below(Draw(10 + k, i), 1000)); }); }
  return d;
}

// ---------------------------------------------------------------- columns of ClickBench: <dir>/<name>.i32, .i64, or .len (uint32 per row) and .txt

std::vector<char> ReadFile(const std::string& path, size_t most = SIZE_MAX) {
  const int fd = open(path.c_str(), O_RDONLY); if (fd < 0) return {};
  struct stat st; fstat(fd, &st); std::vector<char> b(std::min<size_t>(st.st_size, most)); size_t at = 0;
  while (at < b.size()) { const auto got = read(fd, b.data() + at, std::min<size_t>(b.size() - at, 1 << 30)); if (got <= 0) Fail("read " + path); at += got; }
  close(fd); return b;
}

Data LoadColumns(const std::string& dir, const std::string& names, States states, size_t rows) {
  Data d; Spec s{names, "real", states, rows}; d.name = NameOf(s); d.rows = rows; size_t at = 0;
  while (at < names.size()) {
    const size_t end = std::min(names.find('+', at), names.size()); const std::string name = names.substr(at, end - at), path = dir + "/" + name; at = end + 1;
    if (auto b = ReadFile(path + ".i64", rows * 8); !b.empty()) { b.resize(rows * 8 + 64); d.keys.push_back({KeyType::kInt64, std::move(b), {}}); continue; }
    if (auto b = ReadFile(path + ".i32", rows * 4); !b.empty()) { b.resize(rows * 4 + 64); d.keys.push_back({KeyType::kInt32, std::move(b), {}}); continue; }
    const auto len = ReadFile(path + ".len", rows * 4); if (len.empty()) Fail("no column " + path);
    const auto* l = reinterpret_cast<const uint32_t*>(len.data()); size_t size = 0; for (size_t i = 0; i < rows; i++) size += l[i];
    if (!d.heap.empty()) Fail("only one text column at a time");
    d.heap = ReadFile(path + ".txt", size); Column c = NewColumn(KeyType::kText, rows); const char* p = d.heap.data();
    for (size_t i = 0; i < rows; i++) { Values<Text>(c)[i] = MakeText(p, l[i]); p += l[i]; }
    d.keys.push_back(std::move(c));
  }
  for (uint64_t k = 0; k < 2; k++) { auto& in = d.inputs.emplace_back(rows); Each(rows, [&](size_t b, size_t e) { for (size_t i = b; i < e; i++) in[i] = static_cast<int64_t>(Below(Draw(10 + k, i), 1000)); }); }
  return d;
}

// the same rows in an order that says nothing about them; texts lie in memory in the new order too
void Shuffle(Data& d) {
  std::vector<uint32_t> from(d.rows); std::iota(from.begin(), from.end(), 0); for (size_t i = d.rows; i > 1; i--) std::swap(from[i - 1], from[Below(Draw(99, i), i)]);
  for (auto& c : d.keys) {
    Column to = NewColumn(c.type, d.rows);
    if (c.type == KeyType::kInt32) Each(d.rows, [&](size_t b, size_t e) { for (size_t i = b; i < e; i++) Values<uint32_t>(to)[i] = Values<uint32_t>(c)[from[i]]; });
    else if (c.type != KeyType::kText) Each(d.rows, [&](size_t b, size_t e) { for (size_t i = b; i < e; i++) Values<uint64_t>(to)[i] = Values<uint64_t>(c)[from[i]]; });
    else {
      std::vector<char> heap(d.heap.size()); size_t at = 0;
      for (size_t i = 0; i < d.rows; i++) { const Text& t = Values<Text>(c)[from[i]]; std::memcpy(heap.data() + at, t.Data(), t.size); Values<Text>(to)[i] = MakeText(heap.data() + at, t.size); at += t.size; }
      c = std::move(to); d.heap = std::move(heap); continue;
    }
    c = std::move(to);
  }
}

std::vector<KeyColumn> ColumnsAt(const Data& d, size_t row) {
  std::vector<KeyColumn> k; for (const auto& c : d.keys) k.push_back({c.type, c.At(row), c.valid.empty() ? nullptr : c.valid.data() + row / 64}); return k;
}

// ---------------------------------------------------------------- the reference

uint64_t BytesHash(uint64_t h, const char* p, size_t n) {
  for (; n >= 8; p += 8, n -= 8) { uint64_t w; std::memcpy(&w, p, 8); h = Mix(h ^ w) + 0x632be59bd9b4e019; }
  uint64_t w = 0; std::memcpy(&w, p, n); return Mix(h ^ w ^ uint64_t{n} << 56) + 0x632be59bd9b4e019;
}
uint64_t GroupHash(uint64_t key, const int64_t* values, size_t n) { for (size_t i = 0; i < n; i++) key = Mix(key ^ static_cast<uint64_t>(values[i])) + 0x9e6c63d0876a9a47; return Mix(key); }

// real columns don't come with ids: rows are sorted by the fingerprint of their key
void FindIds(Data& d) {
  if (!d.ids.empty()) return;
  std::vector<std::pair<uint64_t, uint32_t>> order(d.rows); const auto keys = ColumnsAt(d, 0);
  for (size_t i = 0; i < d.rows; i++) order[i] = {FingerprintOf(keys, i), static_cast<uint32_t>(i)};
  std::sort(order.begin(), order.end()); d.ids.resize(d.rows); uint32_t id = 0;
  for (size_t i = 0; i < d.rows; i++) { if (i && order[i].first != order[i - 1].first) id++; d.ids[order[i].second] = id; }
}

Expected Reference(Data& d, States states) {
  FindIds(d); const size_t most = *std::max_element(d.ids.begin(), d.ids.end()) + size_t{1};
  std::vector<std::array<int64_t, 3>> sums(most); std::vector<uint32_t> first(most);
  for (size_t i = 0; i < d.rows; i++) { auto& s = sums[d.ids[i]]; if (!s[0]++) first[d.ids[i]] = static_cast<uint32_t>(i); s[1] += d.inputs[0][i]; s[2] += d.inputs[1][i]; }
  Expected e; const auto keys = ColumnsAt(d, 0); std::vector<uint64_t> all;
  for (size_t id = 0; id < most; id++) if (sums[id][0]) {
    const uint64_t key = FingerprintOf(keys, first[id]); all.push_back(key); e.groups++;
    e.sum += GroupHash(key, sums[id].data(), states == States::kNone ? 0 : states == States::kCount ? 1 : 3);
  }
  std::sort(all.begin(), all.end()); if (std::adjacent_find(all.begin(), all.end()) != all.end()) Fail(d.name + ": two groups with one key, the generator is wrong");
  d.groups = e.groups; return e;
}

// ---------------------------------------------------------------- counters of one thread, user mode only

struct Reading {
  double seconds = 0; uint64_t v[7] = {};
  Reading& operator+=(const Reading& o) { seconds += o.seconds; for (int i = 0; i < 7; i++) v[i] += o.v[i]; return *this; }
};

bool counters_off = false;  // while perf record runs beside it: both together would share the processor's few counters

class Counters {
 public:
  Counters() {
    if (counters_off) { std::fill_n(fds_, 7, -1); return; }
    static const char maker = [] { FILE* f = fopen("/proc/cpuinfo", "r"); char line[256]; char m = 'a'; while (f && fgets(line, sizeof line, f)) if (!strncmp(line, "vendor_id", 9)) { m = strstr(line, "AMD") ? 'A' : 'I'; break; } if (f) fclose(f); return m; }();
    Open(PERF_TYPE_HARDWARE, PERF_COUNT_HW_CPU_CYCLES); Open(PERF_TYPE_HARDWARE, PERF_COUNT_HW_INSTRUCTIONS); Open(PERF_TYPE_HARDWARE, PERF_COUNT_HW_BRANCH_MISSES);
    // lines that were not in L2; lines that came from memory (AMD: prefetched ones too; Intel: not in L3; ARM: refills of L2, reads that missed the last level)
    Open(PERF_TYPE_RAW, maker == 'A' ? 0x0964 : maker == 'I' ? 0x3f24 : 0x17); Open(PERF_TYPE_RAW, maker == 'A' ? 0x4844 : maker == 'I' ? 0x412e : 0x37);
    Open(PERF_TYPE_SOFTWARE, PERF_COUNT_SW_PAGE_FAULTS); Open(PERF_TYPE_HARDWARE, PERF_COUNT_HW_CPU_CYCLES, true);  // the last one: cycles in the kernel, most of them for memory that is new to the process
  }
  ~Counters() { for (int f : fds_) if (f >= 0) close(f); }
  void Start() { if (fds_[0] >= 0) { ioctl(fds_[0], PERF_EVENT_IOC_RESET, PERF_IOC_FLAG_GROUP); ioctl(fds_[0], PERF_EVENT_IOC_ENABLE, PERF_IOC_FLAG_GROUP); } start_ = Now(); }
  Reading Stop() {
    Reading r; r.seconds = Now() - start_; if (fds_[0] < 0) return r;
    ioctl(fds_[0], PERF_EVENT_IOC_DISABLE, PERF_IOC_FLAG_GROUP); uint64_t b[3 + 7]; if (read(fds_[0], b, sizeof b) <= 0) return r;
    const double scale = b[2] ? double(b[1]) / b[2] : 1; size_t at = 3; for (int i = 0; i < 7; i++) if (fds_[i] >= 0) r.v[i] = static_cast<uint64_t>(b[at++] * scale);
    return r;
  }

 private:
  void Open(uint32_t type, uint64_t config, bool kernel = false) {
    perf_event_attr a; std::memset(&a, 0, sizeof a); a.size = sizeof a; a.type = type; a.config = config; a.disabled = count_ == 0; a.exclude_kernel = type != PERF_TYPE_SOFTWARE && !kernel; a.exclude_user = kernel; a.exclude_hv = 1;
    a.read_format = PERF_FORMAT_GROUP | PERF_FORMAT_TOTAL_TIME_ENABLED | PERF_FORMAT_TOTAL_TIME_RUNNING;
    fds_[count_] = count_ && fds_[0] < 0 ? -1 : static_cast<int>(syscall(SYS_perf_event_open, &a, 0, -1, count_ ? fds_[0] : -1, 0)); count_++;
  }
  int fds_[7]; int count_ = 0; double start_ = 0;
};

// ---------------------------------------------------------------- several programs in turns: --turns file n me. Everybody waits at Meet, then the runs go around one by one

struct Turns {
  struct Shared { std::atomic<uint32_t> arrived[1 << 14]; std::atomic<uint32_t> turn; std::atomic<uint64_t> version; };
  Shared* shared = nullptr; uint32_t n = 1, me = 0, met = 0; bool alone = true;
  void Join(const std::string& file, uint32_t count, uint32_t mine) {
    const int fd = open(file.c_str(), O_RDWR | O_CREAT, 0600); if (fd < 0 || ftruncate(fd, sizeof(Shared))) Fail("turns " + file);
    shared = static_cast<Shared*>(mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0)); close(fd); n = count; me = mine; alone = false;
    uint64_t first = 0; if (!shared->version.compare_exchange_strong(first, kLabVersion) && first != kLabVersion) Fail("the other program was built from another state of the lab: build all of them again");
  }
  template<typename F> void Wait(const F& done) { for (const double end = Now() + 600; !alone && !done();) { usleep(200); if (Now() > end) { std::printf("the other program doesn't come, going on alone\n"); alone = true; } } }
  void Meet() { if (alone) return; auto& a = shared->arrived[met++]; if (a.fetch_add(1) + 1 == n) shared->turn = 0; Wait([&] { return a.load() >= n; }); }
  void Begin() { Wait([&] { return shared->turn.load() % n == me; }); }
  void End() { if (!alone) shared->turn.fetch_add(1); }
} turns;

// ---------------------------------------------------------------- one run

struct Run { Reading first, second, freed; double wall[2] = {}; size_t bytes[2] = {}; size_t peak = 0; Expected found; };

// GiveMemoryBack: what the allocator still holds from the run before would hide the peak of the next one

constexpr size_t kMorsel = 60 * kChunkRows;

// --cpus a-b: the threads that are measured stand on processors a, a + 1, ...; everything else runs where it likes
int first_cpu = -1;
struct Pinned {
  cpu_set_t before; bool set = false;
  explicit Pinned(size_t me) { if (first_cpu < 0) return; sched_getaffinity(0, sizeof before, &before); cpu_set_t one; CPU_ZERO(&one); CPU_SET(first_cpu + me, &one); set = !sched_setaffinity(0, sizeof one, &one); }
  ~Pinned() { if (set) sched_setaffinity(0, sizeof before, &before); }
};

// --warm: every chunk is copied into memory of the thread before a table gets it, because in the engine a decoded block lies in the cache.
// The copy is part of the measured time, the same for all tables. A table that keeps pointers into its input gives wrong texts here
bool warm = false;
struct Warm {
  std::vector<std::vector<std::byte>> columns; std::vector<std::vector<int64_t>> numbers; std::vector<char> texts;
  void Take(std::vector<KeyColumn>& keys, std::vector<Input>& inputs, size_t rows) {
    columns.resize(keys.size()); numbers.resize(inputs.size());
    for (size_t k = 0; k < keys.size(); k++) {
      const size_t width = keys[k].type == KeyType::kInt32 ? 4 : keys[k].type == KeyType::kText ? sizeof(Text) : 8; auto& to = columns[k]; to.resize(kChunkRows * width + 64); std::memcpy(to.data(), keys[k].values, rows * width);
      if (keys[k].type == KeyType::kText) {
        auto* t = reinterpret_cast<Text*>(to.data()); const char *from = nullptr, *end = nullptr;  // the bytes of a chunk lie one after the other
        for (size_t i = 0; i < rows; i++) if (t[i].size > Text::kInline) { if (!from) from = t[i].data; end = t[i].data + t[i].size; }
        if (from) { texts.resize(std::max(texts.size(), static_cast<size_t>(end - from) + 64)); std::memcpy(texts.data(), from, end - from); const auto away = texts.data() - from; for (size_t i = 0; i < rows; i++) if (t[i].size > Text::kInline) t[i].data += away; }
      }
      keys[k].values = to.data();
    }
    for (size_t a = 0; a < inputs.size(); a++) if (inputs[a].values) { auto& to = numbers[a]; to.resize(kChunkRows); std::memcpy(to.data(), inputs[a].values, rows * 8); inputs[a].values = to.data(); }
  }
};

void FirstPhase(const Data& d, States states, bool hashes, std::atomic<size_t>& next, Worker& worker) {
  Warm warmed;
  const size_t n = d.keys.size(); std::vector<KeyColumn> keys(n); std::vector<Input> inputs; uint64_t hash[kChunkRows];
  while (true) {
    const size_t begin = next.fetch_add(kMorsel, std::memory_order_relaxed); if (begin >= d.rows) break;
    const size_t end = std::min(begin + kMorsel, d.rows);
    for (size_t row = begin; row < end; row += kChunkRows) {
      const size_t rows = std::min(kChunkRows, end - row);
      for (size_t k = 0; k < n; k++) keys[k] = {d.keys[k].type, d.keys[k].At(row), d.keys[k].valid.empty() ? nullptr : d.keys[k].valid.data() + row / 64};
      inputs.clear(); if (states != States::kNone) inputs.push_back({nullptr, nullptr}); if (states == States::kCountSums) for (int a = 0; a < 2; a++) inputs.push_back({d.inputs[a].data() + row, nullptr});
      if (warm) warmed.Take(keys, inputs, rows);
      if (hashes) HashChunk(keys, rows, hash);
      worker.Add({rows, keys, hashes ? hash : nullptr, inputs});
    }
  }
  worker.Finish();
}

Run RunOnce(const Registered& table, const Setup& setup, const Data& d, States states, bool checks) {
  Run run; const size_t n = setup.threads; if (checks) GiveMemoryBack(); ForgetPeak(); const size_t resident = Status("VmRSS"); auto group_by = table.make(setup); const bool hashes = group_by->WantsHashes();
  std::vector<std::unique_ptr<Worker>> workers; for (size_t i = 0; i < n; i++) workers.push_back(group_by->NewWorker());
  std::atomic<size_t> next{0}, next_partition{0}; std::vector<Reading> r1(n), r2(n); std::vector<std::unique_ptr<Result>> results; for (size_t i = 0; i < n; i++) results.push_back(std::make_unique<Result>(setup, checks));
  size_t partitions = 0; double t[4] = {}; std::barrier gate(static_cast<std::ptrdiff_t>(n));
  const auto body = [&](size_t me) {
    const Pinned pinned(me); Counters c; gate.arrive_and_wait(); if (!me) t[0] = Now();
    c.Start(); FirstPhase(d, states, hashes, next, *workers[me]); r1[me] = c.Stop();
    gate.arrive_and_wait(); if (!me) { t[1] = Now(); run.bytes[0] = group_by->Bytes(); partitions = dynamic_cast<DrivesItself*>(group_by.get()) ? 0 : group_by->PartitionCount(); t[2] = Now(); }
    gate.arrive_and_wait(); c.Start();
    if (auto* own = dynamic_cast<DrivesItself*>(group_by.get())) own->SecondPhase(*results[me]);
    else for (size_t p; (p = next_partition.fetch_add(1, std::memory_order_relaxed)) < partitions;) { group_by->Merge(p); if (n == 1) run.bytes[1] = std::max(run.bytes[1], group_by->Bytes()); group_by->Read(p, *results[me]); }
    r2[me] = c.Stop(); gate.arrive_and_wait(); if (!me) t[3] = Now();
  };
  if (n == 1) body(0); else { std::vector<std::thread> threads; for (size_t i = 0; i < n; i++) threads.emplace_back(body, i); for (auto& x : threads) x.join(); }
  run.bytes[1] = std::max(run.bytes[1], group_by->Bytes()); run.wall[0] = t[1] - t[0]; run.wall[1] = t[3] - t[2];
  const size_t peak = Status("VmHWM"); run.peak = peak > resident ? peak - resident : 0;
  Counters c; c.Start(); workers.clear(); group_by.reset(); run.freed = c.Stop();
  for (auto& r : r1) run.first += r;
  for (auto& r : r2) run.second += r;
  for (auto& r : results) { run.found.groups += r->found.groups; run.found.sum += r->found.sum; }
  return run;
}

// ---------------------------------------------------------------- lists of workloads

std::vector<Spec> ListOf(const std::string& name) {
  std::vector<Spec> l; const size_t m = 1000000; const auto rows = [&](const std::string& g) { return g == "10m" ? 20 * m : g == "all" ? 10 * m : g == "300k" ? 60 * m : g == "chosen" ? 2 * m : 8 * m; };
  if (name == "alone" || name == "full") {
    for (const char* g : {"10", "1k", "30k", "1m", "10m", "all", "skew", "runs", "chosen", "adversary", "nulls"}) for (States s : {States::kNone, States::kCount, States::kCountSums}) if (s == States::kCount || name == "full" || g[0] != 'n') l.push_back({"i64", g, s, rows(g)});
    for (const char* k : {"i32", "i32i64", "text", "i64text"}) for (const char* g : {"10", "1k", "30k", "1m", "all"}) l.push_back({k, g, States::kCount, k[0] == 't' || !strcmp(k, "i64text") ? 5 * m : rows(g)});
  } else if (name == "first") {
    for (const char* g : {"10", "1k", "30k", "1m", "10m", "all", "skew", "runs", "chosen", "300k"}) l.push_back({"i64", g, States::kCount, rows(g)});
    for (const char* g : {"1k", "1m"}) { l.push_back({"i64", g, States::kNone, rows(g)}); l.push_back({"i64", g, States::kCountSums, rows(g)}); }
    l.push_back({"i32i64", "1m", States::kCount, rows("1m")}); for (const char* g : {"1k", "1m", "all"}) l.push_back({"text", g, States::kCount, 5 * m});
  } else if (name == "few") {
    for (const char* g : {"1", "3", "10", "30", "100", "1k"}) for (States s : {States::kNone, States::kCount, States::kCountSums}) l.push_back({"i64", g, s, 8 * m});
  } else if (name == "basic") {
    for (const char* g : {"10", "100", "1k", "30k", "1m", "all"}) l.push_back({"i64", g, States::kCount, rows(g)});
  } else if (name == "rest") {  // everything else for one thread, without what "basic" has
    for (const char* g : {"1", "3", "10m", "skew", "runs", "seq", "step", "high", "cents", "nulls", "300k", "chosen"}) l.push_back({"i64", g, States::kCount, rows(g)});
    for (const char* g : {"10", "1k", "30k", "1m", "all"}) for (States s : {States::kNone, States::kCountSums}) l.push_back({"i64", g, s, rows(g)});
    for (const char* g : {"1k", "1m", "all"}) l.push_back({"i32", g, States::kCount, rows(g)}); for (const char* g : {"1k", "1m", "all"}) l.push_back({"i32i64", g, States::kCount, rows(g)});
    for (const char* k : {"text", "i64text"}) for (const char* g : {"1k", "30k", "1m", "all"}) l.push_back({k, g, States::kCount, 5 * m});
  } else if (name == "large") {
    for (const char* g : {"30k", "1m", "10m", "all", "skew", "runs", "300k"}) l.push_back({"i64", g, States::kCount, rows(g)}); l.push_back({"i64", "1m", States::kCountSums, rows("1m")}); l.push_back({"text", "1m", States::kCount, 5 * m});
  } else if (name == "shapes") {
    for (const char* g : {"seq", "step", "high", "cents"}) l.push_back({"i64", g, States::kCount, 8 * m});
  } else if (name == "small") {
    for (const char* g : {"10", "1k", "30k", "1m", "all"}) l.push_back({"i64", g, States::kCount, 4 * m});
  } else if (name == "tiny") {  // for the check of a table that has just been written
    for (const char* k : {"i64", "i32", "i32i64", "text", "i64text"}) for (const char* g : {"10", "1k", "30k", "all"}) for (States s : {States::kNone, States::kCount, States::kCountSums}) l.push_back({k, g, s, 300000});
    for (const char* g : {"1", "3", "100", "skew", "runs", "chosen", "adversary", "nulls", "seq", "step", "high", "cents"}) for (States s : {States::kNone, States::kCount, States::kCountSums}) l.push_back({"i64", g, s, 300000});
  } else if (name != "real" && name != "none") {
    size_t a = name.find('/'), b = name.find('/', a + 1); if (b == std::string::npos) Fail("no such list: " + name);
    const std::string s = name.substr(b + 1), g = name.substr(a + 1, b - a - 1); l.push_back({name.substr(0, a), g, s == "none" ? States::kNone : s == "count" ? States::kCount : States::kCountSums, rows(g)});
  }
  return l;
}

double Median(std::vector<double> v) { std::sort(v.begin(), v.end()); return v.empty() ? 0 : (v[v.size() / 2] + v[(v.size() - 1) / 2]) / 2; }

}  // namespace

// ---------------------------------------------------------------- results

uint64_t FingerprintOf(std::span<const KeyColumn> keys, size_t row) {
  uint64_t h = 0x8f3a5c91d27b64e1;
  for (const auto& k : keys) {
    if (!k.IsValid(row)) { h = Mix(h ^ 0x5bd1e995a7c4f02b) + 1; continue; }
    if (k.type == KeyType::kText) { const auto& t = static_cast<const Text*>(k.values)[row]; h = BytesHash(h, t.Data(), t.size); }
    else if (k.type == KeyType::kInt32) h = BytesHash(h, static_cast<const char*>(k.values) + row * 4, 4);
    else h = BytesHash(h, static_cast<const char*>(k.values) + row * 8, 8);
  }
  return h;
}

void Result::Take(const Groups& g) {
  const size_t n = setup_.aggregates.size(); if (gathered_.empty()) for (size_t a = 0; a < n; a++) gathered_.emplace_back(kChunkRows);
  if (g.count > kChunkRows || g.keys.size() != setup_.keys.size() || g.states.size() != n) Fail("a table gave a chunk of the wrong shape");
  const int64_t* values[8]; for (size_t a = 0; a < n; a++) { for (size_t i = 0; i < g.count; i++) gathered_[a][i] = LoadInt(g.states[a][i]); values[a] = gathered_[a].data(); }
  TakeValues(g.count, g.keys, {values, n});
}
void Result::TakeValues(size_t count, std::span<const KeyColumn> keys, std::span<const int64_t* const> values) {
  found.groups += count; if (!checks_) { asm volatile("" : : : "memory"); return; }
  for (size_t i = 0; i < count; i++) { int64_t v[8]; for (size_t a = 0; a < values.size(); a++) v[a] = values[a][i]; found.sum += GroupHash(FingerprintOf(keys, i), v, values.size()); }
}

int Main(int argc, char** argv) {
  std::string no_text, list = "small", tables, only, tsv, columns, perf, real = "UserID,RegionID+UserID,SearchPhrase,URL,ClientIP,WatchID+ClientIP"; std::vector<size_t> threads{1}; size_t rounds = 5, limit = 0, real_rows = 20000000; bool check_only = false; bool shuffle = false; double loop = 0, scale = 1;
  for (int i = 1; i < argc; i++) {
    const std::string_view a = argv[i]; const auto next = [&] { if (++i >= argc) Fail("value missing"); return std::string(argv[i]); };
    if (a == "--list") list = next(); else if (a == "--tables") tables = next(); else if (a == "--only") only = next(); else if (a == "--tsv") tsv = next(); else if (a == "--threads") { threads.clear(); for (const std::string all = next() + ","; const char c : all) { static size_t n = 0; if (c == ',') { threads.push_back(n); n = 0; } else n = n * 10 + static_cast<size_t>(c - '0'); } } else if (a == "--real") real = next(); else if (a == "--shuffle") shuffle = true; else if (a == "--warm") warm = true; else if (a == "--real-rows") real_rows = std::stoul(next());
    else if (a == "--rounds") rounds = std::stoul(next()); else if (a == "--columns") columns = next(); else if (a == "--check") check_only = true; else if (a == "--rows") limit = std::stoul(next());
    else if (a == "--no-text") no_text = "," + next() + ","; else if (a == "--cpus") first_cpu = std::stoi(next()); else if (a == "--scale") scale = std::stod(next()); else if (a == "--turns") { const std::string f = next(); const auto n = std::stoul(next()), me = std::stoul(next()); turns.Join(f, n, me); }
    else if (a == "--make-columns") { const std::string dir = next(); MakeColumns(dir, {argv + i + 1, argv + argc}); return 0; }
    else if (a == "--perf") perf = next(); else if (a == "--loop") loop = std::stod(next());
    else { std::printf("lab [--list small|alone|full|tiny|real|keys/groups/states] [--columns dir] [--tables a,b] [--only text] [--threads n,m] [--real column,column+column] [--real-rows n] [--shuffle] [--warm] [--rounds n] [--rows n] [--scale x] [--turns file n me] [--cpus first] [--no-text tables that can't do texts yet] [--check] [--tsv file]\n    --make-columns dir file.parquet...: the columns of ClickBench for --columns, only with the engine\n    [--perf file --loop seconds]: runs in a loop with perf record beside it\ntables:"); for (const auto* t = registered; t; t = t->next) std::printf(" %s", t->name); std::printf("\n"); return a == "--help" ? 0 : 1; }
  }
  std::vector<const Registered*> use; for (const auto* t = registered; t; t = t->next) if (tables.empty() || ("," + tables + ",").find("," + std::string(t->name) + ",") != std::string::npos) use.insert(use.begin(), t);
  if (use.empty()) Fail("no table");
  const auto every = use; const bool only_ours = std::none_of(every.begin(), every.end(), [](const Registered* t) { return t->name == std::string_view("single"); });  // the operator with one thread is measured only when its table alone isn't
  const auto cache = [](int name, int level, size_t otherwise) {  // ARM's libc doesn't know the sizes, the kernel does
    if (const long b = sysconf(name); b > 0) return static_cast<size_t>(b);
    unsigned long kb = 0; if (FILE* f = fopen(("/sys/devices/system/cpu/cpu0/cache/index" + std::to_string(level) + "/size").c_str(), "r")) { if (fscanf(f, "%luK", &kb) != 1) kb = 0; fclose(f); }
    return kb ? kb * 1024 : otherwise;
  };
  std::vector<Spec> specs; for (size_t at = 0; at < list.size();) { const size_t end = std::min(list.find(',', at), list.size()); for (auto& s : ListOf(list.substr(at, end - at))) specs.push_back(s); at = end + 1; }
  if (!columns.empty() || list == "real") for (size_t at = 0; at < real.size();) { const size_t end = std::min(real.find(',', at), real.size()); for (States s : {States::kNone, States::kCount, States::kCountSums}) specs.push_back({real.substr(at, end - at), "real", s, real_rows}); at = end + 1; }
  if (!check_only) std::printf("L2 %zu KB, L3 %zu KB\n", cache(_SC_LEVEL2_CACHE_SIZE, 2, 1 << 20) / 1024, cache(_SC_LEVEL3_CACHE_SIZE, 3, 32 << 20) / 1024);
  FILE* out = tsv.empty() ? nullptr : fopen(tsv.c_str(), "a"); int bad = 0; Data data; std::string made;
  if (out && ftell(out) == 0) std::fprintf(out, "workload\ttable\tthreads\tround\tphase\trows\tgroups\tns\tcycles\tinstr\tbrmiss\tl2miss\tmemfill\tfaults\tkcycles\twall_ns\tbytes\tpeak\n");
  if (!check_only) std::printf("%-26s %-10s | first phase, per row: %6s %6s %6s %6s %6s %6s %6s | second, per row: %6s %6s %6s %6s %6s | bytes per group: 1st, 2nd phase, peak\n", "workload", "table", "ns", "cycles", "kernel", "instr", "brmiss", "l2miss", "memfil", "ns", "cycles", "kernel", "instr", "l2miss");
  for (const auto& spec0 : specs) {
    Spec spec = spec0; if (spec.groups != "real") spec.rows = static_cast<size_t>(spec.rows * scale); if (limit) spec.rows = std::min(spec.rows, limit); const std::string name = NameOf(spec); if (!only.empty() && name.find(only) == std::string::npos) continue;
    const std::string what = spec.keys + "/" + spec.groups + std::to_string(spec.rows);
    if (what != made) { data = Data(); data = spec.groups == "real" ? LoadColumns(columns, spec.keys, spec.states, spec.rows) : Generate(spec); if (shuffle) { Shuffle(data); data.ids.clear(); } made = what; }
    const Expected expected = Reference(data, spec.states);
    for (const size_t n_threads : threads) {
    Setup setup; for (const auto& c : data.keys) setup.keys.push_back(c.type);
    setup.keys_have_nulls = std::any_of(data.keys.begin(), data.keys.end(), [](const Column& c) { return !c.valid.empty(); }); setup.aggregates = AggregatesOf(spec.states); setup.threads = n_threads;
    setup.l2_bytes = cache(_SC_LEVEL2_CACHE_SIZE, 2, 1 << 20); setup.l3_bytes = cache(_SC_LEVEL3_CACHE_SIZE, 3, 32 << 20) / std::max<size_t>(1, n_threads);
    use.clear(); const bool has_text = std::any_of(setup.keys.begin(), setup.keys.end(), [](KeyType k) { return k == KeyType::kText; });
    for (const auto* t : every) if ((!has_text || no_text.find("," + std::string(t->name) + ",") == std::string::npos) && (n_threads == 1 || t->name != std::string_view("single")) && (n_threads != 1 || only_ours || t->name != std::string_view("ours"))) use.push_back(t);
    std::map<const Registered*, size_t> peaks;
    for (const auto* t : use) {
      const Run r = RunOnce(*t, setup, data, spec.states, true); const bool ok = r.found.groups == expected.groups && r.found.sum == expected.sum;
      if (!ok || check_only) std::printf("%-26s %-10s %s: %zu groups, expected %zu%s\n", name.c_str(), t->name, ok ? "right" : "WRONG", r.found.groups, expected.groups, r.found.groups == expected.groups && !ok ? ", but keys or states differ" : "");
      bad += !ok; std::fflush(stdout); peaks[t] = r.peak;
    }
    if (check_only) continue;
    if (loop > 0) {
      counters_off = true; pid_t child = 0; if (!perf.empty() && !(child = fork())) { const std::string me = std::to_string(getppid());
        if (std::getenv("LAB_IBS")) { execlp("perf", "perf", "record", "-q", "--raw-samples", "-e", "ibs_op/cnt_ctl=1/", "-c", "1000003", "-p", me.c_str(), "-o", perf.c_str(), nullptr); _exit(1); }
        execlp("perf", "perf", "record", "-q", "--call-graph", "fp", "-e", "cycles/period=2000003/u,instructions/period=5000011/u,branch-misses/period=20011/u,cpu/event=0x64,umask=0x09,period=40009,name=l2miss/u,cpu/event=0x44,umask=0x48,period=40009,name=memfill/u", "-p", me.c_str(), "-o", perf.c_str(), nullptr); _exit(1); }
      sleep(1); size_t runs = 0; for (const double end = Now() + loop; Now() < end; runs++) RunOnce(*use[0], setup, data, spec.states, false);
      if (child) { kill(child, SIGINT); waitpid(child, nullptr, 0); } std::printf("%s %s: %zu runs of %zu rows\n", name.c_str(), use[0]->name, runs, data.rows); continue;
    }
    std::map<const Registered*, std::vector<Run>> runs; turns.Meet();
    for (size_t round = 0; round < rounds; round++) for (size_t i = 0; i < use.size(); i++) {
      const auto* t = use[round % 2 ? use.size() - 1 - i : i]; turns.Begin(); Run r = RunOnce(*t, setup, data, spec.states, false); turns.End(); if (r.found.groups != expected.groups) { bad++; std::printf("%s %s WRONG number of groups in round %zu\n", name.c_str(), t->name, round); }
      if (out) for (int p = 0; p < 3; p++) { const Reading& x = p == 0 ? r.first : p == 1 ? r.second : r.freed; std::fprintf(out, "%s\t%s\t%zu\t%zu\t%d\t%zu\t%zu\t%.3f", name.c_str(), t->name, n_threads, round, p + 1, data.rows, data.groups, x.seconds * 1e9 / data.rows); for (uint64_t v : x.v) std::fprintf(out, "\t%.4f", double(v) / data.rows); std::fprintf(out, "\t%.3f\t%zu\t%zu\n", (p < 2 ? r.wall[p] : x.seconds) * 1e9 / data.rows, p < 2 ? r.bytes[p] : 0, peaks[t]); }
      runs[t].push_back(std::move(r));
    }
    turns.Meet();
    for (const auto* t : use) {
      const auto med = [&](auto f) { std::vector<double> v; for (const auto& r : runs[t]) v.push_back(f(r)); return Median(v); }; const double n = double(data.rows);
      std::printf("%-26s %-10s |                       %6.1f %6.1f %6.1f %6.1f %6.2f %6.2f %6.2f |                  %6.1f %6.1f %6.1f %6.1f %6.2f | %6.1f %6.1f %6.1f\n", name.c_str(), t->name, med([&](const Run& r) { return r.wall[0] * 1e9 / n; }), med([&](const Run& r) { return r.first.v[0] / n; }), med([&](const Run& r) { return r.first.v[6] / n; }), med([&](const Run& r) { return r.first.v[1] / n; }),
                  med([&](const Run& r) { return r.first.v[2] / n; }), med([&](const Run& r) { return r.first.v[3] / n; }), med([&](const Run& r) { return r.first.v[4] / n; }), med([&](const Run& r) { return r.wall[1] * 1e9 / n; }), med([&](const Run& r) { return r.second.v[0] / n; }), med([&](const Run& r) { return r.second.v[6] / n; }), med([&](const Run& r) { return r.second.v[1] / n; }), med([&](const Run& r) { return r.second.v[3] / n; }),
                  med([&](const Run& r) { return double(r.bytes[0]) / data.groups; }), med([&](const Run& r) { return double(r.bytes[1]) / data.groups; }), double(peaks[t]) / data.groups);
      std::fflush(stdout); if (out) std::fflush(out);
    }
    }
  }
  if (out) fclose(out);
  if (bad) std::printf("%d WRONG\n", bad); else if (check_only) std::printf("all right\n");
  return bad ? 1 : 0;
}

}  // namespace lab
