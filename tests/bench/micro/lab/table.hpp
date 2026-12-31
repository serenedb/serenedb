#pragma once
// The interface between the lab (test program, workloads, check) and every table that is compared in it.
// Owner: the judge. A table includes only this file (and iresearch/utils/bits/simd.hpp if it wants vectors).
// Nothing here says how a table works: it may reorder the rows of a chunk, put rows aside without looking them up,
// share things between threads, or have no table at all.

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <vector>

namespace lab {

inline constexpr size_t kChunkRows = 2048;

// ---------------------------------------------------------------- keys

enum class KeyType : uint8_t { kInt32, kInt64, kDouble, kText };

// 16 bytes, the layout of the engine's string_t. Up to 12 bytes stand in the value itself, the rest of the 12 is zero, so two short
// texts are equal when their 16 bytes are. A longer one has its first 4 bytes in `head` and a pointer.
// The bytes behind the pointer live only as long as the call that got the chunk: a table that keeps the group copies them.
struct Text {
  static constexpr uint32_t kInline = 12;
  uint32_t size;
  char head[4];
  union {
    char rest[8];
    const char* data;
  };
  bool IsInline() const { return size <= kInline; }
  const char* Data() const { return IsInline() ? head : data; }
};
static_assert(sizeof(Text) == 16);

// Values stand one after the other, one per row: int32_t, int64_t, double or Text.
// valid: one bit per row, 1 = there is a value, 0 = NULL (the value of such a row is undefined). nullptr = no NULL in this chunk.
// NULL is a key like any other: all NULLs are one group. Doubles come normalized: one zero, one NaN, so equal means equal bytes.
struct KeyColumn {
  KeyType type;
  const void* values;
  const uint64_t* valid;
  bool IsValid(size_t row) const { return !valid || (valid[row / 64] >> (row % 64) & 1); }
};

// ---------------------------------------------------------------- hashes

// The engine's hash of one number of up to 8 bytes (int32 sign-extended is NOT done: it is taken as uint32_t). It can be turned back:
// equal hashes mean equal keys, with one exception: NULL hashes like the BIGINT kNullWord.
// Several columns and texts have an AES based hash of 64 good bits, which can't be turned back.
// Whoever writes a query can choose keys by this hash (WHERE hash(id) % 65536 = 0): all of them then agree in the lower bits.
inline constexpr uint64_t kHashMultiplier = 0xd6e8feb86659fd93;
inline constexpr uint64_t kHashInverse = 0xcfee444d8b59a89b;
static_assert(kHashMultiplier * kHashInverse == 1);
constexpr uint64_t HashWord(uint64_t word) {
  word ^= word >> 32;
  word *= kHashMultiplier;
  word ^= word >> 32;
  word *= kHashMultiplier;
  return word ^ (word >> 32);
}
constexpr uint64_t UnhashWord(uint64_t hash) {
  hash ^= hash >> 32;
  hash *= kHashInverse;
  hash ^= hash >> 32;
  hash *= kHashInverse;
  return hash ^ (hash >> 32);
}
static_assert(UnhashWord(HashWord(0x123456789abcdef0)) == 0x123456789abcdef0);
inline constexpr uint64_t kNullWord = 0xd753516bcc57f282;
inline constexpr uint64_t kNullHash = HashWord(kNullWord);

// ---------------------------------------------------------------- aggregates

enum class AggregateKind : uint8_t { kCountRows, kSum, kMin };

struct Input {
  const int64_t* values;
  const uint64_t* valid;  // as in KeyColumn; NULLs are not aggregated
};

// The engine has more than a hundred aggregate functions. A table knows their state only as bytes and calls these functions. It may treat
// the three kinds in its own way (count in the slot, for example), but has to work with any other through the functions, too.
// States are aligned to 8 bytes, hold no pointers in this lab, and may be moved with memcpy.
struct Aggregate {
  AggregateKind kind;
  uint32_t state_bytes;  // count 8, sum and min 16 (the value, and whether there was one), as in the engine
  void (*init)(std::byte* state);
  void (*update)(const Input& input, std::byte* const states[], size_t rows);  // states[row] belongs to row; input is unused by count
  void (*combine)(const std::byte* const from[], std::byte* const to[], size_t states);
};

// ---------------------------------------------------------------- what goes in and comes out

struct Chunk {
  size_t rows;  // 1 to kChunkRows
  std::span<const KeyColumn> keys;
  const uint64_t* hashes;         // one per row; nullptr if the table said that it doesn't want them
  std::span<const Input> inputs;  // one per aggregate
};

// Groups that come out: keys as in a chunk (texts may point into the table), states[a] has the addresses of the states of aggregate a.
struct Groups {
  size_t count;  // at most kChunkRows
  std::span<const KeyColumn> keys;
  std::span<const std::byte* const* const> states;
};

class Sink {
 public:
  virtual void Take(const Groups& groups) = 0;

 protected:
  ~Sink() = default;
};

// ---------------------------------------------------------------- the table

struct Setup {
  std::vector<KeyType> keys;
  bool keys_have_nulls;  // false: no chunk will have a NULL key
  std::vector<Aggregate> aggregates;  // empty for DISTINCT
  size_t threads;        // how many workers there will be
  size_t l2_bytes;       // the cache of one core and the share of one thread in the common one, read from the machine
  size_t l3_bytes;
};

// One per thread, used by this thread only.
class Worker {
 public:
  virtual ~Worker() = default;
  virtual void Add(const Chunk& chunk) = 0;
  virtual void Finish() = 0;  // no more rows from this thread
};

// One per statement. First phase: NewWorker once per thread, every worker gets chunks and is finished. Then PartitionCount tells how many
// pieces of work the second phase has. Merge is called once per partition, by any thread, several at the same time. After that Read gives
// the groups of a partition, each group exactly once in the whole statement. Partitions have to be cut by the hash.
class GroupBy {
 public:
  virtual ~GroupBy() = default;
  virtual bool WantsHashes() const { return true; }  // false: chunks come without hashes, and the lab doesn't pay for them either
  virtual std::unique_ptr<Worker> NewWorker() = 0;   // called from one thread
  virtual size_t PartitionCount() = 0;
  virtual void Merge(size_t partition) = 0;
  virtual void Read(size_t partition, Sink& sink) = 0;
  virtual size_t Bytes() const = 0;                  // all that is allocated right now: slots, rows, texts, buffers
};

using MakeGroupBy = std::unique_ptr<GroupBy> (*)(const Setup& setup);

// A table is one .cpp file that ends with LAB_TABLE(name, Make): the lab finds it by this name.
struct Registered {
  const char* name;
  MakeGroupBy make;
  const Registered* next;
};
inline const Registered* registered = nullptr;
#define LAB_TABLE(name, make)                                             \
  static ::lab::Registered lab_table_##name{#name, make, nullptr};        \
  static const bool lab_table_added_##name = [] {                         \
    lab_table_##name.next = ::lab::registered;                            \
    ::lab::registered = &lab_table_##name;                                \
    return true;                                                          \
  }();

// ---------------------------------------------------------------- the split by step

// The lab splits the work by function (perf). Put each step into functions of its own and mark them. In the normal program the mark does
// nothing, the compiler may inline them. In the program for the split they are not inlined and stand in a section with the step's name.
// Steps: find (the slot), compare (the key), add (a new group), update (the states), grow, merge, read, other.
#if defined(LAB_SPLIT)
#define LAB_STEP(step) __attribute__((noinline, section("lab_" #step)))
#else
#define LAB_STEP(step)
#endif

}  // namespace lab
