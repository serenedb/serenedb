#pragma once
// What the parts of the lab share. Tables don't include this file.

#include <atomic>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "table.hpp"

namespace lab {

// One column of a workload, as it lies in memory: all rows, one after the other
struct Column {
  KeyType type;
  std::vector<char> bytes;       // the values
  std::vector<uint64_t> valid;   // empty = no NULL
  size_t Width() const { return type == KeyType::kText ? 16 : type == KeyType::kInt32 ? 4 : 8; }
  const void* At(size_t row) const { return bytes.data() + row * Width(); }
};

struct Data {
  std::string name;
  size_t rows = 0;
  std::vector<Column> keys;
  std::vector<std::vector<int64_t>> inputs;  // two columns of small numbers
  std::vector<char> heap;                    // the bytes of long texts
  std::vector<uint32_t> ids;                 // which group a row belongs to
  size_t groups = 0;                         // different ids that occur
};

enum class States : uint8_t { kNone, kCount, kCountSums };

// What a run has to give: the number of groups, and one sum over a strong hash of (key, states) of every group
struct Expected {
  size_t groups = 0;
  uint64_t sum = 0;
};

// Where the groups go. Checking computes the sum, otherwise the values are gathered into arrays as the next operator would get them
class Result final : public Sink {
 public:
  explicit Result(const Setup& setup, bool checks) : setup_(setup), checks_(checks) {}
  void Take(const Groups& groups) override;
  // for our own tables, which give finished values
  void TakeValues(size_t count, std::span<const KeyColumn> keys, std::span<const int64_t* const> values);
  Expected found;

 private:
  const Setup& setup_;
  const bool checks_;
  std::vector<std::vector<int64_t>> gathered_;
};

// A thread's part of the second phase. Tables that split it into Merge and Read are driven by the lab, ours runs as the engine runs it
class DrivesItself {
 public:
  virtual void SecondPhase(Result& result) = 0;  // called by every thread at the same time

 protected:
  ~DrivesItself() = default;
};

uint64_t FingerprintOf(std::span<const KeyColumn> keys, size_t row);

// The hash of the engine for a chunk; the program with the engine calls the engine's own function
void HashChunk(std::span<const KeyColumn> keys, size_t rows, uint64_t* hashes);

void GiveMemoryBack();

// makes the columns of ClickBench from Parquet files, only in the program with the engine
void MakeColumns(const std::string& dir, const std::vector<std::string>& files);

int Main(int argc, char** argv);

}  // namespace lab
