////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/synchronization/mutex.h>

#include <random>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

struct RandomState;

class RandomEngine {
 public:
  explicit RandomEngine(int64_t seed = -1);
  ~RandomEngine();

  //! Generate a random number between min and max
  double NextRandom(double min, double max);

  //! Generate a random number between 0 and 1
  double NextRandom();
  void NextRandom(double* numbers, idx_t count);
  //! Generate a random number between 0 and 1, using 32-bits as a base
  double NextRandom32() { return NextRandomInteger() * 0x1p-32; }
  double NextRandom32(double min, double max);
  uint32_t NextRandomInteger32(uint32_t min, uint32_t max);
  uint32_t NextRandomInteger();
  void NextRandomIntegers(uint32_t* integers, idx_t count);
  uint32_t NextRandomInteger(uint32_t min, uint32_t max);
  uint64_t NextRandomInteger64();

  void SetSeed(uint64_t seed);

  void RandomData(duckdb::data_ptr_t data, duckdb::idx_t len);

  absl::Mutex lock;

 private:
  RandomState& GetState();

  std::unique_ptr<RandomState> random_state;
};

}  // namespace duckdb
