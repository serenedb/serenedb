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

#include <absl/random/internal/pcg_engine.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <cstdint>
#include <vector>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

class RandomEngine {
 public:
  explicit RandomEngine(int64_t seed = -1)
    : pcg(seed < 0 ? 0 : static_cast<uint64_t>(seed)), seeded(seed >= 0) {}

  //! Generate a random number between min and max
  double NextRandom(double min, double max) {
    D_ASSERT(max >= min);
    return min + (NextRandom() * (max - min));
  }

  //! Generate a random number between 0 and 1
  double NextRandom() { return ToUnitInterval(NextRandomInteger64()); }
  void NextRandom(double* numbers, idx_t count);
  //! Generate a random number between 0 and 1, using 32-bits as a base
  double NextRandom32() { return NextRandomInteger() * 0x1p-32; }
  double NextRandom32(double min, double max) {
    D_ASSERT(max >= min);
    return min + (NextRandom32() * (max - min));
  }
  uint32_t NextRandomInteger32(uint32_t min, uint32_t max) {
    return min +
           static_cast<uint32_t>(
             (static_cast<uint64_t>(NextRandomInteger()) * (max - min)) >> 32);
  }
  uint32_t NextRandomInteger() { return Engine()(); }
  void NextRandomIntegers(uint32_t* integers, idx_t count);
  uint64_t NextRandomInteger(uint64_t min, uint64_t max) {
    return min + static_cast<uint64_t>(
                   (static_cast<unsigned __int128>(NextRandomInteger64()) *
                    (max - min)) >>
                   64);
  }
  uint64_t NextRandomInteger64() {
    auto& engine = Engine();
    const uint64_t high = engine();
    return high << 32 | engine();
  }

  void SetSeed(uint64_t seed) {
    pcg.seed(seed);
    seeded = true;
  }

  void RandomData(duckdb::data_ptr_t data, duckdb::idx_t len);

  absl::Mutex lock;

 private:
  static double ToUnitInterval(uint64_t bits) {
    return std::min(static_cast<double>(bits) * 0x1p-64, 0x1.fffffffffffffp-1);
  }

  absl::random_internal::pcg32_oneseq_engine& Engine() {
    if (!seeded) [[unlikely]] {
      SeedFromSystem();
    }
    return pcg;
  }
  IRS_NO_INLINE void SeedFromSystem();

  absl::random_internal::pcg32_oneseq_engine pcg;
  bool seeded;
};

}  // namespace duckdb
