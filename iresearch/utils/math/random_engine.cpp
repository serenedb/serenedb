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

#include "iresearch/utils/math/random_engine.hpp"

#include <array>
#include <chrono>
#include <cstring>

#include "iresearch/vector/size.hpp"

#ifdef __linux__
#include <sys/syscall.h>
#include <unistd.h>
#else
#include <random>
#endif

namespace duckdb {

void RandomEngine::SeedFromSystem() {
#ifdef __linux__
  idx_t random_seed = 0;
  int result = -1;
#if defined(SYS_getrandom)
  result = static_cast<int>(
    syscall(SYS_getrandom, &random_seed, sizeof(random_seed), 0));
#endif
  if (result == -1) {
    // Something went wrong with the syscall, we use chrono
    const auto now = std::chrono::high_resolution_clock::now();
    random_seed = now.time_since_epoch().count();
  }
  pcg.seed(random_seed);
#else
  std::random_device device;
  std::seed_seq sequence{device(), device()};
  pcg.seed(sequence);
#endif
  seeded = true;
}

void RandomEngine::NextRandom(double* numbers, idx_t count) {
  std::array<uint32_t, STANDARD_VECTOR_SIZE> integers;
  while (count != 0) {
    const auto step = std::min<idx_t>(count, integers.size() / 2);
    NextRandomIntegers(integers.data(), 2 * step);
    for (idx_t i = 0; i < step; i++) {
      numbers[i] = ToUnitInterval(static_cast<uint64_t>(integers[2 * i]) << 32 |
                                  integers[2 * i + 1]);
    }
    numbers += step;
    count -= step;
  }
}

void RandomEngine::NextRandomIntegers(uint32_t* integers, idx_t count) {
  constexpr idx_t kLanes = 16;
  auto& engine = Engine();
  idx_t done = 0;
  if (count >= kLanes) {
    std::array<absl::random_internal::pcg32_oneseq_engine, kLanes> lanes;
    for (auto& lane : lanes) {
      lane = engine;
      engine.discard(1);
    }
    for (; done + kLanes <= count; done += kLanes) {
      for (idx_t lane = 0; lane < kLanes; lane++) {
        integers[done + lane] = lanes[lane]();
        lanes[lane].discard(kLanes - 1);
      }
    }
    engine = lanes[0];
  }
  for (; done < count; done++) {
    integers[done] = engine();
  }
}

void RandomEngine::RandomData(duckdb::data_ptr_t data, duckdb::idx_t len) {
  while (len) {
    const auto random_integer = NextRandomInteger();
    const auto next = std::min<duckdb::idx_t>(len, sizeof(random_integer));
    memcpy(data, duckdb::const_data_ptr_cast(&random_integer), next);
    data += next;
    len -= next;
  }
}

}  // namespace duckdb
