////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/random_engine.hpp"

#include <absl/random/internal/pcg_engine.h>

#include "iresearch/common/numeric_utils.hpp"

#ifdef __linux__
#include <sys/syscall.h>
#include <unistd.h>
#else
#include <random>
#endif

namespace duckdb {

struct RandomState {
  RandomState() {}

  absl::random_internal::pcg32_oneseq_engine pcg;
};

RandomEngine::RandomEngine(int64_t seed) {
  if (seed >= 0) {
    random_state = std::make_unique<RandomState>();
    random_state->pcg.seed(NumericCast<uint64_t>(seed));
  }
}

RandomEngine::~RandomEngine() = default;

RandomState& RandomEngine::GetState() {
  if (random_state) {
    return *random_state;
  }
  random_state = std::make_unique<RandomState>();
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
  random_state->pcg.seed(random_seed);
#else
  std::random_device device;
  std::seed_seq sequence{device(), device()};
  random_state->pcg.seed(sequence);
#endif
  return *random_state;
}

double RandomEngine::NextRandom(double min, double max) {
  D_ASSERT(max >= min);
  return min + (NextRandom() * (max - min));
}

double RandomEngine::NextRandom() {
  auto uint64 = NextRandomInteger64();
  return std::min(std::ldexp(uint64, -64), 0x1.fffffffffffffp-1);
}

double RandomEngine::NextRandom32(double min, double max) {
  D_ASSERT(max >= min);
  return min + (NextRandom32() * (max - min));
}

double RandomEngine::NextRandom32() {
  auto uint32 = NextRandomInteger();
  return std::ldexp(uint32, -32);
}

uint32_t RandomEngine::NextRandomInteger() { return GetState().pcg(); }

uint64_t RandomEngine::NextRandomInteger64() {
  return (static_cast<uint64_t>(NextRandomInteger()) << UINT64_C(32)) |
         static_cast<uint64_t>(NextRandomInteger());
}

uint32_t RandomEngine::NextRandomInteger(uint32_t min, uint32_t max) {
  return min + static_cast<uint32_t>(
                 (static_cast<unsigned __int128>(NextRandomInteger64()) *
                  (max - min)) >>
                 64);
}

uint32_t RandomEngine::NextRandomInteger32(uint32_t min, uint32_t max) {
  return min +
         static_cast<uint32_t>(
           (static_cast<uint64_t>(NextRandomInteger()) * (max - min)) >> 32);
}

void RandomEngine::SetSeed(uint64_t seed) {
  if (!random_state) {
    random_state = std::make_unique<RandomState>();
  }
  random_state->pcg.seed(seed);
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
