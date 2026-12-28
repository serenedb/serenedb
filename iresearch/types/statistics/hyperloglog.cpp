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

#include "iresearch/types/statistics/hyperloglog.hpp"

#include <math.h>

#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"

namespace duckdb {

//! Taken from redis code
double HyperLogLogBase::HLLSigma(double x) {
  if (x == 1.) {
    return std::numeric_limits<double>::infinity();
  }
  double z_prime;
  double y = 1;
  double z = x;
  do {
    x *= x;
    z_prime = z;
    z += x * y;
    y += y;
  } while (z_prime != z);
  return z;
}

//! Taken from redis code
double HyperLogLogBase::HLLTau(double x) {
  if (x == 0. || x == 1.) {
    return 0.;
  }
  double z_prime;
  double y = 1.0;
  double z = 1 - x;
  do {
    x = sqrt(x);
    z_prime = z;
    y *= 0.5;
    z -= pow(1 - x, 2) * y;
  } while (z_prime != z);
  return z / 3;
}

std::unique_ptr<HyperLogLog> HyperLogLog::Copy() const {
  auto result = std::make_unique<HyperLogLog>();
  memcpy(result->k, this->k, sizeof(k));
  D_ASSERT(result->Count() == Count());
  return result;
}

void HyperLogLog::Serialize(Serializer& serializer) const {
  serializer.WriteProperty(100, "type", HLLStorageType::HLL_V1);
  serializer.WriteProperty(101, "data", k, sizeof(k));
}

std::unique_ptr<HyperLogLog> HyperLogLog::Deserialize(
  Deserializer& deserializer) {
  auto result = std::make_unique<HyperLogLog>();
  auto storage_type = deserializer.ReadProperty<HLLStorageType>(100, "type");
  switch (storage_type) {
    case HLLStorageType::HLL_V1:
      deserializer.ReadProperty(101, "data", result->k, sizeof(k));
      break;
    default:
      throw SerializationException("Unknown HyperLogLog storage type!");
  }
  return result;
}

}  // namespace duckdb
