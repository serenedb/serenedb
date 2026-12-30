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

#include "iresearch/types/statistics/hyperloglog.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

class Vector;
class Serializer;
class Deserializer;

class DistinctStatistics {
 public:
  DistinctStatistics();
  explicit DistinctStatistics(std::unique_ptr<HyperLogLog> log,
                              idx_t sample_count, idx_t total_count)
    : log(std::move(log)),
      sample_count(sample_count),
      total_count(total_count) {}

  //! The HLL of the table
  std::unique_ptr<HyperLogLog> log;
  //! How many values have been sampled into the HLL
  std::atomic<idx_t> sample_count;
  //! How many values have been inserted (before sampling)
  std::atomic<idx_t> total_count;

 public:
  void Merge(const DistinctStatistics& other);
  void SubtractCounts(const DistinctStatistics& part);

  std::unique_ptr<DistinctStatistics> Copy() const;

  void UpdateSample(const Vector& new_data, idx_t count, Vector& hashes);
  void Update(const Vector& new_data, idx_t count, Vector& hashes);

  idx_t GetCount() const;

  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<DistinctStatistics> Deserialize(
    Deserializer& deserializer);

 private:
  void UpdateInternal(const Vector& update, idx_t count, Vector& hashes);

 private:
  //! For distinct statistics we sample the input to speed up insertions
  static constexpr double BASE_SAMPLE_RATE = 0.1;
  //! For integers, we sample more: likely to be join keys (and hashing is
  //! cheaper than, e.g., strings)
  static constexpr double INTEGRAL_SAMPLE_RATE = 0.3;
};

}  // namespace duckdb
