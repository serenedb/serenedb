//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/statistics/distinct_statistics.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/utils/distinct_sketch.hpp"

namespace duckdb {

class DistinctStatistics {
public:
	explicit DistinctStatistics(idx_t register_count);

	std::vector<irs::distinct::Register> registers;
	//! How many values have been sampled into the sketch
	idx_t sample_count = 0;
	//! How many values have been inserted (before sampling)
	idx_t total_count = 0;

public:
	void Merge(const DistinctStatistics &other);
	void SubtractCounts(const DistinctStatistics &part);

	void UpdateSample(const Vector &new_data, idx_t count, Vector &hashes);
	void Update(const Vector &new_data, idx_t count, Vector &hashes);

	idx_t GetCount() const;

	void Serialize(Serializer &serializer) const;
	static std::unique_ptr<DistinctStatistics> Deserialize(Deserializer &deserializer);

private:
	void UpdateInternal(const Vector &update, idx_t count, Vector &hashes);

private:
	//! For distinct statistics we sample the input to speed up insertions
	static constexpr double BASE_SAMPLE_RATE = 0.1;
	//! For integers, we sample more: likely to be join keys (and hashing is cheaper than, e.g., strings)
	static constexpr double INTEGRAL_SAMPLE_RATE = 0.3;
};

} // namespace duckdb
