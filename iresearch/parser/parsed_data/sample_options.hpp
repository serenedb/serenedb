//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/sample_options.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types/value.hpp"
#include "iresearch/common/optional_idx.hpp"

#include <magic_enum/magic_enum.hpp>

namespace duckdb {

// Invalid is 255 because previously stored databases have SampleMethods according to the current ENUMS and we need to
// maintain that
enum class SampleMethod : uint8_t { SYSTEM_SAMPLE = 0, BERNOULLI_SAMPLE = 1, RESERVOIR_SAMPLE = 2, INVALID = 255 };

class SampleOptions {
public:
	// 1 billion rows should be enough.
	static constexpr idx_t MAX_SAMPLE_ROWS = 1000000000;

public:
	explicit SampleOptions(int64_t seed_ = -1);

	Value sample_size;
	bool is_percentage;
	SampleMethod method;
	bool repeatable;
	optional_idx seed = optional_idx::Invalid();
	double sample_rate = -1.0;

	std::unique_ptr<SampleOptions> Copy();
	void SetSeed(idx_t new_seed);
	static bool Equals(SampleOptions *a, SampleOptions *b);
	void Serialize(Serializer &serializer) const;
	static std::unique_ptr<SampleOptions> Deserialize(Deserializer &deserializer);
	int64_t GetSeed() const;
};

} // namespace duckdb

namespace magic_enum {

template <>
constexpr customize::customize_t customize::enum_name<duckdb::SampleMethod>(duckdb::SampleMethod value) noexcept {
	switch (value) {
	case duckdb::SampleMethod::SYSTEM_SAMPLE:
		return "System";
	case duckdb::SampleMethod::BERNOULLI_SAMPLE:
		return "Bernoulli";
	case duckdb::SampleMethod::RESERVOIR_SAMPLE:
		return "Reservoir";
	default:
		return default_tag;
	}
}

} // namespace magic_enum
