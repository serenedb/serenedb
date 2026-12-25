#include "iresearch/storage/statistics/distinct_statistics.hpp"

#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"

#include <bit>
#include <cmath>

namespace duckdb {

DistinctStatistics::DistinctStatistics(idx_t register_count) : registers(register_count) {
}

void DistinctStatistics::Merge(const DistinctStatistics &other) {
	if (other.registers.size() < registers.size()) {
		registers = irs::distinct::Reduce(registers, other.registers.size());
	}
	if (other.registers.size() == registers.size()) {
		irs::distinct::Merge(registers, other.registers);
	} else {
		irs::distinct::Merge(registers, irs::distinct::Reduce(other.registers, registers.size()));
	}
	sample_count += other.sample_count;
	total_count += other.total_count;
}

void DistinctStatistics::SubtractCounts(const DistinctStatistics &part) {
	D_ASSERT(part.sample_count <= sample_count && part.total_count <= total_count);
	sample_count -= part.sample_count;
	total_count -= part.total_count;
}

void DistinctStatistics::UpdateSample(const Vector &new_data, idx_t count, Vector &hashes) {
	total_count += count;
	const auto original_count = count;
	const auto sample_rate = new_data.GetType().IsIntegral() ? INTEGRAL_SAMPLE_RATE : BASE_SAMPLE_RATE;
	// Sample up to 'sample_rate' of STANDARD_VECTOR_SIZE of this vector (at least 1)
	count = std::max<idx_t>(LossyNumericCast<idx_t>(sample_rate * static_cast<double>(STANDARD_VECTOR_SIZE)), 1);
	// But never more than the original count
	count = std::min<idx_t>(count, original_count);

	UpdateInternal(new_data, count, hashes);
}

void DistinctStatistics::Update(const Vector &new_data, idx_t count, Vector &hashes) {
	total_count += count;
	UpdateInternal(new_data, count, hashes);
}

void DistinctStatistics::UpdateInternal(const Vector &new_data, idx_t count, Vector &hashes) {
	sample_count += count;
	VectorOperations::Hash(new_data, hashes, count);
	irs::distinct::InsertValid(registers, new_data, hashes);
}

idx_t DistinctStatistics::GetCount() const {
	if (sample_count == 0 || total_count == 0) {
		return 0;
	}

	const auto s = static_cast<double>(sample_count);
	const auto n = static_cast<double>(total_count);
	const auto u = std::min(irs::distinct::Estimate(registers), s);

	// Assume this proportion of the the sampled values occurred only once
	const auto u1 = (u / s) * (u / s) * u;

	// Estimate total uniques using Good Turing Estimation
	const auto estimate = static_cast<idx_t>(std::llround(u + u1 / s * (n - s)));
	return std::min<idx_t>(estimate, total_count);
}

void DistinctStatistics::Serialize(Serializer &serializer) const {
	serializer.WriteProperty<idx_t>(100, "sample_count", sample_count);
	serializer.WriteProperty<idx_t>(101, "total_count", total_count);
	serializer.WriteProperty<idx_t>(102, "register_count", registers.size());
	serializer.WriteProperty(103, "registers", const_data_ptr_cast(registers.data()),
	                         registers.size() * sizeof(irs::distinct::Register));
}

std::unique_ptr<DistinctStatistics> DistinctStatistics::Deserialize(Deserializer &deserializer) {
	const auto sample_count = deserializer.ReadProperty<idx_t>(100, "sample_count");
	const auto total_count = deserializer.ReadProperty<idx_t>(101, "total_count");
	const auto register_count = deserializer.ReadProperty<idx_t>(102, "register_count");
	if (!std::has_single_bit(register_count) || register_count > irs::distinct::kPreciseRegisters) {
		throw SerializationException("Invalid distinct statistics: %llu registers", register_count);
	}
	auto result = std::make_unique<DistinctStatistics>(register_count);
	result->sample_count = sample_count;
	result->total_count = total_count;
	deserializer.ReadProperty(103, "registers", data_ptr_cast(result->registers.data()),
	                          register_count * sizeof(irs::distinct::Register));
	if (!irs::distinct::IsValid(result->registers)) {
		throw SerializationException("Invalid distinct statistics: a register is out of range");
	}
	return result;
}

} // namespace duckdb
