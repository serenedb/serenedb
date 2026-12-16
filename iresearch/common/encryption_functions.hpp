//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/encryption_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/helper.hpp"
#include "iresearch/common/encryption_types.hpp"
#include "iresearch/common/serializer/memory_stream.hpp"

namespace duckdb {

class AdditionalAuthenticatedData {
public:
	explicit AdditionalAuthenticatedData(irs::TrackedAllocator<> allocator)
	    : additional_authenticated_data(std::make_unique<MemoryStream>(allocator, INITIAL_AAD_CAPACITY)) {
	}
	virtual ~AdditionalAuthenticatedData();

public:
	template <typename T>
	void WriteData(const T &val) {
		additional_authenticated_data->WriteData(reinterpret_cast<const_data_ptr_t>(&val), sizeof(val));
	}

public:
	void WriteStringData(const std::string &val) const;
	data_ptr_t data() const;
	idx_t size() const;

private:
	static constexpr uint32_t INITIAL_AAD_CAPACITY = 32;

protected:
	std::unique_ptr<MemoryStream> additional_authenticated_data;
};

} // namespace duckdb
