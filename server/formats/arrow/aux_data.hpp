//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/types/arrow_aux_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/vector/buffer.hpp"
#include "server/formats/arrow/wrapper.hpp"

namespace duckdb {

struct ArrowAuxiliaryData : public AuxiliaryDataHolder {
	explicit ArrowAuxiliaryData(std::shared_ptr<ArrowArrayWrapper> arrow_array_p) : arrow_array(std::move(arrow_array_p)) {
	}
	~ArrowAuxiliaryData() override {
	}

	std::shared_ptr<ArrowArrayWrapper> arrow_array;
};

} // namespace duckdb
