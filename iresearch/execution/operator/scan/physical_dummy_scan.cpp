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

#include "iresearch/execution/operator/scan/physical_dummy_scan.hpp"
#include "iresearch/common/vector/flat_vector.hpp"

namespace duckdb {

SourceResultType PhysicalDummyScan::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                    OperatorSourceInput &input) const {
	// return a single row on the first call to the dummy scan
	for (auto &vector : chunk.data) {
		FlatVector::SetNull(vector, 0, true);
	}
	FlatVector::SetSize(chunk.data[0], 1);

	return SourceResultType::FINISHED;
}

} // namespace duckdb
