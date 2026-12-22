#include "server/execution/scan/dummy_scan.hpp"
#include "iresearch/vector/flat.hpp"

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
