#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"

namespace duckdb {

BoundStatement Binder::Bind(EmptyTableRef &ref) {
	BoundStatement result;
	result.plan = std::make_unique<LogicalDummyScan>(GenerateTableIndex());
	return result;
}

} // namespace duckdb
