#include "server/parser/tableref/empty.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/operator/dummy_scan.hpp"

namespace duckdb {

BoundStatement Binder::Bind(EmptyTableRef &ref) {
	BoundStatement result;
	result.plan = std::make_unique<LogicalDummyScan>(GenerateTableIndex());
	return result;
}

} // namespace duckdb
