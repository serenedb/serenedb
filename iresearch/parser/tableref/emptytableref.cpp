#include "iresearch/parser/tableref/emptytableref.hpp"

namespace duckdb {

std::string EmptyTableRef::ToString() const {
	return "";
}

bool EmptyTableRef::Equals(const TableRef &other) const {
	return TableRef::Equals(other);
}

std::unique_ptr<TableRef> EmptyTableRef::Copy() {
	return std::make_unique<EmptyTableRef>();
}

} // namespace duckdb
