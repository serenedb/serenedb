#include "iresearch/parser/tableref/emptytableref.hpp"

namespace duckdb {

std::string EmptyTableRef::ToString() const {
	return "";
}

bool EmptyTableRef::Equals(const TableRef &other) const {
	return TableRef::Equals(other);
}

std::unique_ptr<TableRef> EmptyTableRef::Copy() {
	auto copy = std::make_unique<EmptyTableRef>();
	CopyProperties(*copy);
	return std::move(copy);
}

} // namespace duckdb
