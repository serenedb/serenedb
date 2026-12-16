#include "iresearch/execution/index/index_type.hpp"
#include "iresearch/execution/index/index_type_set.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

IndexTypeSet::IndexTypeSet() {
}

optional_ptr<IndexType> IndexTypeSet::FindByName(const std::string &name) {
	absl::MutexLock g(lock);
	auto entry = functions.find(name);
	if (entry == functions.end()) {
		return nullptr;
	}
	return &entry->second;
}

void IndexTypeSet::RegisterIndexType(const IndexType &index_type) {
	absl::MutexLock g(lock);
	if (functions.find(index_type.name) != functions.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
		                ERR_MSG("Index type with name \"", index_type.name, "\" already exists!"));
	}
	functions[Identifier(index_type.name)] = index_type;
}

} // namespace duckdb
