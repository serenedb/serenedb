#include "iresearch/execution/index/index_type.hpp"
#include "iresearch/execution/index/index_type_set.hpp"
#include "iresearch/common/exception/catalog_exception.hpp"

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
		throw CatalogException("Index type with name \"%s\" already exists!", index_type.name.c_str());
	}
	functions[Identifier(index_type.name)] = index_type;
}

} // namespace duckdb
