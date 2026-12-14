//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/schema_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/catalog_versions.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/identifier.hpp"

namespace duckdb {

class SchemaInfo {
public:
	SchemaInfo(idx_t oid, Identifier name, std::shared_ptr<SchemaInfo> parent = nullptr)
	    : oid(oid), parent(std::move(parent)), versions(std::make_shared<CatalogVersions>()),
	      created_name(std::move(name)) {
	}

	const idx_t oid;
	const std::shared_ptr<SchemaInfo> parent;
	const std::shared_ptr<CatalogVersions> versions;

	Identifier Name() const {
		auto committed = versions->GetCommitted();
		return committed ? committed->name : created_name;
	}
	Identifier Name(const SnapshotView &view) const {
		auto visible = versions->GetVisible(view);
		return visible ? visible->name : Name();
	}
	std::vector<Identifier> Path() const {
		auto path = parent ? parent->Path() : std::vector<Identifier>();
		path.push_back(Name());
		return path;
	}
	std::vector<Identifier> Path(const SnapshotView &view) const {
		auto path = parent ? parent->Path(view) : std::vector<Identifier>();
		path.push_back(Name(view));
		return path;
	}
	bool HasPendingVersion() const {
		return versions->HasPending() || (parent && parent->HasPendingVersion());
	}

private:
	const Identifier created_name;
};

} // namespace duckdb
