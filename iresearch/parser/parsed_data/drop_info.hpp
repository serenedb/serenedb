//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/drop_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/parser/parsed_data/extra_drop_info.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"

namespace duckdb {
struct ExtraDropInfo;

struct DropInfo : public ParseInfo, public RoutineReference {
public:
	static constexpr const ParseInfoType TYPE = ParseInfoType::DROP_INFO;

public:
	DropInfo();
	DropInfo(const DropInfo &info);

	//! The catalog type to drop
	CatalogType type;
	//! Ignore if the entry does not exist instead of failing
	OnEntryNotFound if_not_found = OnEntryNotFound::THROW_EXCEPTION;
	//! Cascade drop (drop all dependents instead of throwing an error if there
	//! are any)
	bool cascade = false;
	//! Allow dropping of internal system entries
	bool allow_drop_internal = false;
	//! Whether this is DROP PROCEDURE (vs DROP FUNCTION)
	bool is_procedure = false;
	bool is_routine = false;
	bool is_macro = false;
	bool is_domain = false;
	std::vector<ObjectReference> objects;
	std::vector<ObjectReference> skipped;

	//! Extra info related to this drop
	std::unique_ptr<ExtraDropInfo> extra_drop_info;

public:
	const QualifiedName &GetQualifiedName() const {
		return qualified_name;
	}
	QualifiedName &GetQualifiedNameMutable() {
		return qualified_name;
	}
	void SetQualifiedName(QualifiedName name) {
		qualified_name = std::move(name);
	}
	void SetQualifiedName(Identifier catalog, Identifier schema, Identifier name) {
		qualified_name = QualifiedName(std::move(catalog), std::move(schema), std::move(name));
	}
	void SetName(Identifier name) {
		qualified_name = qualified_name.WithName(std::move(name));
	}
	void SetSchema(Identifier schema) {
		qualified_name = QualifiedName(qualified_name.Catalog(), std::move(schema), qualified_name.Name());
	}
	void SetCatalog(Identifier catalog) {
		qualified_name = qualified_name.WithCatalog(std::move(catalog));
	}

public:
	virtual std::unique_ptr<DropInfo> Copy() const;
	std::string ToString() const;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParseInfo> Deserialize(Deserializer &deserializer);

private:
	//! Qualified name of the entry to drop (catalog.schema.name)
	QualifiedName qualified_name;
};

} // namespace duckdb
