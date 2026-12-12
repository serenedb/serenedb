//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/alter_property_graph_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/alter_info.hpp"
#include "iresearch/parser/parsed_data/create_property_graph_info.hpp"

namespace duckdb {

enum class AlterPropertyGraphAction : uint8_t {
	ADD_ELEMENTS = 1,
	DROP_ELEMENTS = 2,
	ADD_LABELS = 3,
	DROP_LABEL = 4,
	ADD_PROPERTIES = 5,
	DROP_PROPERTIES = 6,
	RENAME = 7,
};

struct AlterPropertyGraphInfo : public AlterInfo {
	AlterPropertyGraphInfo(AlterPropertyGraphAction action, AlterEntryData data);

	AlterPropertyGraphAction action;
	PropertyGraphElementKind element_kind = PropertyGraphElementKind::VERTEX;
	Identifier element;
	Identifier label;
	vector<PropertyGraphElement> elements;
	vector<PropertyGraphLabel> labels;
	vector<PropertyGraphProperty> properties;
	vector<Identifier> names;
	bool cascade = false;
	Identifier new_name;
	unique_ptr<CreateInfo> definition;

	CatalogType GetCatalogType() const override {
		return CatalogType::PROPERTY_GRAPH_ENTRY;
	}
	optional_ptr<const Identifier> GetNewName() const override {
		return action == AlterPropertyGraphAction::RENAME ? &new_name : nullptr;
	}
	unique_ptr<AlterInfo> Copy() const override;
	string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

private:
	AlterPropertyGraphInfo();
};

} // namespace duckdb
