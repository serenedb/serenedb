#pragma once

#include <string>
#include "iresearch/common/types/value.hpp"

namespace duckdb {

class Serializer;
class Deserializer;

struct LogicalTypeModifier {
public:
	explicit LogicalTypeModifier(Value value_p) : value(std::move(value_p)) {
	}
	std::string ToString() const {
		return label.empty() ? value.ToString() : label;
	}

public:
	Value value;
	std::string label;

	void Serialize(Serializer &serializer) const;
	static LogicalTypeModifier Deserialize(Deserializer &source);
};

struct ExtensionTypeInfo {
	static constexpr const char *CATALOG_OID_PROPERTY = "catalog_oid";

	std::vector<LogicalTypeModifier> modifiers;
	irs::containers::NodeHashMap<std::string, Value> properties;

public:
	void Serialize(Serializer &serializer) const;
	static std::unique_ptr<ExtensionTypeInfo> Deserialize(Deserializer &source);
	static bool Equals(optional_ptr<ExtensionTypeInfo> rhs, optional_ptr<ExtensionTypeInfo> lhs);
};

} // namespace duckdb
