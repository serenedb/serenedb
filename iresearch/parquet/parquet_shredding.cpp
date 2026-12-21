#include "iresearch/parquet/parquet_shredding.hpp"

#include <utility>
#include <vector>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/helper.hpp"

namespace duckdb {
class ClientContext;

ChildShreddingTypes::ChildShreddingTypes() : types(std::make_unique<irs::containers::NodeHashMap<std::string, ShreddingType>>()) {
}

ChildShreddingTypes ChildShreddingTypes::Copy() const {
	ChildShreddingTypes result;
	for (const auto &type : *types) {
		result.types->emplace(type.first, type.second.Copy());
	}
	return result;
}

ShreddingType::ShreddingType() : set(false) {
}

ShreddingType::ShreddingType(const LogicalType &type) : set(true), type(type) {
}

bool ShreddingType::operator==(const ShreddingType &other) const {
	if (set != other.set) {
		return false;
	}
	if (set && type != other.type) {
		return false;
	}
	if (!children.types && !other.children.types) {
		return true;
	}
	if (!children.types || !other.children.types) {
		return false;
	}
	auto &a_children = *children.types;
	auto &b_children = *other.children.types;
	if (a_children.size() != b_children.size()) {
		return false;
	}
	for (auto a_it = a_children.begin(); a_it != a_children.end(); ++a_it) {
		auto &a_name = a_it->first;
		auto b_it = b_children.find(a_name);
		if (b_it == b_children.end()) {
			return false;
		}

		auto &a_child = a_it->second;
		auto &b_child = b_it->second;
		if (!(a_child == b_child)) {
			return false;
		}
	}
	return true;
}

ShreddingType ShreddingType::Copy() const {
	auto result = set ? ShreddingType(type) : ShreddingType();
	result.children = children.Copy();
	return result;
}

static ShreddingType ConvertShreddingTypeRecursive(const LogicalType &type) {
	if (type.id() == LogicalTypeId::VARIANT) {
		return ShreddingType(LogicalType(LogicalTypeId::ANY));
	}
	if (!type.IsNested()) {
		return ShreddingType(type);
	}

	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::LIST: {
		ShreddingType res(type);
		for (auto &entry : LogicalType::GetNamedChildTypes(type)) {
			res.AddChild(entry.first, ConvertShreddingTypeRecursive(entry.second));
		}
		return res;
	}
	default:
		break;
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
	                ERR_MSG("VARIANT can only be shredded on LIST/STRUCT/ANY/non-nested type, not ", type.ToString()));
}

void ShreddingType::AddChild(const Identifier &name, ShreddingType &&child) {
	children.types->emplace(name, std::move(child));
}

optional_ptr<const ShreddingType> ShreddingType::GetChild(const Identifier &name) const {
	auto it = children.types->find(name.GetIdentifierName());
	if (it == children.types->end()) {
		return nullptr;
	}
	return it->second;
}

ShreddingType ShreddingType::GetShreddingTypes(const Value &val, ClientContext &context) {
	if (val.type().id() != LogicalTypeId::VARCHAR) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("SHREDDING value should be of type VARCHAR, a stringified type to use for the column"));
	}
	auto type_str = val.GetValue<std::string>();
	auto logical_type = TransformStringToLogicalType(type_str, context);

	return ConvertShreddingTypeRecursive(logical_type);
}

} // namespace duckdb
