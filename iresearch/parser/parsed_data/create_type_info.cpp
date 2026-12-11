#include "iresearch/parser/parsed_data/create_type_info.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <ranges>

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/common/logical_type_info.hpp"
#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

CreateTypeInfo::CreateTypeInfo() : CreateInfo(CatalogType::TYPE_ENTRY) {
}
CreateTypeInfo::CreateTypeInfo(string name_p, LogicalType type_p, bind_logical_type_function_t bind_function_p)
    : CreateInfo(CatalogType::TYPE_ENTRY), type(std::move(type_p)) {
	SetTypeName(Identifier(std::move(name_p)));
	if (bind_function_p) {
		constructors.AddFunction(TypeConstructor::Unchecked(GetTypeName(), bind_function_p));
	}
}
CreateTypeInfo::CreateTypeInfo(string name_p, LogicalType type_p, TypeConstructorSet constructors_p)
    : CreateInfo(CatalogType::TYPE_ENTRY), type(std::move(type_p)), constructors(std::move(constructors_p)) {
	SetTypeName(Identifier(std::move(name_p)));
}

unique_ptr<CreateInfo> CreateTypeInfo::Copy() const {
	auto result = make_uniq<CreateTypeInfo>();
	CopyProperties(*result);
	result->SetTypeName(GetTypeName());
	result->type = type;
	if (query) {
		result->query = query->Copy();
	}
	result->constructors = constructors;
	return std::move(result);
}

string CreateTypeInfo::ToString() const {
	auto result = GetCreatePrefix("TYPE");
	if (type.id() == LogicalTypeId::ENUM) {
		auto &values_insert_order = EnumType::GetValuesInsertOrder(type);
		const idx_t size = EnumType::GetSize(type);
		auto values = absl::StrJoin(std::views::iota(idx_t{0}, size), ", ", [&](string *out, idx_t i) {
			absl::StrAppend(out, SQLString::ToString(values_insert_order.GetValue(i).ToString()));
		});
		absl::StrAppend(&result, QualifiedNameToString(), " AS ENUM ( ", values, " );");
	} else if (type.id() == LogicalTypeId::INVALID) {
		// CREATE TYPE mood AS ENUM (SELECT 'happy')
		D_ASSERT(query);
		absl::StrAppend(&result, QualifiedNameToString(), " AS ENUM (", query->ToString(), ");");
	} else {
		absl::StrAppend(&result, QualifiedNameToString(), " AS ", type.ToString(), ";");
	}
	return result;
}

} // namespace duckdb
