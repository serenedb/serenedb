//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/type_visitor.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/types.hpp"

#include <optional>

namespace duckdb {

struct TypeVisitor {
	template <class F>
	static bool Contains(const LogicalType &type, F &&predicate);

	static bool Contains(const LogicalType &type, LogicalTypeId type_id);

	template <class F>
	static LogicalType VisitReplace(const LogicalType &type, F &&func);

	template <class F>
	static LogicalType Replace(const LogicalType &type, F &&func);

private:
	template <class F>
	static LogicalType ReplaceChildren(const LogicalType &type, F &&func);
};

template <class F>
inline LogicalType TypeVisitor::ReplaceChildren(const LogicalType &type, F &&func) {
	if (!type.HasParameters()) {
		return type;
	}
	const auto replace = [&](child_list_t<LogicalType> children) {
		for (auto &child : children) {
			child.second = func(child.second);
		}
		return children;
	};
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
		return LogicalType::STRUCT(replace(StructType::GetChildTypes(type)));
	case LogicalTypeId::TUPLE:
		return LogicalType::TUPLE(replace(StructType::GetChildTypes(type)));
	case LogicalTypeId::UNION:
		return LogicalType::UNION(replace(UnionType::CopyMemberTypes(type)));
	case LogicalTypeId::LIST:
		return LogicalType::LIST(func(ListType::GetChildType(type)));
	case LogicalTypeId::ARRAY:
		return LogicalType::ARRAY(func(ArrayType::GetChildType(type)), ArrayType::GetSize(type));
	case LogicalTypeId::MAP:
		return LogicalType::MAP(func(MapType::KeyType(type)), func(MapType::ValueType(type)));
	default:
		return type;
	}
}

template <class F>
inline LogicalType TypeVisitor::VisitReplace(const LogicalType &type, F &&func) {
	return func(ReplaceChildren(type, [&](const LogicalType &child) { return VisitReplace(child, func); }));
}

template <class F>
inline LogicalType TypeVisitor::Replace(const LogicalType &type, F &&func) {
	if (std::optional<LogicalType> replacement = func(type)) {
		return std::move(*replacement);
	}
	bool changed = false;
	auto result = ReplaceChildren(type, [&](const LogicalType &child) {
		auto replaced = Replace(child, func);
		changed = changed || replaced != child;
		return replaced;
	});
	return changed ? result : type;
}

template <class F>
inline bool TypeVisitor::Contains(const LogicalType &type, F &&predicate) {
	if (predicate(type)) {
		return true;
	}
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		if (!type.HasParameters()) {
			return false;
		}
		for (const auto &child : StructType::GetChildTypes(type)) {
			if (Contains(child.second, predicate)) {
				return true;
			}
		}
		return false;
	}
	case LogicalTypeId::UNION:
		if (!type.HasParameters()) {
			return false;
		}
		for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
			if (Contains(UnionType::GetMemberType(type, i), predicate)) {
				return true;
			}
		}
		return false;
	case LogicalTypeId::LIST:
		if (!type.HasParameters()) {
			return false;
		}
		return Contains(ListType::GetChildType(type), predicate);
	case LogicalTypeId::ARRAY:
		if (!type.HasParameters()) {
			return false;
		}
		return Contains(ArrayType::GetChildType(type), predicate);
	case LogicalTypeId::MAP:
		if (!type.HasParameters()) {
			return false;
		}
		return Contains(MapType::KeyType(type), predicate) || Contains(MapType::ValueType(type), predicate);
	default:
		return false;
	}
}

inline bool TypeVisitor::Contains(const LogicalType &type, LogicalTypeId type_id) {
	return Contains(type, [&](const LogicalType &ty) { return ty.id() == type_id; });
}

} // namespace duckdb
