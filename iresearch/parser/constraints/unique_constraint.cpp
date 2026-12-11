#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/enums/index_constraint_type.hpp"

namespace duckdb {

UniqueConstraint::UniqueConstraint()
    : Constraint(ConstraintType::UNIQUE), index(DConstants::INVALID_INDEX), is_primary_key(false),
      check_mode(ConstraintCheckMode::DEFAULT) {
}

UniqueConstraint::UniqueConstraint(const LogicalIndex index, const bool is_primary_key, ConstraintCheckMode check_mode)
    : Constraint(ConstraintType::UNIQUE), index(index), is_primary_key(is_primary_key), check_mode(check_mode) {
}

UniqueConstraint::UniqueConstraint(const LogicalIndex index, Identifier column_name_p, const bool is_primary_key,
                                   ConstraintCheckMode check_mode)
    : UniqueConstraint(index, is_primary_key, check_mode) {
	columns.emplace_back(std::move(column_name_p));
}

UniqueConstraint::UniqueConstraint(vector<Identifier> columns, const bool is_primary_key,
                                   ConstraintCheckMode check_mode)
    : Constraint(ConstraintType::UNIQUE), index(DConstants::INVALID_INDEX), columns(std::move(columns)),
      is_primary_key(is_primary_key), check_mode(check_mode) {
}

string UniqueConstraint::ToString() const {
	const bool has_check_mode = check_mode != ConstraintCheckMode::DEFAULT;
	return absl::StrCat(is_primary_key ? "PRIMARY KEY(" : "UNIQUE(",
	                    absl::StrJoin(columns, ", ",
	                                  [](std::string *out, const Identifier &column) {
		                                  out->append(SQLIdentifier::ToString(column));
	                                  }),
	                    ")", has_check_mode ? " " : "",
	                    has_check_mode ? magic_enum::enum_name(check_mode) : std::string_view());
}

unique_ptr<Constraint> UniqueConstraint::Copy() const {
	return make_uniq<UniqueConstraint>(*this);
}

bool UniqueConstraint::Equals(const Constraint &other) const {
	if (!Constraint::Equals(other)) {
		return false;
	}
	auto &unique = other.Cast<UniqueConstraint>();
	return columns == unique.columns && is_primary_key == unique.is_primary_key && check_mode == unique.check_mode;
}

bool UniqueConstraint::IsPrimaryKey() const {
	return is_primary_key;
}

bool UniqueConstraint::IsDeferred() const {
	return check_mode == ConstraintCheckMode::DEFERRED;
}

IndexConstraintType UniqueConstraint::GetIndexConstraintType() const {
	return IsPrimaryKey() ? IndexConstraintType::PRIMARY : IndexConstraintType::UNIQUE;
}

bool UniqueConstraint::HasIndex() const {
	return index.index != DConstants::INVALID_INDEX;
}

LogicalIndex UniqueConstraint::GetIndex() const {
	if (!HasIndex()) {
		throw InternalException("UniqueConstraint::GetIndex called on a unique constraint without an index");
	}
	return index;
}

void UniqueConstraint::SetIndex(const LogicalIndex new_index) {
	D_ASSERT(new_index.index != DConstants::INVALID_INDEX);
	index = new_index;
}

const vector<Identifier> &UniqueConstraint::GetColumnNames() const {
	D_ASSERT(!columns.empty());
	return columns;
}

vector<Identifier> &UniqueConstraint::GetColumnNamesMutable() {
	D_ASSERT(!columns.empty());
	return columns;
}

vector<LogicalIndex> UniqueConstraint::GetLogicalIndexes(const ColumnList &column_list) const {
	if (HasIndex()) {
		return {GetIndex()};
	}

	vector<LogicalIndex> indexes;
	for (auto &col_name : GetColumnNames()) {
		D_ASSERT(column_list.ColumnExists(col_name));
		auto &col = column_list.GetColumn(col_name);
		D_ASSERT(!col.Generated());
		indexes.push_back(col.Logical());
	}
	return indexes;
}

Identifier UniqueConstraint::GetName(const Identifier &table_name) const {
	auto name =
	    absl::StrCat(magic_enum::enum_name(GetIndexConstraintType()), "_", table_name.GetIdentifierName());
	for (const auto &column_name : GetColumnNames()) {
		absl::StrAppend(&name, "_", column_name.GetIdentifierName());
	}
	return Identifier(std::move(name));
}

} // namespace duckdb
