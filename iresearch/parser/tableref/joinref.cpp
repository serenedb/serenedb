#include "iresearch/parser/tableref/joinref.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <array>

#include "iresearch/common/limits.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

//! True if the join type is expressible with standard SQL JOIN syntax (e.g. INNER JOIN, LEFT JOIN).
//! Internal join types (MARK, SINGLE, ...) instead use the JOIN BY (TYPE <type>) form.
static bool JoinTypeUsesStandardSyntax(JoinType type) {
	switch (type) {
	case JoinType::INNER:
	case JoinType::LEFT:
	case JoinType::RIGHT:
	case JoinType::OUTER:
	case JoinType::SEMI:
	case JoinType::ANTI:
		return true;
	default:
		return false;
	}
}

string JoinRef::ToString() const {
	const auto type_name = magic_enum::enum_name(type);
	const auto [join_prefix, join_type, join_suffix] = [&]() -> std::array<std::string_view, 3> {
		switch (ref_type) {
		case JoinRefType::REGULAR:
			if (JoinTypeUsesStandardSyntax(type)) {
				return {"", type_name, " JOIN "};
			}
			return {"JOIN BY (TYPE ", type_name, ") "};
		case JoinRefType::NATURAL:
			return {"NATURAL ", type_name, " JOIN "};
		case JoinRefType::ASOF:
			return {"ASOF ", type_name, " JOIN "};
		case JoinRefType::CROSS:
			return {"", "", is_implicit ? ", " : "CROSS JOIN "};
		case JoinRefType::POSITIONAL:
			return {"", "", "POSITIONAL JOIN "};
		case JoinRefType::DEPENDENT:
			return {"", "", "DEPENDENT JOIN "};
		case JoinRefType::NEAREST:
			return {"", type_name, " JOIN "};
		}
		return {};
	}();
	if (ref_type == JoinRefType::NEAREST) {
		return absl::StrCat(is_implicit ? "" : "(", left->ToString(), " ", join_prefix, join_type, join_suffix,
		                    right->ToString(), nearest_approx ? " APPROX" : " EXACT", " NEAREST ", nearest_count,
		                    nearest_order_type == OrderType::DESCENDING ? " BY SIMILARITY " : " BY DISTANCE ",
		                    ranking_expression->ToString(), is_implicit ? "" : ")");
	}
	D_ASSERT(!condition || using_columns.empty());
	const bool has_using = !condition && !using_columns.empty();
	return absl::StrCat(is_implicit ? "" : "(", left->ToString(), " ", join_prefix, join_type, join_suffix,
	                    right->ToString(),
	                    condition   ? " ON ("
	                    : has_using ? " USING ("
	                                : "",
	                    condition ? condition->ToString() : string(),
	                    has_using ? absl::StrJoin(using_columns, ", ", SQLIdentifierFormatter()) : string(),
	                    condition || has_using ? ")" : "", is_implicit ? "" : ")");
}

bool JoinRef::Equals(const TableRef &other_p) const {
	if (!TableRef::Equals(other_p)) {
		return false;
	}
	auto &other = other_p.Cast<JoinRef>();
	if (using_columns.size() != other.using_columns.size()) {
		return false;
	}
	for (idx_t i = 0; i < using_columns.size(); i++) {
		if (using_columns[i] != other.using_columns[i]) {
			return false;
		}
	}
	if (nearest_count != other.nearest_count || nearest_order_type != other.nearest_order_type ||
	    nearest_approx != other.nearest_approx) {
		return false;
	}
	return left->Equals(*other.left) && right->Equals(*other.right) &&
	       ParsedExpression::Equals(condition, other.condition) &&
	       ParsedExpression::Equals(ranking_expression, other.ranking_expression) && type == other.type;
}

unique_ptr<TableRef> JoinRef::Copy() {
	StackDepth::Check();
	auto copy = make_uniq<JoinRef>(ref_type);
	copy->left = left->Copy();
	copy->right = right->Copy();
	if (condition) {
		copy->condition = condition->Copy();
	}
	copy->type = type;
	copy->ref_type = ref_type;
	copy->alias = alias;
	copy->using_columns = using_columns;
	copy->delim_flipped = delim_flipped;
	for (auto &col : duplicate_eliminated_columns) {
		copy->duplicate_eliminated_columns.emplace_back(col->Copy());
	}
	copy->is_implicit = is_implicit;
	if (ranking_expression) {
		copy->ranking_expression = ranking_expression->Copy();
	}
	copy->nearest_count = nearest_count;
	copy->nearest_order_type = nearest_order_type;
	copy->nearest_approx = nearest_approx;
	return std::move(copy);
}

JoinRefType JoinRef::SerializedRefType(Serializer &serializer) const {
	// The NEAREST properties are only written from v2.0.0 onwards - rather than silently dropping them (and turning
	// the join into something else entirely), refuse to serialize to an older storage version
	if (ref_type == JoinRefType::NEAREST && !serializer.ShouldSerialize(StorageVersion::V2_0_0)) {
		throw SerializationException(
		    "Cannot serialize a NEAREST BY join to storage version \"%s\" - NEAREST BY requires storage version "
		    "\"v2.0.0\" or newer",
		    serializer.GetOptions().storage_compatibility.duckdb_version);
	}
	return ref_type;
}

} // namespace duckdb
