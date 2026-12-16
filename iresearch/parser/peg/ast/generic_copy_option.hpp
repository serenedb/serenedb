#pragma once

#include "iresearch/common/string.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {

struct GenericCopyOption {
	Identifier name;
	vector<Value> children; // Default value
	unique_ptr<ParsedExpression> expression = nullptr;

	GenericCopyOption() {

	};

	GenericCopyOption(const string &name_p, const Value &value) : name(name_p) {
		children.push_back(value);
	}

	GenericCopyOption(const GenericCopyOption &other)
	    : name(other.name), children(other.children),
	      expression(other.expression ? other.expression->Copy() : nullptr) {
	}

	GenericCopyOption &operator=(const GenericCopyOption &other) {
		if (this == &other) {
			return *this;
		}

		name = other.name;
		children = other.children;
		expression = other.expression ? other.expression->Copy() : nullptr;

		return *this;
	}
	GenericCopyOption(GenericCopyOption &&other) noexcept = default;
	GenericCopyOption &operator=(GenericCopyOption &&other) noexcept = default;

	unique_ptr<ParsedExpression> GetFirstChildOrExpression() const {
		if (!children.empty()) {
			return ConstantExpression::FromValue(children[0]);
		}
		if (!expression) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("No expression in GenericCopyOption"));
		}
		return expression->Copy();
	}
};

} // namespace duckdb
