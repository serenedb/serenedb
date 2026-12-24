#include "iresearch/parser/column_definition.hpp"
#include <absl/strings/str_cat.h>
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/logical_type_info.hpp"

namespace duckdb {

ColumnDefinition::ColumnDefinition(Identifier name_p, LogicalType type_p)
    : name(std::move(name_p)), type(std::move(type_p)) {
}

ColumnDefinition::ColumnDefinition(Identifier name_p, LogicalType type_p, std::unique_ptr<ParsedExpression> expression,
                                   TableColumnType category)
    : name(std::move(name_p)), type(std::move(type_p)), category(category), expression(std::move(expression)) {
}

ColumnDefinition ColumnDefinition::Copy() const {
	ColumnDefinition copy(name, type);
	copy.oid = oid;
	copy.storage_oid = storage_oid;
	copy.catalog_oid = catalog_oid;
	copy.expression = expression ? expression->Copy() : nullptr;
	copy.compression_type = compression_type;
	copy.compression_level = compression_level;
	copy.category = category;
	copy.comment = comment;
	copy.tags = tags;
	copy.acl = acl;
	return copy;
}

const ParsedExpression &ColumnDefinition::DefaultValue() const {
	if (!HasDefaultValue()) {
		if (Generated()) {
			throw InternalException("Calling DefaultValue() on a generated column");
		}
		throw InternalException("DefaultValue() called on a column without a default value");
	}
	return *expression;
}

ParsedExpression &ColumnDefinition::DefaultValueMutable() {
	D_ASSERT(HasDefaultValue());
	return *expression;
}

bool ColumnDefinition::HasDefaultValue() const {
	return category == TableColumnType::STANDARD && expression;
}

void ColumnDefinition::SetRemoteDefault(std::string sql) {
	expression = sql.empty() ? nullptr : ConstantExpression::String(std::move(sql));
	category = TableColumnType::REMOTE_DEFAULT;
}

Value ColumnDefinition::DefaultSQL() const {
	if (!expression) {
		return Value();
	}
	if (category == TableColumnType::REMOTE_DEFAULT) {
		return expression->Cast<ConstantExpression>().GetLiteral().ToValue();
	}
	return Value(expression->ToString());
}

void ColumnDefinition::SetDefaultValue(std::unique_ptr<ParsedExpression> default_value) {
	if (Generated()) {
		throw InternalException("Calling SetDefaultValue() on a generated column");
	}
	category = TableColumnType::STANDARD;
	expression = std::move(default_value);
}

const LogicalType &ColumnDefinition::Type() const {
	return type;
}

LogicalType &ColumnDefinition::TypeMutable() {
	return type;
}

void ColumnDefinition::SetType(const LogicalType &type) {
	this->type = type;
}

const Identifier &ColumnDefinition::Name() const {
	return name;
}
void ColumnDefinition::SetName(const Identifier &name) {
	this->name = name;
}

const Value &ColumnDefinition::Comment() const {
	return comment;
}

void ColumnDefinition::SetComment(const Value &comment) {
	this->comment = comment;
}

const std::vector<AclItem> &ColumnDefinition::Acl() const {
	return acl;
}

void ColumnDefinition::SetAcl(std::vector<AclItem> new_acl) {
	acl = std::move(new_acl);
}

const InsertionOrderPreservingMap<std::string> &ColumnDefinition::Tags() const {
	return tags;
}

const duckdb::CompressionType &ColumnDefinition::CompressionType() const {
	return compression_type;
}

void ColumnDefinition::SetCompressionType(duckdb::CompressionType compression_type) {
	this->compression_type = compression_type;
}

uint8_t ColumnDefinition::CompressionLevel() const {
	return compression_level;
}

void ColumnDefinition::SetCompressionLevel(uint8_t compression_level) {
	this->compression_level = compression_level;
}

const storage_t &ColumnDefinition::StorageOid() const {
	return storage_oid;
}

LogicalIndex ColumnDefinition::Logical() const {
	return LogicalIndex(oid);
}

PhysicalIndex ColumnDefinition::Physical() const {
	return PhysicalIndex(storage_oid);
}

void ColumnDefinition::SetStorageOid(storage_t storage_oid) {
	this->storage_oid = storage_oid;
}

const column_t &ColumnDefinition::Oid() const {
	return oid;
}

void ColumnDefinition::SetOid(column_t oid) {
	this->oid = oid;
}

const TableColumnType &ColumnDefinition::Category() const {
	return category;
}

bool ColumnDefinition::Generated() const {
	return category == TableColumnType::GENERATED_VIRTUAL || category == TableColumnType::GENERATED_STORED;
}

std::string ColumnDefinition::ToSQLString() const {
	auto &column_type = Type();
	auto &type_info = column_type.GetTypeInfo();
	std::string_view collation;
	if (type_info.type == LogicalTypeInfoType::STRING_TYPE_INFO) {
		collation = type_info.Cast<StringTypeInfo>().collation;
	}
	const bool generated = Generated();
	std::string generated_sql;
	if (generated) {
		std::reference_wrapper<const ParsedExpression> generated_expression = GeneratedExpression();
		if (column_type.id() != LogicalTypeId::ANY) {
			// We artificially add a cast if the type is specified, need to strip it
			auto &expr = generated_expression.get();
			D_ASSERT(expr.GetExpressionType() == ExpressionType::OPERATOR_CAST);
			auto &cast_expr = expr.Cast<CastExpression>();
			generated_expression = cast_expr.Child();
		}
		generated_sql = generated_expression.get().ToString();
	}
	const bool has_default = !generated && HasDefaultValue();
	const bool has_compression = CompressionType() != CompressionType::COMPRESSION_AUTO;
	const bool has_level = has_compression && compression_level != 0;
	return absl::StrCat(
	    SQLIdentifier::ToString(Name()), " ",
	    column_type.id() != LogicalTypeId::ANY ? TypeExpression::ToSQL(column_type) : std::string(),
	    collation.empty() ? "" : " COLLATE ",
	    collation.empty() ? std::string() : SQLIdentifier::ToString(collation),
	    generated ? " GENERATED ALWAYS AS(" : "", generated_sql,
	    generated ? ")" : "", generated && category == TableColumnType::GENERATED_STORED ? " STORED" : "",
	    has_default ? " DEFAULT(" : "", has_default ? DefaultValue().ToString() : std::string(), has_default ? ")" : "",
	    has_compression ? " USING COMPRESSION " : "",
	    has_compression ? CompressionTypeToString(CompressionType()) : std::string_view(),
	    has_level ? "(compression_level = " : "",
	    has_level ? absl::StrCat(compression_level) : std::string_view(), has_level ? ")" : "");
}

//===--------------------------------------------------------------------===//
// Generated Columns (VIRTUAL)
//===--------------------------------------------------------------------===//

static void InnerGetListOfDependencies(ParsedExpression &expr, std::vector<std::string> &dependencies) {
	if (expr.GetExpressionType() == ExpressionType::COLUMN_REF) {
		auto &columnref = expr.Cast<ColumnRefExpression>();
		auto &name = columnref.GetColumnName();
		dependencies.emplace_back(name);
	}
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		if (expr.GetExpressionType() == ExpressionType::LAMBDA) {
			throw NotImplementedException("Lambda functions are currently not supported in generated columns.");
		}
		InnerGetListOfDependencies((ParsedExpression &)child, dependencies);
	});
}

void ColumnDefinition::GetListOfDependencies(std::vector<std::string> &dependencies) const {
	D_ASSERT(Generated());
	InnerGetListOfDependencies(*expression, dependencies);
}

Identifier ColumnDefinition::GetName() const {
	return name;
}

LogicalType ColumnDefinition::GetType() const {
	return type;
}

void ColumnDefinition::ChangeGeneratedExpressionType(const LogicalType &type) {
	D_ASSERT(Generated());
	// First time the type is set, add a cast around the expression
	D_ASSERT(this->type.id() == LogicalTypeId::ANY);
	expression = std::make_unique<CastExpression>(type, std::move(expression));
	// Every generated expression should be wrapped in a cast on creation
	// D_ASSERT(generated_expression->type == ExpressionType::OPERATOR_CAST);
	// auto &cast_expr = generated_expression->Cast<CastExpression>();
	// auto base_expr = std::move(cast_expr.child);
	// generated_expression = make_uniq_base<ParsedExpression, CastExpression>(type, std::move(base_expr));
}

const ParsedExpression &ColumnDefinition::GeneratedExpression() const {
	D_ASSERT(Generated());
	return *expression;
}

ParsedExpression &ColumnDefinition::GeneratedExpressionMutable() {
	D_ASSERT(Generated());
	return *expression;
}

} // namespace duckdb
