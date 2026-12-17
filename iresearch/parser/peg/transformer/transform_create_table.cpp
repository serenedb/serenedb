#include <absl/strings/ascii.h>
#include <absl/strings/str_join.h>

#include "iresearch/parser/peg/ast/column_constraint_entry.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/peg/ast/column_constraints.hpp"
#include "iresearch/parser/peg/ast/column_elements.hpp"
#include "iresearch/parser/peg/ast/create_table_column_element.hpp"
#include "iresearch/parser/peg/ast/create_table_definition.hpp"
#include "iresearch/parser/peg/ast/generated_column_definition.hpp"
#include "iresearch/parser/peg/ast/key_actions.hpp"
#include "iresearch/parser/peg/ast/partition_sorted_options.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/constraints/check_constraint.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/parser/parsed_data/create_secret_info.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/cast_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformCreateStatement(PEGTransformer &transformer, const std::optional<bool> &or_replace,
                                                const std::optional<SecretPersistType> &temporary,
                                                std::unique_ptr<CreateStatement> create_statement_variation) {
	auto result = std::move(create_statement_variation);
	auto &conflict_policy = result->info->on_conflict;
	if (or_replace) {
		if (conflict_policy == OnCreateConflict::IGNORE_ON_CONFLICT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Cannot specify both OR REPLACE and IF NOT EXISTS within single create statement"));
		}
		conflict_policy = OnCreateConflict::REPLACE_ON_CONFLICT;
	}
	if (result->info->type == CatalogType::SECRET_ENTRY) {
		auto &secret_info = result->info->Cast<CreateSecretInfo>();
		secret_info.persist_type = temporary ? *temporary : SecretPersistType::DEFAULT;
	}
	result->info->temporary = temporary && *temporary == SecretPersistType::TEMPORARY;
	if (result->info->temporary) {
		// the grammar allows TEMPORARY in front of every create variation - reject it where the entry does not
		// carry a user-supplied flag, but derives one from the table it belongs to
		switch (result->info->type) {
		case CatalogType::INDEX_ENTRY:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Temporary indexes are not supported"));
		case CatalogType::TRIGGER_ENTRY:
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Temporary triggers are not supported"));
		default:
			break;
		}
	}
	return std::move(result);
}

SecretPersistType PEGTransformerFactory::TransformPersistent(PEGTransformer &transformer) {
	return SecretPersistType::PERSISTENT;
}

SecretPersistType PEGTransformerFactory::TransformTempPersistent(PEGTransformer &transformer) {
	return SecretPersistType::TEMPORARY;
}

SecretPersistType PEGTransformerFactory::TransformTemporaryPersistent(PEGTransformer &transformer) {
	return SecretPersistType::TEMPORARY;
}

std::unique_ptr<CreateStatement> PEGTransformerFactory::TransformCreateTableStmt(
    PEGTransformer &transformer, const std::optional<bool> &if_not_exists, const QualifiedName &qualified_name,
    CreateTableDefinition create_table_definition, const std::optional<bool> &commit_action,
    const std::optional<Identifier> &tablespace_clause) {
	auto result = std::make_unique<CreateStatement>();
	if (qualified_name.Name().empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Empty table name not supported"));
	}
	auto info = std::make_unique<CreateTableInfo>(qualified_name);
	if (tablespace_clause) {
		info->tablespace = *tablespace_clause;
	} else if (create_table_definition.tablespace) {
		info->tablespace = *create_table_definition.tablespace;
	}

	info->on_conflict = if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
	if (!create_table_definition.null_conflict_columns.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("conflicting NULL/NOT NULL declarations for column \"",
		                        create_table_definition.null_conflict_columns.front(), "\" of table ",
		                        SQLQuotedIdentifier::ToString(qualified_name.Name())));
	}
	if (!create_table_definition.duplicate_default_columns.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("multiple default values specified for column \"",
		                        create_table_definition.duplicate_default_columns.front(), "\" of table ",
		                        SQLQuotedIdentifier::ToString(qualified_name.Name())));
	}
	info->query = std::move(create_table_definition.select_statement);
	info->columns = std::move(create_table_definition.columns);
	info->constraints = std::move(create_table_definition.constraints);
	info->partition_keys = std::move(create_table_definition.partition_keys);
	info->sort_keys = std::move(create_table_definition.sort_keys);
	info->options = std::move(create_table_definition.options);
	info->serial_columns = std::move(create_table_definition.serial_columns);

	result->info = std::move(info);
	return result;
}

CreateTableDefinition
PEGTransformerFactory::TransformCreateTableAs(PEGTransformer &transformer, std::optional<ColumnList> identifier_list,
                                              std::optional<PartitionSortedOptions> partition_sorted_options,
                                              std::optional<case_insensitive_map_t<std::unique_ptr<ParsedExpression>>> with_list,
                                              const std::optional<Identifier> &tablespace_clause,
                                              std::unique_ptr<SQLStatement> statement, const std::optional<bool> &with_data) {
	CreateTableDefinition result;
	result.tablespace = tablespace_clause;
	if (identifier_list) {
		result.columns = std::move(*identifier_list);
	}
	if (partition_sorted_options) {
		result.partition_keys = std::move(partition_sorted_options->partition_keys);
		result.sort_keys = std::move(partition_sorted_options->sort_keys);
	}
	if (with_list) {
		result.options = std::move(*with_list);
	}
	if (statement->type != StatementType::SELECT_STATEMENT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("CREATE TABLE AS requires a SELECT clause"));
	}
	result.select_statement = irs::utils::downCast<SelectStatement>(std::move(statement));
	if (with_data && *with_data) {
		auto limit_modifier = std::make_unique<LimitModifier>();
		limit_modifier->limit = ConstantExpression::Integer(0);
		result.select_statement->node->modifiers.push_back(std::move(limit_modifier));
	}
	return result;
}

ColumnList PEGTransformerFactory::TransformIdentifierList(PEGTransformer &transformer,
                                                          const std::vector<Identifier> &identifier) {
	ColumnList result(false, true);
	for (auto &name : identifier) {
		result.AddColumn(ColumnDefinition(name, LogicalType::UNKNOWN));
	}
	return result;
}

CreateTableDefinition PEGTransformerFactory::TransformCreateColumnList(
    PEGTransformer &transformer, std::optional<ColumnElements> create_table_column_list,
    std::optional<PartitionSortedOptions> partition_sorted_options,
    std::optional<case_insensitive_map_t<std::unique_ptr<ParsedExpression>>> with_list) {
	// PG-compat: allow `CREATE TABLE t()` with no columns. Indexes /
	// constraints can attach later; the binder's "at least one physical
	// column" check is also relaxed.
	CreateTableDefinition result;
	if (create_table_column_list) {
		result.columns = std::move(create_table_column_list->columns);
		result.constraints = std::move(create_table_column_list->constraints);
		result.null_conflict_columns = std::move(create_table_column_list->null_conflict_columns);
		result.duplicate_default_columns = std::move(create_table_column_list->duplicate_default_columns);
		result.serial_columns = std::move(create_table_column_list->serial_columns);
	}
	if (partition_sorted_options) {
		result.partition_keys = std::move(partition_sorted_options->partition_keys);
		result.sort_keys = std::move(partition_sorted_options->sort_keys);
	}
	if (with_list) {
		result.options = std::move(*with_list);
	}
	return result;
}

bool PEGTransformerFactory::TransformOrReplace(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformIfNotExists(PEGTransformer &transformer) {
	return true;
}

ColumnElements
PEGTransformerFactory::TransformCreateTableColumnList(PEGTransformer &transformer,
                                                      std::vector<CreateTableColumnElement> create_table_column_element) {
	ColumnElements result;
	for (auto &column_element : create_table_column_element) {
		if (column_element.column_definition) {
			auto &column_result = *column_element.column_definition;
			auto column_index = LogicalIndex(result.columns.LogicalColumnCount());
			if (column_result.has_explicit_null && (column_result.has_not_null || column_result.has_primary_key)) {
				result.null_conflict_columns.push_back(column_result.column_definition.GetName().GetIdentifierName());
			}
			if (column_result.has_duplicate_default) {
				result.duplicate_default_columns.push_back(
				    column_result.column_definition.GetName().GetIdentifierName());
			}
			for (auto &constraint : column_result.constraints) {
				result.constraints.push_back(std::move(constraint));
			}
			for (auto &constraint_type : column_result.constraint_types) {
				std::unique_ptr<Constraint> made;
				if (constraint_type.type == ConstraintType::NOT_NULL) {
					made = std::make_unique<NotNullConstraint>(column_index);
				} else if (constraint_type.type == ConstraintType::UNIQUE) {
					made = std::make_unique<UniqueConstraint>(column_index, column_result.column_definition.GetName(),
					                                   constraint_type.is_primary_key, constraint_type.check_mode);
				}
				if (!made) {
					continue;
				}
				made->constraint_name = std::move(constraint_type.name);
				result.constraints.push_back(std::move(made));
			}
			if (column_result.serial) {
				result.serial_columns.push_back(column_result.column_definition.GetName());
			}
			result.columns.AddColumn(std::move(column_result.column_definition));
		} else {
			result.constraints.push_back(std::move(column_element.constraint));
		}
	}
	return result;
}

CreateTableColumnElement
PEGTransformerFactory::TransformCreateTableColumnDefinition(PEGTransformer &transformer,
                                                            ConstraintColumnDefinition column_definition) {
	CreateTableColumnElement result;
	result.column_definition = std::make_unique<ConstraintColumnDefinition>(std::move(column_definition));
	return result;
}

CreateTableColumnElement
PEGTransformerFactory::TransformCreateTableConstraint(PEGTransformer &transformer,
                                                      std::unique_ptr<Constraint> top_level_constraint) {
	CreateTableColumnElement result;
	result.constraint = std::move(top_level_constraint);
	return result;
}

QualifiedName PEGTransformerFactory::TransformIdentifierOrStringLiteral(PEGTransformer &transformer,
                                                                        const std::string &child) {
	return QualifiedName(Identifier(child));
}

Identifier PEGTransformerFactory::TransformColLabelIdentifier(PEGTransformer &transformer, const std::string &col_label) {
	return Identifier(col_label);
}

Identifier PEGTransformerFactory::TransformStringLiteralIdentifier(PEGTransformer &transformer,
                                                                   const std::string &string_literal) {
	return Identifier(string_literal);
}

std::vector<std::string> PEGTransformerFactory::TransformDottedIdentifier(PEGTransformer &transformer,
                                                                const Identifier &identifier,
                                                                const std::optional<std::vector<std::string>> &dot_col_label) {
	std::vector<std::string> parts {identifier.GetIdentifierName()};
	if (dot_col_label) {
		parts.insert(parts.end(), dot_col_label->begin(), dot_col_label->end());
	}
	return parts;
}

std::string PEGTransformerFactory::TransformDotColLabel(PEGTransformer &transformer, const std::string &col_label) {
	return col_label;
}

static LogicalType SerialIntegerType(const TypeExpression &type_expr) {
	if (!type_expr.GetQualifiedName().Schema().empty()) {
		return LogicalType::INVALID;
	}
	const auto &type_name = type_expr.GetTypeName().GetIdentifierName();
	if (type_name == "serial" || type_name == "serial4") {
		return LogicalType::INTEGER;
	}
	if (type_name == "bigserial" || type_name == "serial8") {
		return LogicalType::BIGINT;
	}
	if (type_name == "smallserial" || type_name == "serial2") {
		return LogicalType::SMALLINT;
	}
	return LogicalType::INVALID;
}

bool PEGTransformerFactory::TransformSerialType(LogicalType &type) {
	if (!type.IsUnbound()) {
		return false;
	}
	auto &expr = UnboundType::GetTypeExpression(type);
	if (expr->GetExpressionClass() != ExpressionClass::TYPE) {
		return false;
	}
	auto &type_expr = expr->Cast<TypeExpression>();
	auto serial_type = SerialIntegerType(type_expr);
	if (serial_type.id() != LogicalTypeId::INVALID) {
		type = std::move(serial_type);
		return true;
	}
	const TypeExpression *element = &type_expr;
	while (element->GetQualifiedName().Schema().empty() &&
	       (element->GetTypeName().GetIdentifierName() == "list" ||
	        element->GetTypeName().GetIdentifierName() == "array") &&
	       !element->GetChildren().empty() &&
	       element->GetChildren()[0]->GetExpressionClass() == ExpressionClass::TYPE) {
		element = &element->GetChildren()[0]->Cast<TypeExpression>();
	}
	if (element != &type_expr && SerialIntegerType(*element).id() != LogicalTypeId::INVALID) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("array of serial is not implemented"));
	}
	return false;
}

ConstraintColumnDefinition PEGTransformerFactory::TransformColumnDefinition(
    PEGTransformer &transformer, const Identifier &identifier, const std::optional<LogicalType> &type,
    std::optional<GeneratedColumnDefinition> generated_column, std::optional<std::vector<ColumnConstraintEntry>> column_constraint) {
	auto qualified_name = QualifiedName(identifier);
	bool has_type = type.has_value();
	bool has_generated = generated_column && generated_column->expr != nullptr;
	if (!has_type && !has_generated) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("Column ", qualified_name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA),
		                        " must have a type or be defined as a GENERATED column."));
	}
	auto column_type = has_type ? *type : LogicalType::ANY;
	CompressionType compression_type = CompressionType::COMPRESSION_AUTO;
	bool has_collation = false;
	uint8_t compression_level = 0;
	ColumnConstraint accumulated_constraints;
	if (column_constraint) {
		for (auto &cc_entry : *column_constraint) {
			if (cc_entry.constraint_name == "DefaultValue") {
				if (accumulated_constraints.default_value) {
					accumulated_constraints.has_duplicate_default = true;
					continue;
				}
				accumulated_constraints.default_value = std::move(cc_entry.expression);
			} else if (cc_entry.constraint_name == "NotNullConstraint" ||
			           cc_entry.constraint_name == "UniqueConstraint" ||
			           cc_entry.constraint_name == "PrimaryKeyConstraint") {
				if (cc_entry.constraint_name == "NotNullConstraint") {
					if (cc_entry.constraint_type_info.type == ConstraintType::NOT_NULL) {
						accumulated_constraints.has_not_null = true;
					} else {
						accumulated_constraints.has_explicit_null = true;
					}
				} else if (cc_entry.constraint_name == "PrimaryKeyConstraint") {
					accumulated_constraints.has_primary_key = true;
				}
				accumulated_constraints.constraint_types.push_back(cc_entry.constraint_type_info);
			} else if (cc_entry.constraint_name == "ColumnCompression") {
				compression_type = cc_entry.compression_type;
				compression_level = cc_entry.compression_level;
				if (compression_type == CompressionType::COMPRESSION_AUTO) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
					                ERR_MSG("Unrecognized option for column compression, expected none, uncompressed, "
					                        "rle, dictionary, pfor, bitpacking, fsst, chimp, patas, zstd, alp, alprd or "
					                        "roaring"));
				}
			} else if (cc_entry.constraint_name == "ForeignKeyConstraint") {
				auto &fk_constraint = cc_entry.constraint->Cast<ForeignKeyConstraint>();
				fk_constraint.fk_columns.push_back(qualified_name.Name());
				if (!fk_constraint.pk_columns.empty() && fk_constraint.pk_columns.size() != 1) {
					THROW_SQL_ERROR(
					    ERR_CODE(ERRCODE_INVALID_FOREIGN_KEY),
					    ERR_MSG("The number of referencing and referenced columns for foreign keys must be the same"));
				}
				accumulated_constraints.constraints.push_back(std::move(cc_entry.constraint));
			} else if (cc_entry.constraint_name == "ColumnCollation") {
				if (has_collation) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("multiple COLLATE clauses not allowed"));
				}
				has_collation = true;
				if (has_generated) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
					                ERR_MSG("Collations are not supported on generated columns"));
				}
				column_type = ApplyColumnCollation(column_type, std::move(cc_entry.expression));
			} else {
				accumulated_constraints.constraints.push_back(std::move(cc_entry.constraint));
			}
		}
	}
	if (has_generated) {
		auto generated = std::move(*generated_column);
		if (generated.expr->HasSubquery()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Expression of generated column ", SQLQuotedIdentifier::ToString(qualified_name.Name()),
			                        " contains a subquery, which isn't allowed"));
		}
		if (column_type != LogicalType::ANY) {
			generated.expr = std::make_unique<CastExpression>(column_type, std::move(generated.expr));
		}
		if (generated.expr->HasSubquery()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Expression of generated column ", SQLQuotedIdentifier::ToString(qualified_name.Name()),
			                        " contains a subquery, which isn't allowed"));
		}

		ColumnDefinition col(qualified_name.Name(), column_type, std::move(generated.expr),
		                     generated.stored ? TableColumnType::GENERATED_STORED : TableColumnType::GENERATED_VIRTUAL);
		col.SetCompressionType(compression_type);
		col.SetCompressionLevel(compression_level);
		if (accumulated_constraints.default_value) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Not allowed to set default on a generated column"));
		}
		ConstraintColumnDefinition result = {std::move(col), accumulated_constraints.constraint_types,
		                                     std::move(accumulated_constraints.constraints)};
		result.has_explicit_null = accumulated_constraints.has_explicit_null;
		result.has_not_null = accumulated_constraints.has_not_null;
		result.has_primary_key = accumulated_constraints.has_primary_key;
		result.has_duplicate_default = accumulated_constraints.has_duplicate_default;
		return result;
	}

	bool serial = TransformSerialType(column_type);
	if (serial && !accumulated_constraints.has_not_null) {
		accumulated_constraints.has_not_null = true;
		accumulated_constraints.constraint_types.push_back(ColumnConstraintTypeInfo {false, ConstraintType::NOT_NULL});
	}

	ColumnDefinition col(qualified_name.Name(), column_type);

	if (accumulated_constraints.default_value) {
		col.SetDefaultValue(std::move(accumulated_constraints.default_value));
	}
	col.SetCompressionType(compression_type);
	col.SetCompressionLevel(compression_level);
	ConstraintColumnDefinition result = {std::move(col), accumulated_constraints.constraint_types,
	                                     std::move(accumulated_constraints.constraints)};
	result.has_explicit_null = accumulated_constraints.has_explicit_null;
	result.has_not_null = accumulated_constraints.has_not_null;
	result.has_primary_key = accumulated_constraints.has_primary_key;
	result.has_duplicate_default =
	    accumulated_constraints.has_duplicate_default || (serial && result.column_definition.HasDefaultValue());
	result.serial = serial;
	return result;
}

GeneratedColumnDefinition PEGTransformerFactory::TransformGeneratedColumn(PEGTransformer &transformer,
                                                                          const std::optional<bool> &generated_always,
                                                                          std::unique_ptr<ParsedExpression> expression,
                                                                          const std::optional<bool> &generated_column_type) {
	if (generated_always && !*generated_always) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("for a generated column, GENERATED ALWAYS must be specified"));
	}
	GeneratedColumnDefinition generated;
	generated.expr = std::move(expression);
	VerifyColumnRefs(*generated.expr);
	if (generated_column_type.has_value()) {
		generated.stored = generated_column_type.value();
	}
	return generated;
}

ColumnConstraintEntry PEGTransformerFactory::TransformDefaultValue(PEGTransformer &transformer,
                                                                   std::unique_ptr<ParsedExpression> column_default_expr) {
	ColumnConstraintEntry entry;
	entry.constraint_name = "DefaultValue";
	entry.expression = std::move(column_default_expr);
	return entry;
}

Identifier PEGTransformerFactory::TransformConstraintNameClause(PEGTransformer &transformer,
                                                                const Identifier &identifier) {
	return identifier;
}

std::unique_ptr<Constraint>
PEGTransformerFactory::TransformTopLevelConstraint(PEGTransformer &transformer,
                                                   const std::optional<Identifier> &constraint_name_clause,
                                                   std::unique_ptr<Constraint> top_level_constraint_list) {
	if (constraint_name_clause) {
		top_level_constraint_list->constraint_name = constraint_name_clause->GetIdentifierName();
	}
	return top_level_constraint_list;
}

std::unique_ptr<Constraint> PEGTransformerFactory::TransformTopCheckConstraint(PEGTransformer &transformer,
                                                                          ColumnConstraintEntry check_constraint) {
	return std::move(check_constraint.constraint);
}

std::unique_ptr<Constraint>
PEGTransformerFactory::TransformTopPrimaryKeyConstraint(PEGTransformer &transformer,
                                                        const std::vector<std::string> &column_id_list,
                                                        const std::optional<ConstraintCheckMode> &constraint_timing) {
	auto check_mode = constraint_timing.value_or(ConstraintCheckMode::DEFAULT);
	return std::make_unique<UniqueConstraint>(StringsToIdentifiers(column_id_list), true, check_mode);
}

std::unique_ptr<Constraint>
PEGTransformerFactory::TransformTopUniqueConstraint(PEGTransformer &transformer, const std::vector<std::string> &column_id_list,
                                                    const std::optional<ConstraintCheckMode> &constraint_timing) {
	auto check_mode = constraint_timing.value_or(ConstraintCheckMode::DEFAULT);
	return std::make_unique<UniqueConstraint>(StringsToIdentifiers(column_id_list), false, check_mode);
}

ColumnConstraintEntry
PEGTransformerFactory::TransformNamedColumnConstraint(PEGTransformer &transformer,
                                                      const Identifier &constraint_name_clause,
                                                      ColumnConstraintEntry column_constraint_element) {
	std::string name(constraint_name_clause.GetIdentifierName());
	if (column_constraint_element.constraint) {
		column_constraint_element.constraint->constraint_name = std::move(name);
	} else if (column_constraint_element.constraint_type_info.type != ConstraintType::INVALID) {
		column_constraint_element.constraint_type_info.name = std::move(name);
	}
	return column_constraint_element;
}

ColumnConstraintEntry PEGTransformerFactory::TransformCheckConstraint(PEGTransformer &transformer,
                                                                      std::unique_ptr<ParsedExpression> expression) {
	if (expression->HasSubquery()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("subqueries prohibited in CHECK constraints"));
	}
	ColumnConstraintEntry entry;
	entry.constraint_name = "CheckConstraint";
	entry.constraint = std::make_unique<CheckConstraint>(std::move(expression));
	return entry;
}

std::unique_ptr<Constraint> PEGTransformerFactory::TransformTopForeignKeyConstraint(
    PEGTransformer &transformer, const std::vector<std::string> &column_id_list, ColumnConstraintEntry foreign_key_constraint) {
	auto &fk_constraint = foreign_key_constraint.constraint->Cast<ForeignKeyConstraint>();
	fk_constraint.fk_columns = StringsToIdentifiers(column_id_list);
	if (!fk_constraint.pk_columns.empty() && fk_constraint.fk_columns.size() != fk_constraint.pk_columns.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_FOREIGN_KEY),
		                ERR_MSG("The number of referencing and referenced columns for foreign keys must be the same"));
	}
	return std::move(foreign_key_constraint.constraint);
}

std::vector<std::string> PEGTransformerFactory::TransformColumnIdList(PEGTransformer &transformer,
                                                            const std::vector<Identifier> &col_id) {
	return IdentifiersToStrings(col_id);
}

static uint8_t TransformCompressionLevel(std::optional<std::vector<std::unique_ptr<ParsedExpression>>> &expression) {
	uint8_t compression_level = 0;
	if (!expression) {
		return compression_level;
	}
	for (auto &option : *expression) {
		// name = value, as WITH options are written
		if (option->GetExpressionClass() != ExpressionClass::COMPARISON ||
		    option->Cast<ComparisonExpression>().GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Compression option must be written as name = value, got '", option->ToString(), "'"));
		}
		auto &comparison = option->Cast<ComparisonExpression>();
		if (comparison.Left().GetExpressionClass() != ExpressionClass::COLUMN_REF ||
		    comparison.Right().GetExpressionClass() != ExpressionClass::CONSTANT) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Compression option must be written as name = value, got '", option->ToString(), "'"));
		}
		auto name =
		    absl::AsciiStrToLower(comparison.Left().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		auto value = comparison.Right().Cast<ConstantExpression>().GetLiteral().ToValue();
		if (name != "compression_level") {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Unknown compression option '", name, "', expected compression_level"));
		}
		if (compression_level != 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("Compression option compression_level is specified more than once"));
		}
		if (!value.type().IsIntegral()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("compression_level must be an integer, got '", value.ToString(), "'"));
		}
		auto level = value.GetValue<int64_t>();
		if (level < 1 || level > 255) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("compression_level must be between 1 and 255, got ", level));
		}
		compression_level = NumericCast<uint8_t>(level);
	}
	return compression_level;
}

static CompressionType TransformCompressionName(const Identifier &col_id_or_string) {
	return EnumFromString<CompressionType>(absl::AsciiStrToLower(col_id_or_string.GetIdentifierName()));
}

ColumnConstraintEntry
PEGTransformerFactory::TransformColumnCompression(PEGTransformer &transformer, const Identifier &col_id_or_string,
                                                  std::optional<std::vector<std::unique_ptr<ParsedExpression>>> expression) {
	ColumnConstraintEntry entry;
	entry.constraint_name = "ColumnCompression";
	entry.compression_type = TransformCompressionName(col_id_or_string);
	entry.compression_level = TransformCompressionLevel(expression);
	return entry;
}

std::unique_ptr<AlterTableInfo>
PEGTransformerFactory::TransformSetCompressionCodec(PEGTransformer &transformer, const Identifier &col_id_or_string,
                                                    std::optional<std::vector<std::unique_ptr<ParsedExpression>>> expression) {
	auto compression_type = TransformCompressionName(col_id_or_string);
	auto compression_level = TransformCompressionLevel(expression);
	return std::make_unique<SetColumnCompressionInfo>(AlterEntryData(), Identifier(), compression_type, compression_level);
}

std::unique_ptr<AlterTableInfo> PEGTransformerFactory::TransformSetCompressionDefault(PEGTransformer &transformer) {
	return std::make_unique<SetColumnCompressionInfo>(AlterEntryData(), Identifier(), CompressionType::COMPRESSION_AUTO, 0);
}

ColumnConstraintEntry PEGTransformerFactory::TransformForeignKeyConstraint(PEGTransformer &transformer,
                                                                           std::unique_ptr<BaseTableRef> base_table_name,
                                                                           const std::optional<std::vector<std::string>> &column_list,
                                                                           const std::optional<KeyActions> &key_actions) {
	ForeignKeyInfo fk_info;
	fk_info.schema = base_table_name->GetQualifiedName().Schema();
	fk_info.table = base_table_name->Table();
	fk_info.type = ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE;

	ColumnConstraintEntry entry;
	entry.constraint_name = "ForeignKeyConstraint";
	std::vector<Identifier> columns;
	if (column_list) {
		columns = StringsToIdentifiers(*column_list);
	}
	entry.constraint = std::make_unique<ForeignKeyConstraint>(columns, std::vector<Identifier>(), fk_info);
	return entry;
}

KeyActions PEGTransformerFactory::TransformUpdateFirstKeyActions(PEGTransformer &transformer,
                                                                 const std::string &update_action,
                                                                 const std::optional<std::string> &delete_action) {
	KeyActions result;
	result.update_action = update_action;
	if (delete_action) {
		result.delete_action = *delete_action;
	}
	return result;
}

KeyActions PEGTransformerFactory::TransformDeleteFirstKeyActions(PEGTransformer &transformer,
                                                                 const std::string &delete_action,
                                                                 const std::optional<std::string> &update_action) {
	KeyActions result;
	result.delete_action = delete_action;
	if (update_action) {
		result.update_action = *update_action;
	}
	return result;
}

std::string PEGTransformerFactory::TransformUpdateAction(PEGTransformer &transformer, const std::string &key_action) {
	return key_action;
}

std::string PEGTransformerFactory::TransformDeleteAction(PEGTransformer &transformer, const std::string &key_action) {
	return key_action;
}

std::string PEGTransformerFactory::TransformNoKeyAction(PEGTransformer &transformer) {
	return "NoKeyAction";
}

std::string PEGTransformerFactory::TransformRestrictKeyAction(PEGTransformer &transformer) {
	return "Restrict";
}

std::string PEGTransformerFactory::TransformCascadeKeyAction(PEGTransformer &transformer) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("FOREIGN KEY constraints cannot use CASCADE, SET NULL or SET DEFAULT"));
}

std::string PEGTransformerFactory::TransformSetNullKeyAction(PEGTransformer &transformer) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("FOREIGN KEY constraints cannot use CASCADE, SET NULL or SET DEFAULT"));
}

std::string PEGTransformerFactory::TransformSetDefaultKeyAction(PEGTransformer &transformer) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
	                ERR_MSG("FOREIGN KEY constraints cannot use CASCADE, SET NULL or SET DEFAULT"));
}

ColumnConstraintEntry
PEGTransformerFactory::TransformPrimaryKeyConstraint(PEGTransformer &transformer,
                                                     const std::optional<ConstraintCheckMode> &constraint_timing) {
	ColumnConstraintEntry entry;
	entry.constraint_name = "PrimaryKeyConstraint";
	entry.constraint_type_info = {true, ConstraintType::UNIQUE,
	                              constraint_timing.value_or(ConstraintCheckMode::DEFAULT)};
	return entry;
}

ColumnConstraintEntry
PEGTransformerFactory::TransformUniqueConstraint(PEGTransformer &transformer,
                                                 const std::optional<ConstraintCheckMode> &constraint_timing) {
	ColumnConstraintEntry entry;
	entry.constraint_name = "UniqueConstraint";
	entry.constraint_type_info = {false, ConstraintType::UNIQUE,
	                              constraint_timing.value_or(ConstraintCheckMode::DEFAULT)};
	return entry;
}

ConstraintCheckMode PEGTransformerFactory::TransformImmediateConstraint(PEGTransformer &transformer) {
	return ConstraintCheckMode::IMMEDIATE;
}

ConstraintCheckMode PEGTransformerFactory::TransformDeferredConstraint(PEGTransformer &transformer) {
	return ConstraintCheckMode::DEFERRED;
}

bool PEGTransformerFactory::TransformNullConstraint(PEGTransformer &transformer) {
	return false;
}

bool PEGTransformerFactory::TransformNotNullColumnConstraint(PEGTransformer &transformer) {
	return true;
}

ColumnConstraintEntry PEGTransformerFactory::TransformNotNullConstraint(PEGTransformer &transformer,
                                                                        const bool &child) {
	ColumnConstraintEntry entry;
	entry.constraint_name = "NotNullConstraint";
	entry.constraint_type_info = {false, child ? ConstraintType::NOT_NULL : ConstraintType::INVALID,
	                              ConstraintCheckMode::DEFAULT};
	return entry;
}

ColumnConstraintEntry PEGTransformerFactory::TransformColumnCollation(PEGTransformer &transformer,
                                                                      const std::vector<std::string> &dotted_identifier) {
	const bool in_pg_catalog = dotted_identifier.size() == 2 && dotted_identifier[0] == "pg_catalog";
	auto expr = ConstantExpression::String(in_pg_catalog ? dotted_identifier[1]
	                                                     : absl::StrJoin(dotted_identifier, "."));
	expr->SetAlias("collation");
	ColumnConstraintEntry entry;
	entry.constraint_name = "ColumnCollation";
	entry.expression = std::move(expr);
	return entry;
}

bool PEGTransformerFactory::TransformWithDataOnly(PEGTransformer &transformer) {
	return false;
}

bool PEGTransformerFactory::TransformWithNoData(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformCommitAction(PEGTransformer &transformer, const bool &preserve_or_delete) {
	return preserve_or_delete;
}

bool PEGTransformerFactory::TransformPreserveRows(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformDeleteRows(PEGTransformer &transformer) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Only ON COMMIT PRESERVE ROWS is supported"));
}

bool PEGTransformerFactory::TransformGeneratedAlways(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformGeneratedByDefault(PEGTransformer &transformer) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("for a generated column, GENERATED ALWAYS must be specified"));
}

bool PEGTransformerFactory::TransformVirtualGeneratedColumn(PEGTransformer &transformer) {
	return false;
}

bool PEGTransformerFactory::TransformStoredGeneratedColumn(PEGTransformer &transformer) {
	return true;
}

void PEGTransformerFactory::VerifyColumnRefs(const ParsedExpression &expr) {
	ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(expr, [&](const ColumnRefExpression &column_ref) {
		if (column_ref.IsQualified()) {
			THROW_SQL_ERROR(
			    ERR_CODE(ERRCODE_SYNTAX_ERROR),
			    ERR_MSG("Qualified (tbl.name) column references are not allowed inside of generated column expressions"));
		}
	});
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformPartitionOptions(PEGTransformer &transformer,
                                                 std::vector<std::unique_ptr<ParsedExpression>> expression) {
	return expression;
}

std::vector<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformSortedOptions(PEGTransformer &transformer,
                                              std::vector<std::unique_ptr<ParsedExpression>> expression) {
	return expression;
}

PartitionSortedOptions PEGTransformerFactory::TransformPartitionOptSortedOptions(
    PEGTransformer &transformer, std::vector<std::unique_ptr<ParsedExpression>> partition_options,
    std::optional<std::vector<std::unique_ptr<ParsedExpression>>> sorted_options) {
	PartitionSortedOptions result;
	result.partition_keys = std::move(partition_options);
	if (sorted_options) {
		result.sort_keys = std::move(*sorted_options);
	}
	return result;
}

PartitionSortedOptions PEGTransformerFactory::TransformSortedOptPartitionOptions(
    PEGTransformer &transformer, std::vector<std::unique_ptr<ParsedExpression>> sorted_options,
    std::optional<std::vector<std::unique_ptr<ParsedExpression>>> partition_options) {
	PartitionSortedOptions result;
	result.sort_keys = std::move(sorted_options);
	if (partition_options) {
		result.partition_keys = std::move(*partition_options);
	}
	return result;
}

} // namespace duckdb
