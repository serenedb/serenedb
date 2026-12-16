#include "iresearch/parser/parsed_data/create_index_info.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

std::unique_ptr<CreateStatement> PEGTransformerFactory::TransformCreateIndexStmt(
    PEGTransformer &transformer, const std::optional<bool> &unique_index, const std::optional<bool> &if_not_exists,
    const std::optional<Identifier> &index_name, std::unique_ptr<BaseTableRef> base_table_name,
    const std::optional<Identifier> &index_type, IndexColumnsDefinition index_columns,
    std::optional<case_insensitive_map_t<std::unique_ptr<ParsedExpression>>> with_list,
    const std::optional<Identifier> &tablespace_clause, std::optional<std::unique_ptr<ParsedExpression>> where_clause) {
	auto result = std::make_unique<CreateStatement>();
	auto index_info = std::make_unique<CreateIndexInfo>();
	if (tablespace_clause) {
		index_info->tablespace = *tablespace_clause;
	}
	index_info->constraint_type = unique_index ? IndexConstraintType::UNIQUE : IndexConstraintType::NONE;
	index_info->on_conflict =
	    if_not_exists ? OnCreateConflict::IGNORE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
	if (!index_name) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Please provide an index name, e.g., CREATE INDEX my_name ..."));
	}
	index_info->table = base_table_name->Table();
	// the index lives in the same (possibly nested) schema as the table it is created on
	index_info->SetQualifiedName(base_table_name->GetQualifiedName().WithName(*index_name));
	index_info->index_type = index_type ? index_type->GetIdentifierName() : "ART";
	for (auto &element : index_columns.elements) {
		auto &expr = element.expr;
		if (!index_type && expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column_ref = expr->Cast<ColumnRefExpression>();
			if (!column_ref.IsQualified()) {
				auto column_name = column_ref.GetColumnName();
				expr = std::make_unique<ColumnRefExpression>(std::move(column_name), base_table_name->Table());
			}
		}
		if (expr->GetExpressionType() == ExpressionType::COLLATE) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Index with collation not supported yet!"));
		}
		index_info->column_opclasses.push_back(element.opclass);
		index_info->column_opclass_options.push_back(element.opclass_options);
		index_info->expressions.push_back(expr->Copy());
		index_info->parsed_expressions.push_back(std::move(expr));
	}
	// INCLUDE clause: store payload-only columns with opclass "included" (or the
	// per-column opclass if specified). The catalog treats "included" as
	// "store but don't tokenize/index".
	for (auto &included : index_columns.included) {
		index_info->expressions.push_back(
		    std::make_unique<ColumnRefExpression>(Identifier(included.name), base_table_name->Table()));
		index_info->parsed_expressions.push_back(
		    std::make_unique<ColumnRefExpression>(Identifier(included.name), base_table_name->Table()));
		index_info->column_opclasses.push_back(included.opclass);
		index_info->column_opclass_options.push_back(std::move(included.opclass_options));
	}
	if (where_clause) {
		index_info->where_clause = std::move(*where_clause);
	}
	if (with_list) {
		for (auto &option_entry : *with_list) {
			auto &value = *option_entry.second;
			if (value.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
			    !value.Cast<ColumnRefExpression>().IsQualified()) {
				index_info->options[option_entry.first] =
				    Value(value.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
				continue;
			}
			if (value.GetExpressionClass() != ExpressionClass::CONSTANT) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Create index option must be a constant value"));
			}
			index_info->options[option_entry.first] = value.Cast<ConstantExpression>().GetLiteral().ToValue();
		}
	}
	result->info = std::move(index_info);
	return result;
}

std::string PEGTransformerFactory::TransformDottedColLabel(PEGTransformer &transformer, const std::string &col_label,
                                                      const std::optional<std::vector<std::string>> &dot_col_label) {
	auto result = col_label;
	if (dot_col_label) {
		for (const auto &label : *dot_col_label) {
			absl::StrAppend(&result, ".", label);
		}
	}
	return result;
}

Identifier PEGTransformerFactory::TransformIndexType(PEGTransformer &transformer, const Identifier &identifier) {
	return identifier;
}

// IndexElement <- Expression IndexOpclass? DescOrAsc? NullsFirstOrLast?
IndexElementDefinition
PEGTransformerFactory::TransformIndexElement(PEGTransformer &transformer, std::unique_ptr<ParsedExpression> expression,
                                             std::optional<IndexOpclassDefinition> index_opclass,
                                             const std::optional<OrderType> &desc_or_asc,
                                             const std::optional<OrderByNullType> &nulls_first_or_last) {
	// TODO(Dtenwolde): We currently ignore desc_or_asc and nulls_first_or_last
	IndexElementDefinition result;
	result.expr = std::move(expression);
	if (index_opclass) {
		result.opclass = std::move(index_opclass->name);
		result.opclass_options = std::move(index_opclass->options);
	}
	return result;
}

IndexColumnsDefinition
PEGTransformerFactory::TransformIndexKeyColumns(PEGTransformer &transformer,
                                                std::vector<IndexElementDefinition> index_element,
                                                std::optional<IndexColumnsDefinition> include_clause) {
	IndexColumnsDefinition result;
	if (include_clause) {
		result = std::move(*include_clause);
	}
	result.elements = std::move(index_element);
	return result;
}

IndexColumnsDefinition PEGTransformerFactory::TransformIncludeClause(PEGTransformer &transformer,
                                                                     std::vector<IncludedColumnDefinition> included_column) {
	IndexColumnsDefinition result;
	result.included = std::move(included_column);
	return result;
}

// IncludedColumn <- ColId IndexOpclass?
// Payload-only columns default to the "included" opclass sentinel; the catalog
// requires that opclass to carry an (at least empty) options map.
IncludedColumnDefinition
PEGTransformerFactory::TransformIncludedColumn(PEGTransformer &transformer, const Identifier &col_id,
                                               std::optional<IndexOpclassDefinition> index_opclass) {
	IncludedColumnDefinition result;
	result.name = col_id.GetIdentifierName();
	if (index_opclass) {
		result.opclass = std::move(index_opclass->name);
		result.opclass_options = std::move(index_opclass->options);
	} else {
		result.opclass = "included";
		result.opclass_options = case_insensitive_map_t<Value>();
	}
	return result;
}

bool PEGTransformerFactory::TransformUniqueIndex(PEGTransformer &transformer) {
	return true;
}

// IndexOpclass <- Identifier DotColLabel? IndexOpclassOptions?
IndexOpclassDefinition
PEGTransformerFactory::TransformIndexOpclass(PEGTransformer &transformer, const Identifier &identifier,
                                             const std::optional<std::string> &dot_col_label,
                                             std::optional<case_insensitive_map_t<Value>> index_opclass_options) {
	IndexOpclassDefinition result;
	result.name = SQLIdentifier::ToString(identifier.GetIdentifierName(), false);
	if (dot_col_label) {
		absl::StrAppend(&result.name, ".", SQLIdentifier::ToString(*dot_col_label, false));
	}
	result.options = std::move(index_opclass_options);
	return result;
}

// IndexOpclassOptions <- Parens(List(IndexOpclassOption)?)
// nullopt is reserved for "no parens"; here parens are present, so an empty
// list yields an empty map.
case_insensitive_map_t<Value>
PEGTransformerFactory::TransformIndexOpclassOptions(PEGTransformer &transformer,
                                                    const std::optional<std::vector<std::pair<std::string, Value>>> &index_opclass_option) {
	case_insensitive_map_t<Value> result;
	if (index_opclass_option) {
		for (auto &option : *index_opclass_option) {
			result[absl::AsciiStrToLower(option.first)] = option.second;
		}
	}
	return result;
}

// IndexOpclassOption <- ColLabel ('=' DefArg)?
std::pair<std::string, Value> PEGTransformerFactory::TransformIndexOpclassOption(PEGTransformer &transformer,
                                                                       const std::string &col_label,
                                                                       std::optional<std::unique_ptr<ParsedExpression>> def_arg) {
	if (!def_arg) {
		return {col_label, Value::BOOLEAN(true)};
	}
	auto &expr = *def_arg;
	if (expr->GetExpressionClass() != ExpressionClass::CONSTANT) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("Opclass option must be a constant value"));
	}
	return {col_label, expr->Cast<ConstantExpression>().GetLiteral().ToValue()};
}

case_insensitive_map_t<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformWithList(PEGTransformer &transformer,
                                         case_insensitive_map_t<std::unique_ptr<ParsedExpression>> rel_option_or_oids) {
	return rel_option_or_oids;
}

case_insensitive_map_t<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformRelOptionList(PEGTransformer &transformer,
                                              std::vector<std::pair<Identifier, std::unique_ptr<ParsedExpression>>> rel_option) {
	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> result;
	for (auto &option : rel_option) {
		auto &name = option.first.GetIdentifierName();
		if (result.find(name) != result.end()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
			                ERR_MSG("Duplicate option \"", name, "\" in WITH clause"));
		}
		result.insert({name, std::move(option.second)});
	}
	return result;
}

// Oids <- WithOrWithoutOids 'OIDS'
case_insensitive_map_t<std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformOids(PEGTransformer &transformer, const bool &with_or_without_oids) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("OIDS for index are not yet implemented."));
}

// WithOids <- 'WITH'
bool PEGTransformerFactory::TransformWithOids(PEGTransformer &transformer) {
	return true;
}

// WithoutOids <- 'WITHOUT'
bool PEGTransformerFactory::TransformWithoutOids(PEGTransformer &transformer) {
	return false;
}

Identifier PEGTransformerFactory::TransformRelOptionName(PEGTransformer &transformer, const std::string &child) {
	return Identifier(child);
}

std::pair<Identifier, std::unique_ptr<ParsedExpression>>
PEGTransformerFactory::TransformRelOption(PEGTransformer &transformer, const Identifier &rel_option_name,
                                          std::optional<std::unique_ptr<ParsedExpression>> rel_option_argument_opt) {
	if (!rel_option_argument_opt) {
		return {rel_option_name, ConstantExpression::Null()};
	}
	return {rel_option_name, std::move(*rel_option_argument_opt)};
}

// RelOptionArgumentOpt <- '=' DefArg
std::unique_ptr<ParsedExpression>
PEGTransformerFactory::TransformRelOptionArgumentOpt(PEGTransformer &transformer,
                                                     std::unique_ptr<ParsedExpression> def_arg) {
	return def_arg;
}

// DefArgNull <- NullLiteral
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformDefArgNull(PEGTransformer &transformer,
                                                                        const Value &null_literal) {
	return ConstantExpression::Null();
}

// DefArgKeyword <- ReservedKeyword
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformDefArgKeyword(PEGTransformer &transformer,
                                                                           const std::string &reserved_keyword) {
	return ConstantExpression::String(reserved_keyword);
}

// DefArgStringLiteral <- StringLiteral
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformDefArgStringLiteral(PEGTransformer &transformer,
                                                                                 const std::string &string_literal) {
	return ConstantExpression::String(string_literal);
}

// NoneLiteral <- 'NONE'
std::unique_ptr<ParsedExpression> PEGTransformerFactory::TransformNoneLiteral(PEGTransformer &transformer) {
	return ConstantExpression::Null();
}

} // namespace duckdb
