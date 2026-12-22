#include "iresearch/planner/bind_context.hpp"

#include "iresearch/catalog/catalog_entry/table_column_type.hpp"
#include "iresearch/catalog/standard_entry.hpp"
#include <utility>
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/positional_reference_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/bound_query_node.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/planner/binder.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

BindContext::BindContext(Binder &binder) : binder(binder) {
}

std::string MinimumUniqueAlias(const BindingAlias &alias, const BindingAlias &other) {
	if (alias.GetAlias() != other.GetAlias()) {
		return SQLIdentifier::ToString(alias.GetAlias().GetIdentifierName());
	}
	// the table names are equal - qualify with as much of the (nested) schema path as needed to disambiguate,
	// walking from the innermost schema outwards
	auto schema_path = alias.GetSchemaPath();
	auto other_path = other.GetSchemaPath();
	std::string qualification = SQLIdentifier::ToString(alias.GetAlias().GetIdentifierName());
	for (idx_t i = 0; i < schema_path.size(); i++) {
		auto &schema = schema_path[schema_path.size() - 1 - i];
		qualification = absl::StrCat(SQLIdentifier::ToString(schema.GetIdentifierName()), ".", qualification);
		bool other_matches = i < other_path.size() && other_path[other_path.size() - 1 - i] == schema;
		if (!other_matches) {
			// this schema component distinguishes the two - we are done
			return qualification;
		}
	}
	// the schema paths are identical - fall back to the fully qualified name
	return alias.ToString();
}

optional_ptr<Binding> BindContext::GetMatchingBinding(const Identifier &column_name, QueryErrorContext context) {
	optional_ptr<Binding> result;
	for (auto &binding_ptr : bindings_list) {
		auto &binding = *binding_ptr;
		auto is_using_binding = GetUsingBinding(column_name, binding.GetBindingAlias());
		if (is_using_binding) {
			continue;
		}
		if (binding.HasMatchingBinding(column_name)) {
			if (result && (!result->GetBindingAlias().IsSet() || !binding.GetBindingAlias().IsSet())) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_COLUMN),
				                ERR_MSG("Ambiguous reference to column name ", SQLQuotedIdentifier::ToString(column_name)),
				                CURSOR_POS(context.query_location));
			}
			if (result) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_COLUMN),
				                ERR_MSG("Ambiguous reference to column name ", SQLQuotedIdentifier::ToString(column_name),
				                        " (use: '", MinimumUniqueAlias(result->GetBindingAlias(), binding.GetBindingAlias()),
				                        ".", SQLIdentifier::ToString(column_name), "' or '",
				                        MinimumUniqueAlias(binding.GetBindingAlias(), result->GetBindingAlias()), ".",
				                        SQLIdentifier::ToString(column_name), "')"),
				                CURSOR_POS(context.query_location));
			}
			result = &binding;
		}
	}
	return result;
}

std::vector<Identifier> BindContext::GetSimilarBindings(const Identifier &column_name) {
	std::vector<std::pair<std::string, double>> scores;
	for (auto &binding_ptr : bindings_list) {
		auto &binding = *binding_ptr;
		for (auto &name : binding.GetColumnNames()) {
			double distance = StringUtil::SimilarityRating(name.GetIdentifierName(), column_name.GetIdentifierName());
			// check if we need to qualify the column
			auto matching_bindings = GetMatchingBindings(name);
			if (matching_bindings.size() > 1) {
				scores.emplace_back(
				    absl::StrCat(binding.GetAlias().GetIdentifierName(), ".", name.GetIdentifierName()), distance);
			} else {
				scores.emplace_back(name, distance);
			}
		}
	}
	return StringsToIdentifiers(StringUtil::TopNStrings(scores));
}

void BindContext::AddUsingBinding(const Identifier &column_name, UsingColumnSet &set) {
	using_columns[column_name].insert(set);
}

optional_ptr<UsingColumnSet> BindContext::GetUsingBinding(const Identifier &column_name) {
	auto entry = using_columns.find(column_name);
	if (entry == using_columns.end()) {
		return nullptr;
	}
	auto &using_bindings = entry->second;
	if (using_bindings.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Using binding found but no entries"));
	}

	if (using_bindings.size() > 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_AMBIGUOUS_COLUMN), ERR_MSG(
		    "Ambiguous column reference: column \"", column_name.GetIdentifierName(), "\" can refer to either:\n",
		    absl::StrJoin(using_bindings, "", [&](std::string *out, const auto &using_set_ref) {
			    auto &using_set = using_set_ref.get();
			    absl::StrAppend(out, using_set.bindings.empty() ? "" : "[",
			                    absl::StrJoin(using_set.bindings, ", ",
			                                  [&](std::string *bindings_out, const BindingAlias &binding) {
				                                  absl::StrAppend(bindings_out, binding.GetAlias().GetIdentifierName(),
				                                                  ".", GetActualColumnName(binding, column_name));
			                                  }),
			                    "]");
		    })));
	}
	return &using_bindings.begin()->get();
}

optional_ptr<UsingColumnSet> BindContext::GetUsingBinding(const Identifier &column_name, const BindingAlias &binding) {
	if (!binding.IsSet()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("GetUsingBinding: expected non-empty binding_name"));
	}
	auto entry = using_columns.find(column_name);
	if (entry == using_columns.end()) {
		return nullptr;
	}
	auto &using_bindings = entry->second;
	for (auto &using_set_ref : using_bindings) {
		auto &using_set = using_set_ref.get();
		auto &bindings = using_set.bindings;
		for (auto &using_binding : bindings) {
			if (using_binding == binding) {
				return &using_set;
			}
		}
	}
	return nullptr;
}

void BindContext::RemoveUsingBinding(const Identifier &column_name, UsingColumnSet &set) {
	auto entry = using_columns.find(column_name);
	if (entry == using_columns.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Attempting to remove using binding that is not there"));
	}
	auto &bindings = entry->second;
	if (bindings.find(set) != bindings.end()) {
		bindings.erase(set);
	}
	if (bindings.empty()) {
		using_columns.erase(column_name);
	}
}

void BindContext::TransferUsingBinding(BindContext &current_context, optional_ptr<UsingColumnSet> current_set,
                                       UsingColumnSet &new_set, const Identifier &using_column) {
	AddUsingBinding(using_column, new_set);
	if (current_set) {
		current_context.RemoveUsingBinding(using_column, *current_set);
	}
}

std::string BindContext::GetActualColumnName(Binding &binding, const Identifier &column_name) {
	column_t binding_index;
	if (!binding.TryGetBindingIndex(column_name, binding_index)) { // LCOV_EXCL_START
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Binding with name ", SQLQuotedIdentifier::ToString(binding.GetAlias()),
		                        " does not have a column named ", SQLQuotedIdentifier::ToString(column_name)));
	} // LCOV_EXCL_STOP
	return binding.GetColumnNames()[binding_index].GetIdentifierName();
}

std::string BindContext::GetActualColumnName(const BindingAlias &binding_alias, const Identifier &column_name) {
	ErrorData error;
	auto binding = GetBinding(binding_alias, error);
	if (!binding) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("No binding with name ", SQLQuotedIdentifier::ToString(binding_alias.GetAlias()), ": ",
		                        error.RawMessage()));
	}
	return GetActualColumnName(*binding, column_name);
}

std::vector<std::reference_wrapper<Binding>> BindContext::GetMatchingBindings(const Identifier &column_name) {
	std::vector<std::reference_wrapper<Binding>> result;
	for (auto &binding_ptr : bindings_list) {
		auto &binding = *binding_ptr;
		if (binding.HasMatchingBinding(column_name)) {
			result.push_back(binding);
		}
	}
	return result;
}

std::unique_ptr<ParsedExpression> BindContext::ExpandGeneratedColumn(TableBinding &table_binding,
                                                                const Identifier &column_name) {
	auto result = table_binding.ExpandGeneratedColumn(binder.context, column_name);
	result->SetAlias(column_name);
	return result;
}

static bool ColumnIsVirtualGenerated(Binding &binding, column_t index) {
	if (binding.GetBindingType() != BindingType::TABLE) {
		return false;
	}
	auto &table_binding = binding.Cast<TableBinding>();
	auto catalog_entry = table_binding.GetStandardEntry();
	if (!catalog_entry) {
		return false;
	}
	if (IsVirtualColumn(index)) {
		return false;
	}
	D_ASSERT(catalog_entry->type == CatalogType::TABLE_ENTRY);
	auto &table_entry = catalog_entry->Cast<TableCatalogEntry>();
	return table_entry.GetColumn(LogicalIndex(index)).Category() == TableColumnType::GENERATED_VIRTUAL;
}

std::unique_ptr<ParsedExpression> BindContext::CreateColumnReference(const BindingAlias &table_alias,
                                                                const Identifier &column_name,
                                                                ColumnBindType bind_type) {
	ErrorData error;
	// emit the full (possibly nested) schema path so the produced reference is unambiguous
	std::vector<Identifier> names;
	if (!table_alias.GetCatalog().empty()) {
		names.push_back(table_alias.GetCatalog());
	}
	for (auto &schema : table_alias.GetSchemaPath()) {
		names.push_back(schema);
	}
	names.push_back(table_alias.GetAlias());
	names.push_back(column_name);

	auto result = std::make_unique<ColumnRefExpression>(names);
	auto binding = GetBinding(table_alias, column_name, error);
	if (!binding) {
		return std::move(result);
	}
	auto column_index = binding->GetBindingIndex(column_name);
	if (bind_type == ColumnBindType::EXPAND_GENERATED_COLUMNS && ColumnIsVirtualGenerated(*binding, column_index)) {
		return ExpandGeneratedColumn(binding->Cast<TableBinding>(), column_name);
	}
	auto &registered_name = binding->GetRegisteredColumnName(column_name);
	if (registered_name.GetIdentifierName() != column_name.GetIdentifierName()) {
		// because of case insensitivity in the binder we rename the column to the original name
		// as it appears in the binding itself
		result->SetAlias(registered_name);
	}
	return std::move(result);
}

std::string GetCandidateAlias(const BindingAlias &main_alias, const BindingAlias &new_alias) {
	std::string candidate;
	if (!main_alias.GetCatalog().empty() && !new_alias.GetCatalog().empty()) {
		absl::StrAppend(&candidate, new_alias.GetCatalog().GetIdentifierName(), ".");
	}
	// include as many (nested) schema components as the reference alias provides
	auto main_path = main_alias.GetSchemaPath();
	auto new_path = new_alias.GetSchemaPath();
	idx_t schema_components = MinValue<idx_t>(main_path.size(), new_path.size());
	for (idx_t i = 0; i < schema_components; i++) {
		absl::StrAppend(&candidate, new_path[new_path.size() - schema_components + i].GetIdentifierName(), ".");
	}
	candidate += new_alias.GetAlias();
	return candidate;
}

std::vector<std::reference_wrapper<Binding>> BindContext::GetBindings(const BindingAlias &alias, ErrorData &out_error) {
	if (!alias.IsSet()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("BindingAlias is not set"));
	}
	std::vector<std::reference_wrapper<Binding>> matching_bindings;
	for (auto &binding : bindings_list) {
		if (binding->GetBindingAlias().Matches(alias)) {
			matching_bindings.push_back(*binding);
		}
	}
	if (matching_bindings.empty()) {
		// alias not found in this BindContext
		std::vector<std::string> candidates;
		for (auto &binding : bindings_list) {
			candidates.push_back(GetCandidateAlias(alias, binding->GetBindingAlias()));
		}
		auto main_alias = GetCandidateAlias(alias, alias);
		std::string candidate_str =
		    StringUtil::CandidatesMessage(StringUtil::TopNJaroWinkler(candidates, main_alias), "Candidate tables");
		out_error = ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
		                       ERR_MSG("Referenced table \"", main_alias, "\" not found!", candidate_str));
	}
	return matching_bindings;
}

irs::pg::SqlErrorData BindContext::AmbiguityError(const BindingAlias &alias,
                                                  const std::vector<std::reference_wrapper<Binding>> &bindings,
                                                  QueryLocation location) {
	D_ASSERT(bindings.size() > 1);
	// found multiple matching aliases
	std::string result = "(use: ";
	bool any_duplicate_alias = false;
	for (idx_t i = 0; i < bindings.size(); i++) {
		// find the minimum alias that uniquely describes this table reference
		auto &current_alias = bindings[i].get().GetBindingAlias();
		std::string minimum_alias;
		bool duplicate_alias = false;
		for (idx_t k = 0; k < bindings.size(); k++) {
			if (k == i) {
				continue;
			}
			auto &other_alias = bindings[k].get().GetBindingAlias();
			if (current_alias == other_alias) {
				duplicate_alias = true;
			}
			std::string new_minimum_alias = MinimumUniqueAlias(current_alias, other_alias);
			if (new_minimum_alias.size() > minimum_alias.size()) {
				minimum_alias = std::move(new_minimum_alias);
			}
		}
		if (duplicate_alias) {
			any_duplicate_alias = true;
			result = absl::StrCat("(duplicate alias \"", alias.ToString(),
			                      "\", explicitly alias one of the tables using \"AS my_alias\"");
		} else {
			absl::StrAppend(&result,
			                i == 0                       ? ""
			                : i + 1 == bindings.size() ? " or "
			                                             : ", ",
			                minimum_alias);
		}
	}
	result += ")";
	return SQL_ERROR_DATA(ERR_CODE(any_duplicate_alias ? ERRCODE_DUPLICATE_ALIAS : ERRCODE_AMBIGUOUS_ALIAS),
	                      ERR_MSG("Ambiguous reference to table \"", alias.ToString(), "\" ", result),
	                      CURSOR_POS(location));
}

optional_ptr<Binding> BindContext::GetBinding(const BindingAlias &alias, const Identifier &column_name,
                                              ErrorData &out_error, QueryLocation location) {
	auto matching_bindings = GetBindings(alias, out_error);
	if (matching_bindings.empty()) {
		// no bindings found
		return nullptr;
	}

	optional_ptr<Binding> result;
	// find the binding that this column name belongs to
	for (auto &binding_ref : matching_bindings) {
		auto &binding = binding_ref.get();
		if (!binding.HasMatchingBinding(column_name)) {
			continue;
		}
		if (result) {
			// we found multiple bindings that this column name belongs to - ambiguity
			THROW_SQL_ERROR_FROM_DATA(AmbiguityError(alias, matching_bindings, location));
		} else {
			result = &binding;
		}
	}
	if (!result) {
		// found the table binding - but could not find the column
		out_error = matching_bindings[0].get().ColumnNotFoundError(column_name);
	}
	return result;
}

optional_ptr<Binding> BindContext::GetBinding(const BindingAlias &alias, ErrorData &out_error,
                                              QueryLocation location) {
	auto matching_bindings = GetBindings(alias, out_error);
	if (matching_bindings.empty()) {
		return nullptr;
	}
	if (matching_bindings.size() > 1) {
		THROW_SQL_ERROR_FROM_DATA(AmbiguityError(alias, matching_bindings, location));
	}
	// found a single matching alias
	return &matching_bindings[0].get();
}

optional_ptr<Binding> BindContext::GetBinding(const Identifier &name, ErrorData &out_error, QueryLocation location) {
	return GetBinding(BindingAlias(name), out_error, location);
}

BindingAlias GetBindingAlias(ColumnRefExpression &colref) {
	auto &names = colref.ColumnNames();
	if (names.size() <= 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Cannot get binding alias from column ref unless it has 2 or more entries"));
	}
	// the last entry is the column name, the second-to-last is the table name
	// the remaining leading entries are the qualification: [catalog, schema path...] (a real table's reference always
	// carries the catalog, so for 4+ entries the leading entry is the catalog and the rest are the schema path)
	auto &table_name = names[names.size() - 2];
	if (names.size() == 2) {
		return BindingAlias(table_name);
	}
	if (names.size() == 3) {
		// schema.table.column
		return BindingAlias(names[0], table_name);
	}
	auto &catalog = names[0];
	std::vector<Identifier> schema_path(names.begin() + 1, names.end() - 2);
	return BindingAlias(catalog, schema_path, table_name);
}

Identifier BindContext::GetColumnDisplayName(ColumnRefExpression &colref) {
	auto &column_name = colref.GetColumnName();
	if (!colref.IsQualified()) {
		return column_name;
	}
	ErrorData error;
	auto binding = GetBinding(GetBindingAlias(colref), column_name, error);
	column_t column_index;
	if (!binding || !binding->TryGetBindingIndex(column_name, column_index) ||
	    column_index >= binding->GetColumnCount() ||
	    binding->GetColumnNames()[column_index].GetIdentifierName() != column_name.GetIdentifierName()) {
		return column_name;
	}
	return binding->GetColumnDisplayNames()[column_index];
}

BindResult BindContext::BindColumn(ColumnRefExpression &colref, idx_t depth) {
	if (!colref.IsQualified()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Could not bind alias ", SQLQuotedIdentifier::ToString(colref.GetColumnName()), "!"));
	}

	ErrorData error;
	BindingAlias alias;
	auto binding = GetBinding(GetBindingAlias(colref), colref.GetColumnName(), error);
	if (!binding) {
		return BindResult(std::move(error));
	}
	auto result = binding->Bind(colref, depth);
	if (!result.HasError()) {
		binder.CheckColumnRead(*binding, colref.GetColumnName());
	}
	return result;
}

std::string BindContext::BindColumn(PositionalReferenceExpression &ref, Identifier &table_name, Identifier &column_name) {
	idx_t total_columns = 0;
	idx_t current_position = ref.Index() - 1;
	for (auto &entry : bindings_list) {
		auto &binding = *entry;
		auto &column_names = binding.GetColumnNames();
		idx_t entry_column_count = column_names.size();
		if (ref.Index() == 0) {
			// this is a row id
			table_name = binding.GetAlias();
			column_name = "rowid";
			return std::string();
		}
		if (current_position < entry_column_count) {
			table_name = binding.GetAlias();
			column_name = column_names[current_position];
			return std::string();
		} else {
			total_columns += entry_column_count;
			current_position -= entry_column_count;
		}
	}
	return absl::StrCat("Positional reference ", ref.Index(), " out of range (total ", total_columns, " columns)");
}

std::unique_ptr<ColumnRefExpression> BindContext::PositionToColumn(PositionalReferenceExpression &ref) {
	Identifier table_name, column_name;

	std::string error = BindColumn(ref, table_name, column_name);
	if (!error.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE), ERR_MSG(error), CURSOR_POS(ref.GetQueryLocation()));
	}
	return std::make_unique<ColumnRefExpression>(column_name, table_name);
}

struct StarBindState {
	explicit StarBindState(std::vector<std::unique_ptr<ParsedExpression>> &new_select_list) : new_select_list(new_select_list) {
	}

	std::vector<std::unique_ptr<ParsedExpression>> &new_select_list;
	identifier_set_t excluded_columns;
	qualified_column_set_t excluded_qualified_columns;
	identifier_set_t replaced_columns;
	std::vector<Identifier> candidate_columns;
};

bool CheckExclusionList(StarExpression &expr, const QualifiedColumnName &qualified_name, StarBindState &state) {
	if (expr.ExcludeList().find(qualified_name) != expr.ExcludeList().end()) {
		state.excluded_qualified_columns.insert(qualified_name);
		return true;
	}
	return false;
}

bool HandleRename(StarExpression &expr, const QualifiedColumnName &qualified_name,
                  std::unique_ptr<ParsedExpression> &new_expr, StarBindState &state) {
	auto replace_entry = expr.ReplaceList().find(qualified_name.column);
	if (replace_entry != expr.ReplaceList().end()) {
		if (state.replaced_columns.find(replace_entry->first) == state.replaced_columns.end()) {
			new_expr = replace_entry->second->Copy();
			new_expr->SetAlias(replace_entry->first);
			state.replaced_columns.insert(replace_entry->first);
			state.excluded_columns.insert(replace_entry->first);
		} else {
			return false;
		}
	}
	auto rename_entry = expr.RenameList().find(qualified_name);
	if (rename_entry != expr.RenameList().end()) {
		new_expr->SetAlias(rename_entry->second);
	}
	return true;
}

std::string CandidateColumnMessage(const std::vector<Identifier> &candidate_columns, const Identifier &missing_column) {
	identifier_set_t unique_columns;
	std::vector<Identifier> candidates;
	for (auto &candidate_column : candidate_columns) {
		if (unique_columns.find(candidate_column) != unique_columns.end()) {
			continue;
		}
		unique_columns.insert(candidate_column);
		candidates.push_back(candidate_column);
	}
	auto closest_candidates = StringUtil::TopNJaroWinkler(IdentifiersToStrings(candidates), missing_column);
	return StringUtil::CandidatesMessage(closest_candidates, "Candidate bindings");
}

void BindContext::GenerateAllColumnExpressions(StarExpression &expr,
                                               std::vector<std::unique_ptr<ParsedExpression>> &new_select_list) {
	if (bindings_list.empty()) {
		if (!expr.RelationName().empty()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_TABLE),
			                ERR_MSG("missing FROM-clause entry for table \"", expr.RelationName().GetIdentifierName(), "\""));
		}
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("* expression without FROM clause!"));
	}
	StarBindState star_state(new_select_list);
	if (expr.RelationName().empty()) {
		// SELECT * case
		// PG convention: within one FROM item the USING columns come first, then the remaining columns in
		// table order. Independent FROM items are expanded one after another, so two joins that happen to
		// merge a column of the same name each keep their own copy of it -- `a NATURAL JOIN b, c NATURAL
		// JOIN d` is a c a c, not a a c c. Group the bindings by which ones a USING set ties together and
		// run the two passes inside each group.
		std::vector<std::vector<std::reference_wrapper<Binding>>> binding_groups;
		idx_t last_from_item = 0;
		for (idx_t i = 0; i < bindings_list.size(); i++) {
			auto from_item = i < binding_from_item.size() ? binding_from_item[i] : 0;
			if (binding_groups.empty() || from_item != last_from_item) {
				binding_groups.emplace_back();
				last_from_item = from_item;
			}
			binding_groups.back().push_back(*bindings_list[i]);
		}

		reference_set_t<UsingColumnSet> handled_using_columns;
		for (auto &group : binding_groups) {
			// Pass 1: emit this group's USING columns first, in USING clause order (PG convention)
			for (auto &using_column : using_columns) {
				auto &column_name = using_column.first;
				// Find the first binding of this group that has this USING column
				BindingAlias first_alias;
				for (auto &entry : group) {
					auto using_binding_ptr = GetUsingBinding(column_name, entry.get().GetBindingAlias());
					if (using_binding_ptr &&
					    handled_using_columns.find(*using_binding_ptr) == handled_using_columns.end()) {
						first_alias = entry.get().GetBindingAlias();
						break;
					}
				}
				if (!first_alias.IsSet()) {
					continue;
				}
				auto using_binding_ptr = GetUsingBinding(column_name, first_alias);
				if (!using_binding_ptr) {
					continue;
				}
				auto &using_binding = *using_binding_ptr;
				if (handled_using_columns.find(using_binding) != handled_using_columns.end()) {
					continue;
				}
				QualifiedColumnName qualified_column(first_alias, column_name);
				if (CheckExclusionList(expr, qualified_column, star_state)) {
					handled_using_columns.insert(using_binding);
					continue;
				}
				if (!using_binding.primary_binding.IsSet()) {
					std::unique_ptr<ParsedExpression> coalesce =
					    std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_COALESCE);
					for (auto &child_binding : using_binding.bindings) {
						coalesce->Cast<OperatorExpression>().GetChildrenMutable().push_back(
						    std::make_unique<ColumnRefExpression>(column_name, child_binding));
					}
					coalesce->SetAlias(column_name);
					if (HandleRename(expr, qualified_column, coalesce, star_state)) {
						new_select_list.push_back(std::move(coalesce));
					}
				} else {
					std::unique_ptr<ParsedExpression> new_expr = std::make_unique<ColumnRefExpression>(
					    column_name, using_binding.primary_binding);
					if (HandleRename(expr, qualified_column, new_expr, star_state)) {
						new_select_list.push_back(std::move(new_expr));
					}
				}
				handled_using_columns.insert(using_binding);
			}

			// Pass 2: emit this group's non-USING columns in table order
			for (auto &entry : group) {
				auto &binding = entry.get();
				auto &column_names = binding.GetColumnNames();
				auto &binding_alias = binding.GetBindingAlias();
				for (auto &column_name : column_names) {
					star_state.candidate_columns.push_back(column_name);
					QualifiedColumnName qualified_column(binding_alias, column_name);
					if (CheckExclusionList(expr, qualified_column, star_state)) {
						continue;
					}
					// skip USING columns (already emitted in pass 1)
					auto using_binding_ptr = GetUsingBinding(column_name, binding_alias);
					if (using_binding_ptr) {
						continue;
					}
					auto new_expr = CreateColumnReference(binding_alias, column_name,
					                                      ColumnBindType::DO_NOT_EXPAND_GENERATED_COLUMNS);
					if (HandleRename(expr, qualified_column, new_expr, star_state)) {
						new_select_list.push_back(std::move(new_expr));
					}
				}
			}
		}
	} else {
		// SELECT tbl.* case
		// SELECT struct.* case
		ErrorData error;
		auto binding = GetBinding(expr.RelationName(), error, expr.GetQueryLocation());
		bool is_struct_ref = false;
		if (!binding) {
			binding = GetMatchingBinding(expr.RelationName(), expr);
			if (!binding) {
				error.Throw();
			}
			is_struct_ref = true;
		}
		auto &binding_alias = binding->GetBindingAlias();
		auto &column_names = binding->GetColumnNames();
		auto &column_types = binding->GetColumnTypes();

		if (is_struct_ref) {
			auto col_idx = binding->GetBindingIndex(expr.RelationName());
			auto col_type = column_types[col_idx];
			if (col_type.id() != LogicalTypeId::STRUCT) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
				                ERR_MSG("Cannot extract field from expression \"", expr.ToString(),
				                        "\" because it is not a struct"),
				                CURSOR_POS(expr.GetQueryLocation()));
			}
			auto &struct_children = StructType::GetChildTypes(col_type);
			std::vector<Identifier> column_names(3);
			column_names[0] = binding->GetAlias();
			column_names[1] = expr.RelationName();
			for (auto &child : struct_children) {
				star_state.candidate_columns.push_back(child.first);
				QualifiedColumnName qualified_name(child.first);
				if (CheckExclusionList(expr, qualified_name, star_state)) {
					continue;
				}
				column_names[2] = child.first;
				std::unique_ptr<ParsedExpression> new_expr = std::make_unique<ColumnRefExpression>(column_names);
				if (HandleRename(expr, qualified_name, new_expr, star_state)) {
					new_select_list.push_back(std::move(new_expr));
				}
			}
		} else {
			for (auto &column_name : column_names) {
				star_state.candidate_columns.push_back(column_name);
				QualifiedColumnName qualified_name(binding_alias, column_name);
				if (CheckExclusionList(expr, qualified_name, star_state)) {
					continue;
				}
				auto new_expr =
				    CreateColumnReference(binding_alias, column_name, ColumnBindType::DO_NOT_EXPAND_GENERATED_COLUMNS);
				if (HandleRename(expr, qualified_name, new_expr, star_state)) {
					new_select_list.push_back(std::move(new_expr));
				}
			}
		}
	}

	if (binder.GetBindingMode() == BindingMode::EXTRACT_NAMES ||
	    binder.GetBindingMode() == BindingMode::EXTRACT_QUALIFIED_NAMES) {
		//! We only care about extracting the names of the referenced columns
		//! remove the exclude + replace lists
		expr.ExcludeListMutable().clear();
		expr.ReplaceListMutable().clear();
	}

	//! Verify correctness of the exclude list
	for (auto &excluded : expr.ExcludeList()) {
		if (star_state.excluded_qualified_columns.find(excluded) == star_state.excluded_qualified_columns.end()) {
			auto candidate_str = CandidateColumnMessage(star_state.candidate_columns, excluded.column);
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("Column ", excluded.ToDisplayString(), " in EXCLUDE list not found in ",
			                        expr.RelationName().empty() ? "FROM clause" : expr.RelationName().c_str(),
			                        candidate_str),
			                CURSOR_POS(expr.GetQueryLocation()));
		}
	}

	//! Verify correctness of the replace list
	for (auto &entry : expr.ReplaceList()) {
		if (star_state.excluded_columns.find(entry.first) == star_state.excluded_columns.end()) {
			auto candidate_str = CandidateColumnMessage(star_state.candidate_columns, entry.first);
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
			                ERR_MSG("Column ", SQLQuotedIdentifier::ToString(entry.first), " in REPLACE list not found in ",
			                        expr.RelationName().empty() ? std::string_view("FROM clause")
			                                                    : expr.RelationName().GetIdentifierName(),
			                        candidate_str),
			                CURSOR_POS(expr.GetQueryLocation()));
		}
	}
}

void BindContext::GetTypesAndNames(std::vector<Identifier> &result_names, std::vector<LogicalType> &result_types) {
	for (auto &binding_entry : bindings_list) {
		auto &binding = *binding_entry;
		auto &column_names = binding.GetColumnNames();
		auto &column_types = binding.GetColumnTypes();
		D_ASSERT(column_names.size() == column_types.size());
		for (idx_t i = 0; i < column_names.size(); i++) {
			result_names.push_back(column_names[i]);
			result_types.push_back(column_types[i]);
		}
	}
}

void BindContext::AddBinding(std::unique_ptr<Binding> binding) {
	binding_from_item.push_back(from_item_counter);
	bindings_list.push_back(std::move(binding));
}

static BindingAlias GetEntryAlias(ClientContext &context, const Identifier &alias, optional_ptr<StandardEntry> entry) {
	if (alias.empty() && entry && entry->schema_info->HasPendingVersion()) {
		auto &catalog = entry->ParentCatalog();
		auto transaction = catalog.GetCatalogTransaction(context);
		return BindingAlias(catalog.GetName(), entry->schema_info->Path(transaction.view), entry->name);
	}
	return Binding::GetAlias(alias, entry);
}

TableBinding &BindContext::AddBaseTable(TableIndex index, const Identifier &alias, const std::vector<Identifier> &names,
                                        const std::vector<LogicalType> &types, std::vector<ColumnIndex> &bound_column_ids,
                                        TableCatalogEntry &entry, virtual_column_map_t virtual_columns) {
	auto binding = std::make_unique<TableBinding>(GetEntryAlias(binder.context, alias, &entry), types, names, bound_column_ids,
	                                       &entry, index, std::move(virtual_columns));
	auto &result = *binding;
	AddBinding(std::move(binding));
	return result;
}

TableBinding &BindContext::AddBaseTable(TableIndex index, const Identifier &alias, const std::vector<Identifier> &names,
                                        const std::vector<LogicalType> &types, std::vector<ColumnIndex> &bound_column_ids,
                                        TableCatalogEntry &entry, bool add_virtual_columns) {
	virtual_column_map_t virtual_columns;
	if (add_virtual_columns) {
		virtual_columns = entry.GetVirtualColumns();
	}
	return AddBaseTable(index, alias, names, types, bound_column_ids, entry, std::move(virtual_columns));
}

void BindContext::AddTableFunction(TableIndex index, const Identifier &alias, const std::vector<Identifier> &names,
                                   const std::vector<LogicalType> &types, std::vector<ColumnIndex> &bound_column_ids,
                                   optional_ptr<StandardEntry> entry, virtual_column_map_t virtual_columns,
                                   std::vector<column_t> row_id_columns) {
	auto binding = std::make_unique<TableBinding>(GetEntryAlias(binder.context, alias, entry), types, names, bound_column_ids,
	                                       entry, index, std::move(virtual_columns), std::move(row_id_columns));
	if (entry && entry->type == CatalogType::TABLE_ENTRY) {
		binding->checks = binder.ReadChecks(*entry, TableRefUse::READ, AclMode::NoRights);
	}
	AddBinding(std::move(binding));
}

std::vector<Identifier> BindContext::AliasColumnNames(const Identifier &table_name, const std::vector<Identifier> &names,
                                                 const std::vector<Identifier> &column_aliases) {
	if (column_aliases.size() > names.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
		                ERR_MSG("table ", SQLQuotedIdentifier::ToString(table_name), " has ", names.size(),
		                        " columns available but ", column_aliases.size(), " columns specified"));
	}
	auto result = column_aliases;
	result.insert(result.end(), names.begin() + NumericCast<int64_t>(column_aliases.size()), names.end());
	return result;
}

void BindContext::AddSubquery(TableIndex index, const Identifier &alias, SubqueryRef &ref, BoundStatement &subquery) {
	auto names = AliasColumnNames(alias, subquery.names, ref.column_name_alias);
	AddGenericBinding(index, alias, names, subquery.types);
}

EntryBinding &BindContext::AddEntryBinding(TableIndex index, const Identifier &alias, const std::vector<Identifier> &names,
                                           const std::vector<LogicalType> &types, StandardEntry &entry) {
	auto binding = std::make_unique<EntryBinding>(GetEntryAlias(binder.context, alias, &entry), types, names, index, entry);
	auto &result = *binding;
	AddBinding(std::move(binding));
	return result;
}

EntryBinding &BindContext::AddView(TableIndex index, const Identifier &alias, SubqueryRef &ref,
                                   BoundStatement &subquery, ViewCatalogEntry &view) {
	auto names = AliasColumnNames(alias, subquery.names, ref.column_name_alias);
	return AddEntryBinding(index, alias, names, subquery.types, view.Cast<StandardEntry>());
}

void BindContext::AddSubquery(TableIndex index, const Identifier &alias, TableFunctionRef &ref,
                              BoundStatement &subquery) {
	auto names = AliasColumnNames(alias, subquery.names, ref.column_name_alias);
	AddGenericBinding(index, alias, names, subquery.types);
}

void BindContext::AddGenericBinding(TableIndex index, const Identifier &alias, const std::vector<Identifier> &names,
                                    const std::vector<LogicalType> &types, bool case_sensitive) {
	AddBinding(std::make_unique<Binding>(BindingType::BASE, BindingAlias(alias), types, names, index, case_sensitive));
}

optional_ptr<Binding> BindContext::GetBinding(TableIndex index) {
	for (auto &binding : bindings_list) {
		if (binding->GetIndex() == index) {
			return binding.get();
		}
	}
	return nullptr;
}

void BindContext::AddColumnAlias(TableIndex index, const Identifier &column_alias, column_t column_index) {
	for (auto &binding : bindings_list) {
		if (binding->GetIndex() == index) {
			binding->AddColumnAlias(column_alias, column_index);
			return;
		}
	}
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("AddColumnAlias - no binding found with the given table index"));
}

void BindContext::AddCTEBinding(std::unique_ptr<CTEBinding> binding) {
	for (auto &cte_binding : cte_bindings) {
		if (cte_binding->GetBindingAlias() == binding->GetBindingAlias()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_ALIAS),
			                ERR_MSG("Duplicate CTE binding \"", binding->GetBindingAlias().ToString(), "\" in query!"));
		}
	}
	cte_bindings.push_back(std::move(binding));
}

void BindContext::AddCTEBinding(TableIndex index, BindingAlias alias_p, const std::vector<Identifier> &names,
                                const std::vector<LogicalType> &types, CTEType cte_type) {
	auto binding = std::make_unique<CTEBinding>(std::move(alias_p), types, names, index, cte_type);
	AddCTEBinding(std::move(binding));
}

optional_ptr<CTEBinding> BindContext::GetCTEBinding(const BindingAlias &ctename) {
	for (auto &binding : cte_bindings) {
		if (binding->GetBindingAlias().Matches(ctename)) {
			return binding.get();
		}
	}
	return nullptr;
}

void BindContext::AddContext(BindContext other) {
	for (auto &binding : other.bindings_list) {
		AddBinding(std::move(binding));
	}
	for (auto &entry : other.using_columns) {
		for (auto &alias : entry.second) {
			using_columns[entry.first].insert(alias);
		}
	}
}

std::vector<BindingAlias> BindContext::GetBindingAliases() {
	std::vector<BindingAlias> result;
	for (auto &binding : bindings_list) {
		result.push_back(binding->GetBindingAlias());
	}
	return result;
}

void BindContext::RemoveContext(const std::vector<BindingAlias> &aliases) {
	for (auto &alias : aliases) {
		// remove the binding from any USING columns
		std::vector<Identifier> removed_using_columns;
		for (auto &using_sets : using_columns) {
			for (auto &using_set_ref : using_sets.second) {
				auto &using_set = using_set_ref.get();
				std::erase(using_set.bindings, alias);
				if (using_set.bindings.empty() || using_set.primary_binding == alias) {
					// if the using column is no longer referred to - remove it entirely
					removed_using_columns.push_back(using_sets.first);
				}
			}
		}
		for (auto &removed_col : removed_using_columns) {
			using_columns.erase(removed_col);
		}

		// remove the binding from the list of bindings
		std::erase_if(bindings_list, [&](std::unique_ptr<Binding> &x) { return x->GetBindingAlias() == alias; });
	}
}

} // namespace duckdb
