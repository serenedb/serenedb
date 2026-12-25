//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/bind_context.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/identifier.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/column_index.hpp"
#include "iresearch/common/insertion_order_preserving_map.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/parser/qualified_name_set.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/table_binding.hpp"

#include <absl/functional/function_ref.h>

namespace duckdb {
class Binder;
class LogicalGet;
struct BoundStatement;
struct CaseCheck;

class StarExpression;

class TableCatalogEntry;
class TableFunctionCatalogEntry;

struct UsingColumn {
	BindingAlias binding;
	Identifier name;
};

struct UsingColumnSet {
	UsingColumn primary;
	std::vector<UsingColumn> columns;
};

enum class ColumnBindType { EXPAND_GENERATED_COLUMNS, DO_NOT_EXPAND_GENERATED_COLUMNS };

//! The BindContext object keeps track of all the tables and columns that are
//! encountered during the binding process.
class BindContext {
public:
	BindContext(Binder &binder, optional_ptr<const Binder> parent);

public:
	//! Given a column name, find the matching table it belongs to. Throws an
	//! exception if no table has a column of the given name.
	optional_ptr<Binding> GetMatchingBinding(const Identifier &column_name,
	                                         QueryErrorContext context = QueryErrorContext());
	//! Like GetMatchingBinding, but instead of throwing an error if multiple tables have the same binding it will
	//! return a list of all the matching ones
	std::vector<std::reference_wrapper<Binding>> GetMatchingBindings(const Identifier &column_name);
	//! Like GetMatchingBindings, but returns the top 3 most similar bindings (in levenshtein distance) instead of the
	//! matching ones
	std::vector<Identifier> GetSimilarBindings(const Identifier &column_name);

	optional_ptr<CTEBinding> GetCTEBinding(const BindingAlias &ctename);
	//! Binds a column expression to the base table. Returns the bound expression
	//! or throws an exception if the column could not be bound.
	BindResult BindColumn(ColumnRefExpression &colref, idx_t depth);
	Identifier GetColumnDisplayName(ColumnRefExpression &colref);
	std::string BindColumn(PositionalReferenceExpression &ref, Identifier &table_name, Identifier &column_name);
	std::unique_ptr<ColumnRefExpression> PositionToColumn(PositionalReferenceExpression &ref);

	std::unique_ptr<ParsedExpression> ExpandGeneratedColumn(TableBinding &table_binding, const Identifier &column_name);
	std::unique_ptr<ParsedExpression> CreateRowMarker(Binding &binding);
	optional_ptr<Binding> GetMarkedBinding(ColumnRefExpression &marker);
	std::unique_ptr<ParsedExpression> NullWithoutRow(Binding &binding, std::unique_ptr<ParsedExpression> value);
	static optional_ptr<CaseCheck> GetNullableValue(ParsedExpression &expr);
	static optional_ptr<CaseCheck> GetNullableRow(ParsedExpression &expr);

	std::unique_ptr<ParsedExpression>
	CreateColumnReference(const BindingAlias &table_alias, const Identifier &column_name,
	                      ColumnBindType bind_type = ColumnBindType::EXPAND_GENERATED_COLUMNS);

	//! Generate column expressions for all columns that are present in the
	//! referenced tables. This is used to resolve the * expression in a
	//! selection list.
	void GenerateAllColumnExpressions(StarExpression &expr, std::vector<std::unique_ptr<ParsedExpression>> &new_select_list);

	const std::vector<std::unique_ptr<Binding>> &GetBindingsList() {
		return bindings_list;
	}
	std::vector<BindingAlias> GetBindingAliases();

	void GetTypesAndNames(std::vector<Identifier> &result_names, std::vector<LogicalType> &result_types);

	//! Adds a base table with the given alias to the BindContext.
	TableBinding &AddBaseTable(TableIndex index, const Identifier &alias, const std::vector<Identifier> &names,
	                           const std::vector<LogicalType> &types, std::vector<ColumnIndex> &bound_column_ids,
	                           TableCatalogEntry &entry, bool add_row_id = true);
	TableBinding &AddBaseTable(TableIndex index, const Identifier &alias, const std::vector<Identifier> &names,
	                           const std::vector<LogicalType> &types, std::vector<ColumnIndex> &bound_column_ids,
	                           TableCatalogEntry &entry, virtual_column_map_t virtual_columns);
	//! Adds a call to a table function with the given alias to the BindContext.
	void AddTableFunction(TableIndex index, const Identifier &alias, const std::vector<Identifier> &names,
	                      const std::vector<LogicalType> &types, std::vector<ColumnIndex> &bound_column_ids,
	                      optional_ptr<StandardEntry> entry, virtual_column_map_t virtual_columns,
	                      std::vector<column_t> row_id_columns = {});
	//! Adds a table view with a given alias to the BindContext.
	EntryBinding &AddView(TableIndex index, const Identifier &alias, SubqueryRef &ref, BoundStatement &subquery,
	                      ViewCatalogEntry &view);
	//! Adds a subquery with a given alias to the BindContext.
	void AddSubquery(TableIndex index, const Identifier &alias, SubqueryRef &ref, BoundStatement &subquery);
	//! Adds a subquery with a given alias to the BindContext.
	void AddSubquery(TableIndex index, const Identifier &alias, TableFunctionRef &ref, BoundStatement &subquery);
	//! Adds a binding to a catalog entry with a given alias to the BindContext.
	EntryBinding &AddEntryBinding(TableIndex index, const Identifier &alias, const std::vector<Identifier> &names,
	                              const std::vector<LogicalType> &types, StandardEntry &entry);
	//! Adds a base table with the given alias to the BindContext.
	void AddGenericBinding(TableIndex index, const Identifier &alias, const std::vector<Identifier> &names,
	                       const std::vector<LogicalType> &types, bool table_columns = false);

	//! Registers an alternative name for a column of the binding with the given index
	//! The alias can be bound like a regular column, but is not emitted by *
	void AddColumnAlias(TableIndex index, const Identifier &column_alias, column_t column_index);

	//! Adds a base table with the given alias to the CTE BindContext.
	//! We need this to correctly bind recursive CTEs with multiple references.
	void AddCTEBinding(TableIndex index, BindingAlias alias, const std::vector<Identifier> &names,
	                   const std::vector<LogicalType> &types, CTEType cte_type = CTEType::CAN_BE_REFERENCED);
	void AddCTEBinding(std::unique_ptr<CTEBinding> binding);

	//! Add an implicit join condition (e.g. USING (x))
	void AddUsingBinding(UsingColumnSet &set);

	void AddUsingBindingSet(std::unique_ptr<UsingColumnSet> set);

	//! Returns any using column set for the given column name, or nullptr if there is none. On conflict (multiple using
	//! column sets with the same name) throw an exception.
	optional_ptr<UsingColumnSet> GetUsingBinding(const Identifier &column_name);
	//! Returns any using column set for the given column name, or nullptr if there is none
	optional_ptr<UsingColumnSet> GetUsingBinding(const Identifier &column_name, Binding &binding);
	//! Erase a using binding from the set of using bindings
	void RemoveUsingBinding(UsingColumnSet &set);
	//! Transfer a using binding from one bind context to this bind context
	void TransferUsingBinding(BindContext &current_context, optional_ptr<UsingColumnSet> current_set,
	                          UsingColumnSet &new_set);

	const Identifier &GetRegisteredColumnName(const Identifier &column_name);

	//! Alias a set of column names for the specified table, using the original names if there are not enough aliases
	//! specified.
	static std::vector<Identifier> AliasColumnNames(const Identifier &table_name, const std::vector<Identifier> &names,
	                                           const std::vector<Identifier> &column_aliases);

	//! Add all the bindings from a BindContext to this BindContext. The other BindContext is destroyed in the process.
	void AddContext(BindContext other);
	//! For semi and anti joins we remove the binding context of the right table after binding the condition.
	void RemoveContext(const std::vector<BindingAlias> &aliases);

	//! Gets a binding of the specified name. Returns a nullptr and sets the out_error if the binding could not be
	//! found.
	optional_ptr<Binding> GetBinding(const Identifier &name, ErrorData &out_error);

	optional_ptr<Binding> GetBinding(const BindingAlias &alias, ErrorData &out_error);

	optional_ptr<Binding> GetBinding(const BindingAlias &alias, const Identifier &column_name, ErrorData &out_error);

	optional_ptr<Binding> GetBinding(TableIndex index);

	//! Get all bindings that match a specific binding alias - returns an error if none match
	std::vector<std::reference_wrapper<Binding>> GetBindings(const BindingAlias &alias, ErrorData &out_error);

private:
	void AddBinding(std::unique_ptr<Binding> binding);
	optional_ptr<Binding> FindInScopes(absl::FunctionRef<optional_ptr<Binding>(BindContext &)> find);
	static std::string AmbiguityException(const BindingAlias &alias, const std::vector<std::reference_wrapper<Binding>> &bindings);

public:
	//! Starts a new top-level FROM item (the operands of an implicit, i.e. comma, cross join). `SELECT *`
	//! expands one item at a time, so a USING column merged inside one item stays with that item.
	void BeginFromItem() {
		from_item_counter++;
	}
	bool CaseSensitiveColumns() const {
		return case_sensitive_columns;
	}

private:
	Binder &binder;
	bool case_sensitive_columns;
	//! The list of bindings in insertion order
	std::vector<std::unique_ptr<Binding>> bindings_list;
	//! The FROM item each entry of bindings_list belongs to
	std::vector<idx_t> binding_from_item;
	idx_t from_item_counter = 0;
	//! The set of columns used in USING join conditions, in USING clause order
	InsertionOrderPreservingMap<reference_set_t<UsingColumnSet>, Identifier> using_columns {
	    IdentifierHashFunction(true), IdentifierEquality(true)};
	//! The set of CTE bindings
	std::vector<std::unique_ptr<CTEBinding>> cte_bindings;
};
} // namespace duckdb
