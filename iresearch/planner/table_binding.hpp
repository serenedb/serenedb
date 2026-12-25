//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/table_binding.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/role_graph.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/catalog/catalog_entry/table_column_type.hpp"
#include "iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp"
#include "iresearch/planner/binding_alias.hpp"
#include "iresearch/common/column_index.hpp"
#include "iresearch/common/table_column.hpp"
#include "iresearch/planner/bound_statement.hpp"

namespace duckdb {
class BindContext;
class BoundQueryNode;
class ColumnRefExpression;
class SubqueryRef;
class LogicalGet;
class TableCatalogEntry;
class TableFunctionCatalogEntry;
class StandardEntry;
struct ColumnBinding;

enum class BindingType { BASE, TABLE, DUMMY, CATALOG_ENTRY, CTE };

struct RelationChecks {
	optional_ptr<const RoleAccess> role;
	idx_t reference = 0;
};

//! A Binding represents a binding to a table, table-producing function or subquery with a specified table index.
struct Binding {
	Binding(BindingType binding_type, BindingAlias alias, std::vector<LogicalType> types, std::vector<Identifier> names,
	        TableIndex index, bool case_sensitive = true);
	virtual ~Binding() = default;

public:
	bool TryGetBindingIndex(const Identifier &column_name, column_t &column_index);
	column_t GetBindingIndex(const Identifier &column_name);
	bool HasMatchingBinding(const Identifier &column_name);
	//! Register an alternative name for an existing column - the alias can be bound, but is hidden from *
	void AddColumnAlias(const Identifier &column_alias, column_t column_index);
	//! Returns the name under which a column is registered in this binding (this can differ from the provided name
	//! because of case insensitivity, or because the column is referenced through a column alias)
	const Identifier &GetRegisteredColumnName(const Identifier &column_name);
	virtual ErrorData ColumnNotFoundError(const Identifier &column_name) const;
	virtual BindResult Bind(ColumnRefExpression &colref, idx_t depth);
	virtual optional_ptr<StandardEntry> GetStandardEntry();
	const Identifier &GetAlias() const;

	BindingType GetBindingType();
	const BindingAlias &GetBindingAlias();
	TableIndex GetIndex();
	const std::vector<LogicalType> &GetColumnTypes();
	const std::vector<Identifier> &GetColumnNames();
	const std::vector<Identifier> &GetColumnDisplayNames();
	idx_t GetColumnCount();
	void SetColumnType(idx_t col_idx, LogicalType type);
	//! Marks this binding as the NULL-producing side of an outer join
	void SetNullExtended();
	bool IsNullExtended() const;

	static BindingAlias GetAlias(const Identifier &explicit_alias, optional_ptr<StandardEntry> entry);

public:
	template <class TARGET>
	TARGET &Cast() {
		if (binding_type != TARGET::TYPE) {
			throw InternalException("Failed to cast binding to type - binding type mismatch");
		}
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		if (binding_type != TARGET::TYPE) {
			throw InternalException("Failed to cast binding to type - binding type mismatch");
		}
		return reinterpret_cast<const TARGET &>(*this);
	}

protected:
	void Initialize();
	optional_ptr<const std::pair<const Identifier, column_t>> FindColumn(const Identifier &column_name) const;
	//! Set the alias of the column reference to the name under which the column is registered in this binding
	void SetBoundColumnAlias(ColumnRefExpression &colref);

protected:
	//! The type of Binding
	BindingType binding_type;
	//! The alias of the binding
	BindingAlias alias;
	//! The table index of the binding
	TableIndex index;
	//! The types of the bound columns
	std::vector<LogicalType> types;
	//! Column names of the subquery
	std::vector<Identifier> names;
	std::vector<Identifier> display_names;
	//! Name -> index for the names
	identifier_map_t<column_t> name_map;
	identifier_map_t<column_t> exact_name_map {0, IdentifierHashFunction(true), IdentifierEquality(true)};
	//! Whether rows of this binding can be NULL-extended by an outer join
	bool null_extended = false;

public:
	RelationChecks checks;
};

struct EntryBinding : public Binding {
public:
	static constexpr const BindingType TYPE = BindingType::CATALOG_ENTRY;

public:
	EntryBinding(BindingAlias alias, std::vector<LogicalType> types, std::vector<Identifier> names, TableIndex index,
	             StandardEntry &entry, bool case_sensitive = true);
	StandardEntry &entry;

public:
	optional_ptr<StandardEntry> GetStandardEntry() override;
};

//! TableBinding is exactly like the Binding, except it keeps track of which columns were bound in the linked LogicalGet
//! node for projection pushdown purposes.
struct TableBinding : public Binding {
public:
	static constexpr const BindingType TYPE = BindingType::TABLE;

public:
	TableBinding(BindingAlias alias, std::vector<LogicalType> types, std::vector<Identifier> names,
	             std::vector<ColumnIndex> &bound_column_ids, optional_ptr<StandardEntry> entry, TableIndex index,
	             virtual_column_map_t virtual_columns, std::vector<column_t> row_id_columns = {},
	             bool case_sensitive = true);

	//! A reference to the set of bound column ids
	std::vector<ColumnIndex> &bound_column_ids;
	//! The underlying catalog entry (if any)
	optional_ptr<StandardEntry> entry;
	//! Virtual columns
	virtual_column_map_t virtual_columns;
	std::vector<column_t> row_id_columns;

public:
	std::unique_ptr<ParsedExpression> ExpandGeneratedColumn(ClientContext &context, const Identifier &column_name);
	BindResult Bind(ColumnRefExpression &colref, idx_t depth) override;
	optional_ptr<StandardEntry> GetStandardEntry() override;
	ErrorData ColumnNotFoundError(const Identifier &column_name) const override;
	optional_idx RowIdColumn() const;

protected:
	ColumnBinding GetColumnBinding(column_t column_index);

private:
	idx_t FindBoundColumn(column_t column_index);

	irs::containers::NodeHashMap<column_t, idx_t> bound_positions;
	const ColumnIndex *indexed_ids = nullptr;
	idx_t indexed_count = 0;
};

//! DummyBinding is like the Binding, except the alias and index are set by default.
//! Used for binding lambdas and macro parameters.
struct DummyBinding : public Binding {
public:
	static constexpr const BindingType TYPE = BindingType::DUMMY;
	// NOTE: changing this string conflicts with the storage version
	static constexpr const char *DUMMY_NAME = "0_macro_parameters";
	static constexpr const char *VALUES_NAME = "0_macro_values_";

public:
	DummyBinding(std::vector<LogicalType> types, std::vector<Identifier> names, std::string dummy_name);

	//! Arguments (for macros)
	std::vector<std::unique_ptr<ParsedExpression>> *arguments;
	//! The name of the dummy binding
	Identifier dummy_name;

public:
	//! Binding macros
	BindResult Bind(ColumnRefExpression &col_ref, idx_t depth) override;
	//! Binding lambdas
	BindResult Bind(LambdaRefExpression &lambda_ref, idx_t depth);

	//! Returns a copy of the col_ref parameter as a parsed expression
	std::unique_ptr<ParsedExpression> ParamToArg(ColumnRefExpression &col_ref);
};

enum class CTEType { CAN_BE_REFERENCED, CANNOT_BE_REFERENCED };
struct CTEBinding;

struct CTEBindState {
	CTEBindState(Binder &parent_binder, QueryNode &cte_def, const std::vector<Identifier> &aliases,
	             optional_ptr<const TriggerCatalogEntry> trigger);
	~CTEBindState();

	Binder &parent_binder;
	QueryNode &cte_def;
	const std::vector<Identifier> &aliases;
	optional_ptr<const TriggerCatalogEntry> trigger;
	idx_t active_binder_count;
	std::shared_ptr<Binder> query_binder;
	BoundStatement query;
	std::vector<Identifier> names;
	std::vector<LogicalType> types;

public:
	bool IsBound() const;
	void Bind(CTEBinding &binding);
};

struct CTEBinding : public Binding {
public:
	static constexpr const BindingType TYPE = BindingType::CTE;

public:
	CTEBinding(BindingAlias alias, std::vector<LogicalType> types, std::vector<Identifier> names, TableIndex index, CTEType type,
	           bool case_sensitive = true);
	CTEBinding(BindingAlias alias, std::shared_ptr<CTEBindState> bind_state, TableIndex index, bool case_sensitive = true);

public:
	bool CanBeReferenced() const;
	bool IsReferenced() const;
	void Reference();

	bool trigger_generated = false;
	optional_ptr<const Binder> recursive_term;
	QueryLocation recursive_reference;

private:
	CTEType cte_type;
	idx_t reference_count;
	std::shared_ptr<CTEBindState> bind_state;
};

} // namespace duckdb
