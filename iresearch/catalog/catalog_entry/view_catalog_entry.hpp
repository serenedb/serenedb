//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/view_catalog_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/standard_entry.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/common/types.hpp"
#include <vector>
#include "iresearch/common/thread.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/common/enums/view_security_type.hpp"

namespace duckdb {

struct CreateViewInfo;

enum class ViewBindState { BOUND, BINDING, UNBOUND };
enum class BindViewAction { BIND_IF_UNBOUND, FORCE_REBIND };

struct ViewColumnInfo {
	std::vector<LogicalType> types;
	std::vector<Identifier> names;
};

//! A view catalog entry
class ViewCatalogEntry : public StandardEntry {
public:
	static constexpr const CatalogType Type = CatalogType::VIEW_ENTRY;
	static constexpr const char *Name = "view";

public:
	//! Create a real TableCatalogEntry and initialize storage for it
	ViewCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateViewInfo &info);

	//! The query of the view
	std::unique_ptr<SelectStatement> query;
	//! The SQL query (if any)
	std::string sql;
	//! The set of aliases associated with the view
	std::vector<Identifier> aliases;
	//! The security type of the view
	ViewSecurityType security_type = ViewSecurityType::REGULAR_VIEW;

	bool security_invoker = false;
	idx_t rule_oid = 0;
	idx_t row_type_oid = 0;
	std::vector<ColumnAcl> column_acls;
	bool immutable_indexes = false;

	std::vector<idx_t> GetSubObjectOids() const override;
	bool BindsAsOwner() const;

	//! Returns the view column info, if the view is bound. Otherwise returns `nullptr`
	virtual std::shared_ptr<ViewColumnInfo> GetColumnInfo() const;
	//! Bind a view so we know the types / names returned by it
	virtual void BindView(ClientContext &context, BindViewAction action = BindViewAction::BIND_IF_UNBOUND);
	//! Update the view with a new set of types / names
	virtual void UpdateBinding(const std::vector<LogicalType> &types, const std::vector<Identifier> &names);
	Value GetColumnComment(idx_t column_index);
	std::span<const AclItem> ColumnAcl(idx_t column_index) const;
	//! Returns the bound name of a visible column
	Identifier ResolveColumnName(const Identifier &column_name) const;

public:
	std::unique_ptr<CreateInfo> GetInfo() const override;

	std::unique_ptr<CatalogEntry> AlterEntry(ClientContext &context, AlterInfo &info) override;

	std::unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;

	virtual const SelectStatement &GetQuery();

	std::string ToSQL() const override;

private:
	mutable absl::Mutex bind_lock;
	//! Columns returned by the view, if bound
	std::shared_ptr<ViewColumnInfo> view_columns;
	//! The current bind state of the view
	std::atomic<ViewBindState> bind_state;
	//! Current binding thread
	std::atomic<std::thread::id> bind_thread;
	//! The comments on the columns of the view: can be empty if there are no comments
	identifier_map_t<Value> column_comments;

private:
	void Initialize(CreateViewInfo &info);
};
} // namespace duckdb
