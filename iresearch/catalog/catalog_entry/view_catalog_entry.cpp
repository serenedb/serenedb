#include "iresearch/catalog/catalog_entry/view_catalog_entry.hpp"

#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/parser/parsed_data/create_view_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/comment_on_column_info.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void ViewCatalogEntry::Initialize(CreateViewInfo &info) {
	query = std::move(info.query);
	this->aliases = info.aliases;
	this->security_type = info.security_type;
	if (!info.types.empty()) {
		bind_state = ViewBindState::BOUND;
		view_columns = std::make_shared<ViewColumnInfo>();
		view_columns->types = info.types;
		view_columns->names = info.names;
		QueryResult::DeduplicateColumns(view_columns->names);
		if (view_columns->types.size() != view_columns->names.size()) {
			throw InvalidInputException(
			    "Error creating view %s - view types / names size mismatch (%d types, %d names)", name,
			    view_columns->types.size(), view_columns->names.size());
		}
	}
	this->temporary = info.temporary;
	this->sql = info.sql;
	this->internal = info.internal;
	this->dependencies = info.dependencies;
	this->comment = info.comment;
	this->tags = info.tags;
	this->permissions = info.permissions;
	this->column_comments = info.column_comments_map;
	this->security_invoker = info.security_invoker;
	this->rule_oid = AssignPostgresOid(catalog, info.internal, info.rule_oid, 1);
	this->row_type_oid = AssignPostgresOid(catalog, info.internal, info.row_type_oid, 2);
	this->column_acls = info.column_acls;
	this->immutable_indexes = info.immutable_indexes;
}

ViewCatalogEntry::ViewCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateViewInfo &info)
    : StandardEntry(CatalogType::VIEW_ENTRY, schema, catalog, info.GetViewName(), info.oid),
      bind_state(ViewBindState::UNBOUND) {
	Initialize(info);
}

std::unique_ptr<CreateInfo> ViewCatalogEntry::GetInfo() const {
	auto result = std::make_unique<CreateViewInfo>();
	result->SetQualifiedName(GetQualifiedName(name));
	result->sql = sql;
	result->query = query ? irs::utils::downCast<SelectStatement>(query->Copy()) : nullptr;
	result->aliases = aliases;
	result->security_type = security_type;
	auto view_columns = GetColumnInfo();
	if (view_columns) {
		result->names = view_columns->names;
		result->types = view_columns->types;
	}
	result->temporary = temporary;
	result->dependencies = dependencies;
	result->comment = comment;
	result->tags = tags;
	result->permissions = permissions;
	result->column_comments_map = column_comments;
	result->security_invoker = security_invoker;
	result->rule_oid = rule_oid;
	result->row_type_oid = row_type_oid;
	result->column_acls = column_acls;
	result->immutable_indexes = immutable_indexes;
	return std::move(result);
}

std::vector<idx_t> ViewCatalogEntry::GetSubObjectOids() const {
	std::vector<idx_t> oids;
	for (auto oid : {rule_oid, row_type_oid}) {
		if (oid) {
			oids.push_back(oid);
		}
	}
	return oids;
}

bool ViewCatalogEntry::BindsAsOwner() const {
	return PermissionsOf(*this).owner != 0 && !ParentCatalog().IsTemporaryCatalog();
}

static void CheckViewReplacement(ClientContext &context, ViewCatalogEntry &view, const CreateViewInfo &definition) {
	auto columns = view.GetColumnInfo();
	if (!columns) {
		view.BindView(context);
		columns = view.GetColumnInfo();
	}
	const auto column_name = [](const auto &names, const auto &column_aliases, idx_t i) -> const Identifier & {
		return i < column_aliases.size() ? column_aliases[i] : names[i];
	};
	if (definition.types.size() < columns->types.size()) {
		throw BinderException("cannot drop columns from view");
	}
	const IdentifierEquality same_name {view.ParentCatalog().IsCaseSensitive()};
	for (idx_t i = 0; i < columns->types.size(); i++) {
		const auto &old_name = column_name(columns->names, view.aliases, i);
		const auto &new_name = column_name(definition.names, definition.aliases, i);
		if (!same_name(old_name, new_name)) {
			throw BinderException("cannot change name of view column \"%s\" to \"%s\"",
			                      old_name.GetIdentifierName(), new_name.GetIdentifierName());
		}
		if (columns->types[i] != definition.types[i]) {
			throw BinderException("cannot change data type of view column \"%s\" from %s to %s",
			                      old_name.GetIdentifierName(), columns->types[i].ToString(),
			                      definition.types[i].ToString());
		}
	}
}

std::unique_ptr<CatalogEntry> ViewCatalogEntry::AlterEntry(ClientContext &context, AlterInfo &info) {
	D_ASSERT(!internal);

	if (info.type == AlterType::REPLACE_DEFINITION) {
		auto &definition = info.Cast<ReplaceDefinitionInfo>().definition->Cast<CreateViewInfo>();
		if (info.bind_mode != AlterBindMode::SKIP_BINDING) {
			CheckViewReplacement(context, *this, definition);
		}
		auto replaced = definition.Copy();
		auto &replaced_view = replaced->Cast<CreateViewInfo>();
		replaced_view.comment = comment;
		replaced_view.tags = tags;
		replaced_view.column_comments_map = column_comments;
		replaced_view.rule_oid = rule_oid;
		replaced_view.row_type_oid = row_type_oid;
		replaced_view.column_acls = column_acls;
		return std::make_unique<ViewCatalogEntry>(catalog, ParentSchema(context), replaced_view);
	}

	if (info.type == AlterType::ALTER_PERMISSIONS) {
		auto result = Copy(context);
		auto &view = result->Cast<ViewCatalogEntry>();
		info.Cast<AlterPermissionsInfo>().ApplyTo(view.permissions, type, &view.column_acls);
		return result;
	}

	// Column comments have a special alter type
	if (info.type == AlterType::SET_COLUMN_COMMENT) {
		auto &comment_on_column_info = info.Cast<SetColumnCommentInfo>();
		auto resolved_column_name = ResolveColumnName(comment_on_column_info.column_name);
		auto copied_view = Copy(context);
		// apply the comment to the view
		auto &copied_view_entry = copied_view->Cast<ViewCatalogEntry>();
		copied_view_entry.column_comments[resolved_column_name] = comment_on_column_info.comment_value;
		return copied_view;
	}

	return CatalogEntry::AlterEntry(context, info);
}

std::shared_ptr<ViewColumnInfo> ViewCatalogEntry::GetColumnInfo() const {
	return std::atomic_load(&view_columns);
}

Value ViewCatalogEntry::GetColumnComment(idx_t column_index) {
	auto view_columns = GetColumnInfo();
	if (!view_columns) {
		throw InternalException("ViewCatalogEntry::GetColumnComment called - but view has not been bound yet");
	}
	auto &names = view_columns->names;
	if (column_index >= names.size()) {
		return Value();
	}
	auto &name = names[column_index];
	auto entry = column_comments.find(name);
	if (entry != column_comments.end()) {
		return entry->second;
	}
	return Value();
}

std::span<const AclItem> ViewCatalogEntry::ColumnAcl(idx_t column_index) const {
	if (column_acls.empty()) {
		return {};
	}
	return FindColumnAcl(column_acls,
	                     column_index < aliases.size() ? aliases[column_index] : GetColumnInfo()->names[column_index]);
}

Identifier ViewCatalogEntry::ResolveColumnName(const Identifier &column_name) const {
	auto view_columns = GetColumnInfo();
	if (!view_columns) {
		return column_name;
	}
	auto &names = view_columns->names;
	const IdentifierEquality same_name {ParentCatalog().IsCaseSensitive()};
	for (idx_t i = 0; i < names.size(); i++) {
		auto &visible_name = i < aliases.size() ? aliases[i] : names[i];
		if (same_name(visible_name, column_name)) {
			return names[i];
		}
	}
	throw BinderException("View %s does not have a column with name %s", name, column_name);
}

void ViewCatalogEntry::BindView(ClientContext &context) {
	if (bind_state == ViewBindState::BINDING && bind_thread == ThreadUtil::GetThreadId()) {
		throw InvalidInputException("View %s was requested to be bound but this thread is already binding that "
		                            "view - this likely means the view was attempted to be bound recursively",
		                            name);
	}
	absl::MutexLock guard(bind_lock);
	if (view_columns) {
		// already bound
		return;
	}
	auto prev_bind_state = bind_state.load();
	bind_state = ViewBindState::BINDING;
	bind_thread = ThreadUtil::GetThreadId();
	try {
		auto columns = std::make_shared<ViewColumnInfo>();
		const bool as_owner = BindsAsOwner();
		Binder::BindView(context, as_owner ? RoleAccess::System() : Role(context), GetQuery(),
		                 ParentCatalog().GetName(), ParentSchema(context).name, nullptr, nullptr, as_owner, aliases,
		                 columns->types, columns->names);
		std::atomic_store(&view_columns, columns);
	} catch (...) {
		bind_state = prev_bind_state;
		bind_thread = std::thread::id {};
		throw;
	}
	bind_state = ViewBindState::BOUND;
	bind_thread = std::thread::id {};
}

void ViewCatalogEntry::UpdateBinding(const std::vector<LogicalType> &types_p, const std::vector<Identifier> &names_p) {
	auto columns = std::atomic_load(&view_columns);
	if (columns && columns->types == types_p && columns->names == names_p) {
		// already bound with the current info
		return;
	}
	absl::MutexLock guard(bind_lock);
	auto new_columns = std::make_shared<ViewColumnInfo>();
	new_columns->types = types_p;
	new_columns->names = names_p;
	QueryResult::DeduplicateColumns(new_columns->names);
	std::atomic_store(&view_columns, new_columns);
	bind_state = ViewBindState::BOUND;
}

std::string ViewCatalogEntry::ToSQL() const {
	if (sql.empty()) {
		//! Return empty sql with view name so pragma view_tables don't complain
		return sql;
	}
	auto info = GetInfo();
	info->StripCatalogQualification();
	auto result = info->ToString();
	return result;
}

const SelectStatement &ViewCatalogEntry::GetQuery() {
	return *query;
}

std::unique_ptr<CatalogEntry> ViewCatalogEntry::Copy(ClientContext &context) const {
	D_ASSERT(!internal);
	auto create_info = GetInfo();

	return std::make_unique<ViewCatalogEntry>(catalog, ParentSchema(context), create_info->Cast<CreateViewInfo>());
}

} // namespace duckdb
