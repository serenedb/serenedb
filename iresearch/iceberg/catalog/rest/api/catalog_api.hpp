
#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/enums/http_status_code.hpp"
#include "iresearch/common/http_util.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_data/create_secret_info.hpp"

#include "iresearch/iceberg/catalog/rest/api/url_utils.hpp"
#include "iresearch/iceberg/iceberg_attach.hpp"
#include "iresearch/iceberg/rest_catalog/objects/list.hpp"
#include "iresearch/iceberg/rest_catalog/objects/load_view_result.hpp"

namespace duckdb {

class IcebergCatalog;
struct IcebergCreateTableRequest;
class IcebergSchemaEntry;
class IcebergTableSchemaVersion;

struct IRCAPISchema {
	//! The (potentially multiple) levels that the namespace is made up of
	vector<string> items;
	string catalog_name;
};

enum class IRCEntryLookupStatus : uint8_t { EXISTS = 0, NOT_FOUND = 1, API_ERROR = 2 };

// Some API responses have error messages that need to be checked before being raised
// to the user, since sometimes is does not mean whole operation has failed.
// Ex: Glue will return an error when trying to get the metadata for a non-iceberg table during a list tables operation
//     The complete operation did not fail, just getting metadata for one table
template <typename T>
class APIResult {
public:
	APIResult() {};

	T result_;
	HTTPStatusCode status_;
	optional<rest_api_objects::IcebergErrorResponse> error_;
};

using IcebergLoadTableResult = APIResult<unique_ptr<const rest_api_objects::LoadTableResult>>;
using IcebergLoadViewResult = APIResult<unique_ptr<const rest_api_objects::LoadViewResult>>;

//! Owns the request inputs; execution only fetches and parses view metadata.
//! SQL interpretation and transaction publication remain the caller's responsibility.
class IcebergLoadViewRequest {
public:
	using Result = IcebergLoadViewResult;

	IcebergLoadViewRequest(vector<string> namespace_items, string view_name);
	IcebergLoadViewResult Execute(ClientContext &context, IcebergCatalog &catalog) const;

private:
	vector<string> namespace_items;
	string view_name;
};

//! Owns the request inputs; execution only fetches and parses a response.
//! The caller supplies a live context and catalog and owns cache lookup and result publication.
class IcebergLoadTableRequest {
public:
	using Result = IcebergLoadTableResult;

	IcebergLoadTableRequest(vector<string> namespace_items, string table_name);
	IcebergLoadTableResult Execute(ClientContext &context, IcebergCatalog &catalog) const;

private:
	vector<string> namespace_items;
	string table_name;
};

//! A refused table listing is distinct from a successful, empty listing.
using IcebergListTablesResult = optional<vector<rest_api_objects::TableIdentifier>>;
//! Schema listings retain already collected results if a subsequent page is refused; complete is false then.
struct IcebergListSchemasResult {
	vector<IRCAPISchema> schemas;
	bool complete = true;
};
//! A refused view listing is distinct from an empty listing (including a missing namespace).
using IcebergListViewsResult = optional<vector<rest_api_objects::TableIdentifier>>;

//! Owns the namespace; execution fetches all pages without publishing view entries.
class IcebergListViewsRequest {
public:
	using Result = IcebergListViewsResult;

	explicit IcebergListViewsRequest(vector<string> namespace_items);
	IcebergListViewsResult Execute(ClientContext &context, IcebergCatalog &catalog) const;

private:
	vector<string> namespace_items;
};

//! Owns the namespace; execution fetches all pages without publishing catalog entries.
class IcebergListTablesRequest {
public:
	using Result = IcebergListTablesResult;

	explicit IcebergListTablesRequest(vector<string> namespace_items);
	IcebergListTablesResult Execute(ClientContext &context, IcebergCatalog &catalog) const;

private:
	vector<string> namespace_items;
};

//! Owns the parent namespace; execution includes pagination and configured nested-namespace traversal.
class IcebergListSchemasRequest {
public:
	using Result = IcebergListSchemasResult;

	explicit IcebergListSchemasRequest(vector<string> parent);
	IcebergListSchemasResult Execute(ClientContext &context, IcebergCatalog &catalog) const;

private:
	vector<string> parent;
};

class CommitResult {
public:
	CommitResult() {
	}

public:
	bool Success() const {
		return success;
	}
	bool IsConflict() const {
		return status == HTTPStatusCode::Conflict_409;
	}
	void Throw(const string &url) const;

public:
	bool success = false;
	HTTPStatusCode status = HTTPStatusCode::OK_200;
	string reason;
	string body;
	HTTPHeaders headers;
	optional<rest_api_objects::IcebergErrorResponse> error_;
};

class IRCAPI {
public:
	static const string API_VERSION_1;
	//! Returns 'nullopt' if the catalog refused the listing, which must not be read as "the schema is empty".
	static IcebergListTablesResult GetTables(ClientContext &context, IcebergCatalog &catalog,
	                                         const IcebergSchemaEntry &schema);
	static bool VerifyResponse(ClientContext &context, IcebergCatalog &catalog, IRCEndpointBuilder &url_builder,
	                           bool execute_head);
	static bool VerifySchemaExistence(ClientContext &context, IcebergCatalog &catalog, const string &schema);
	static bool VerifyTableExistence(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema,
	                                 const string &table);
	static vector<string> ParseSchemaName(const string &namespace_name);
	static IcebergLoadTableResult GetTable(ClientContext &context, IcebergCatalog &catalog,
	                                       const IcebergSchemaEntry &schema, const string &table_name);
	static APIResult<unique_ptr<const rest_api_objects::LoadCredentialsResponse>>
	GetTableCredentials(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema,
	                    const string &table_name);
	static APIResult<unique_ptr<const rest_api_objects::GetNamespaceResponse>>
	GetNamespace(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema);
	static IcebergListSchemasResult GetSchemas(ClientContext &context, IcebergCatalog &catalog,
	                                           const vector<string> &parent);
	static CommitResult CommitTableUpdate(ClientContext &context, IcebergCatalog &catalog, const vector<string> &schema,
	                                      const string &table_name, const string &body);
	static void CommitTableDelete(ClientContext &context, IcebergCatalog &catalog, const vector<string> &schema,
	                              const string &table_name);
	static void CommitTableRename(ClientContext &context, IcebergCatalog &catalog, const string &body);
	static CommitResult CommitMultiTableUpdate(ClientContext &context, IcebergCatalog &catalog, const string &body);
	static void CommitNamespaceCreate(ClientContext &context, IcebergCatalog &catalog, string body);
	static void CommitNamespaceDrop(ClientContext &context, IcebergCatalog &catalog,
	                                const vector<string> &namespace_items);
	static void CommitNamespacePropertiesUpdate(ClientContext &context, IcebergCatalog &catalog, string body,
	                                            const vector<string> &namespace_items);
	//! stage create = false, table is created immediately in the IRC
	//! stage create = true, table is not created, but metadata is initialized and returned
	static rest_api_objects::LoadTableResult CommitNewTable(ClientContext &context, IcebergCatalog &catalog,
	                                                        const vector<string> &namespace_items,
	                                                        const IcebergCreateTableRequest &request);
	static rest_api_objects::CatalogConfig GetCatalogConfig(ClientContext &context, IcebergCatalog &catalog,
	                                                        const string &warehouse);

	//! View operations
	static IcebergListViewsResult GetViews(ClientContext &context, IcebergCatalog &catalog,
	                                       const IcebergSchemaEntry &schema);
	static IcebergLoadViewResult GetView(ClientContext &context, IcebergCatalog &catalog,
	                                     const IcebergSchemaEntry &schema, const string &view_name);
	static void CommitNewView(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema,
	                          const string &json_body);
	static void CommitViewDelete(ClientContext &context, IcebergCatalog &catalog, const vector<string> &schema,
	                             const string &view_name);
};

} // namespace duckdb
