
#pragma once

#include "iresearch/common/types.hpp"
#include <optional>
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
	std::vector<std::string> items;
	std::string catalog_name;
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
	std::optional<rest_api_objects::IcebergErrorResponse> error_;
};

using IcebergLoadTableResult = APIResult<std::unique_ptr<const rest_api_objects::LoadTableResult>>;
using IcebergLoadViewResult = APIResult<std::unique_ptr<const rest_api_objects::LoadViewResult>>;

//! Owns the request inputs; execution only fetches and parses view metadata.
//! SQL interpretation and transaction publication remain the caller's responsibility.
class IcebergLoadViewRequest {
public:
	using Result = IcebergLoadViewResult;

	IcebergLoadViewRequest(std::vector<std::string> namespace_items, std::string view_name);
	IcebergLoadViewResult Execute(ClientContext &context, IcebergCatalog &catalog) const;

private:
	std::vector<std::string> namespace_items;
	std::string view_name;
};

//! Owns the request inputs; execution only fetches and parses a response.
//! The caller supplies a live context and catalog and owns cache lookup and result publication.
class IcebergLoadTableRequest {
public:
	using Result = IcebergLoadTableResult;

	IcebergLoadTableRequest(std::vector<std::string> namespace_items, std::string table_name);
	IcebergLoadTableResult Execute(ClientContext &context, IcebergCatalog &catalog) const;

private:
	std::vector<std::string> namespace_items;
	std::string table_name;
};

//! A refused table listing is distinct from a successful, empty listing.
using IcebergListTablesResult = std::optional<std::vector<rest_api_objects::TableIdentifier>>;
//! Schema listings retain already collected results if a subsequent page is refused; complete is false then.
struct IcebergListSchemasResult {
	std::vector<IRCAPISchema> schemas;
	bool complete = true;
};
//! A refused view listing is distinct from an empty listing (including a missing namespace).
using IcebergListViewsResult = std::optional<std::vector<rest_api_objects::TableIdentifier>>;

//! Owns the namespace; execution fetches all pages without publishing view entries.
class IcebergListViewsRequest {
public:
	using Result = IcebergListViewsResult;

	explicit IcebergListViewsRequest(std::vector<std::string> namespace_items);
	IcebergListViewsResult Execute(ClientContext &context, IcebergCatalog &catalog) const;

private:
	std::vector<std::string> namespace_items;
};

//! Owns the namespace; execution fetches all pages without publishing catalog entries.
class IcebergListTablesRequest {
public:
	using Result = IcebergListTablesResult;

	explicit IcebergListTablesRequest(std::vector<std::string> namespace_items);
	IcebergListTablesResult Execute(ClientContext &context, IcebergCatalog &catalog) const;

private:
	std::vector<std::string> namespace_items;
};

//! Owns the parent namespace; execution includes pagination and configured nested-namespace traversal.
class IcebergListSchemasRequest {
public:
	using Result = IcebergListSchemasResult;

	explicit IcebergListSchemasRequest(std::vector<std::string> parent);
	IcebergListSchemasResult Execute(ClientContext &context, IcebergCatalog &catalog) const;

private:
	std::vector<std::string> parent;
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
	void Throw(const std::string &url) const;

public:
	bool success = false;
	HTTPStatusCode status = HTTPStatusCode::OK_200;
	std::string reason;
	std::string body;
	HTTPHeaders headers;
	std::optional<rest_api_objects::IcebergErrorResponse> error_;
};

class IRCAPI {
public:
	static const std::string API_VERSION_1;
	//! Returns 'nullopt' if the catalog refused the listing, which must not be read as "the schema is empty".
	static IcebergListTablesResult GetTables(ClientContext &context, IcebergCatalog &catalog,
	                                         const IcebergSchemaEntry &schema);
	static bool VerifyResponse(ClientContext &context, IcebergCatalog &catalog, IRCEndpointBuilder &url_builder,
	                           bool execute_head);
	static bool VerifySchemaExistence(ClientContext &context, IcebergCatalog &catalog, const std::string &schema);
	static std::vector<std::string> ParseSchemaName(const std::string &namespace_name);
	static IcebergLoadTableResult GetTable(ClientContext &context, IcebergCatalog &catalog,
	                                       const IcebergSchemaEntry &schema, const std::string &table_name);
	static APIResult<std::unique_ptr<const rest_api_objects::LoadCredentialsResponse>>
	GetTableCredentials(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema,
	                    const std::string &table_name);
	static APIResult<std::unique_ptr<const rest_api_objects::GetNamespaceResponse>>
	GetNamespace(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema);
	static CommitResult CommitTableUpdate(ClientContext &context, IcebergCatalog &catalog, const std::vector<std::string> &schema,
	                                      const std::string &table_name, const std::string &body);
	static void CommitTableDelete(ClientContext &context, IcebergCatalog &catalog, const std::vector<std::string> &schema,
	                              const std::string &table_name);
	static void CommitTableRename(ClientContext &context, IcebergCatalog &catalog, const std::string &body);
	static CommitResult CommitMultiTableUpdate(ClientContext &context, IcebergCatalog &catalog, const std::string &body);
	static void CommitNamespaceCreate(ClientContext &context, IcebergCatalog &catalog, std::string body);
	static void CommitNamespaceDrop(ClientContext &context, IcebergCatalog &catalog,
	                                const std::vector<std::string> &namespace_items);
	static void CommitNamespacePropertiesUpdate(ClientContext &context, IcebergCatalog &catalog, std::string body,
	                                            const std::vector<std::string> &namespace_items);
	//! stage create = false, table is created immediately in the IRC
	//! stage create = true, table is not created, but metadata is initialized and returned
	static rest_api_objects::LoadTableResult CommitNewTable(ClientContext &context, IcebergCatalog &catalog,
	                                                        const std::vector<std::string> &namespace_items,
	                                                        const IcebergCreateTableRequest &request);
	static rest_api_objects::CatalogConfig GetCatalogConfig(ClientContext &context, IcebergCatalog &catalog,
	                                                        const std::string &warehouse);

	//! View operations
	static IcebergListViewsResult GetViews(ClientContext &context, IcebergCatalog &catalog,
	                                       const IcebergSchemaEntry &schema);
	static IcebergLoadViewResult GetView(ClientContext &context, IcebergCatalog &catalog,
	                                     const IcebergSchemaEntry &schema, const std::string &view_name);
	static void CommitNewView(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema,
	                          const std::string &json_body);
	static void CommitViewDelete(ClientContext &context, IcebergCatalog &catalog, const std::vector<std::string> &schema,
	                             const std::string &view_name);
};

} // namespace duckdb
