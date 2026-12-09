#include "iresearch/iceberg/catalog/rest/api/catalog_api.hpp"

#include "iresearch/main/secret/secret.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/secret/secret_manager.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/http_util.hpp"
#include "iresearch/common/exception/http_exception.hpp"
#include "iresearch/common/json_document.hpp"

#include "iresearch/iceberg/catalog/rest/api/catalog_utils.hpp"
#include "iresearch/iceberg/iceberg_logging.hpp"
#include "iresearch/iceberg/catalog/rest/iceberg_catalog.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/common/iceberg_utils.hpp"
#include "iresearch/iceberg/catalog/rest/api/api_utils.hpp"
#include "iresearch/iceberg/catalog/rest/storage/iceberg_authorization.hpp"

#include <sys/stat.h>

#include "iresearch/iceberg/rest_catalog/objects/list.hpp"
#include "iresearch/iceberg/rest_catalog/objects/iceberg_error_response.hpp"

namespace duckdb {

void CommitResult::Throw(const string &url) const {
	if (success) {
		return;
	}
	// Throw HTTPException so the status lands in ExtraInfo()["status_code"] for commit-state classification.
	if (error_) {
		auto error_copy = error_->Copy();
		error_copy._error.stack = vector<string>();
		throw HTTPException(
		    *this, "Request to '%s' returned a non-200 status code (%s). \n message: %s\n type: %s\n reason: %s\n", url,
		    EnumUtil::ToString(status), error_copy._error.message, error_copy._error.type, reason);
	}
	throw HTTPException(*this, "Request to '%s' returned a non-200 status code (%s), with reason: %s, body: %s", url,
	                    EnumUtil::ToString(status), reason, body);
}

vector<string> IRCAPI::ParseSchemaName(const string &namespace_name) {
	idx_t start = 0;
	idx_t end = namespace_name.find(".", start);
	vector<string> ret;
	while (end != std::string::npos) {
		auto nested_identifier = namespace_name.substr(start, end - start);
		ret.push_back(nested_identifier);
		start = end + 1;
		end = namespace_name.find(".", start);
	}
	auto last_identifier = namespace_name.substr(start, end - start);
	ret.push_back(last_identifier);
	return ret;
}

[[noreturn]] static void ThrowException(const string &url, const HTTPResponse &response, const string &method) {
	D_ASSERT(!response.Success());

	if (response.HasRequestError()) {
		//! Request error - this means something went wrong performing the request
		throw IOException("%s request to endpoint '%s' failed: (ERROR %s)", method, url, response.GetRequestError());
	}
	//! FIXME: the spec defines response objects for all failure conditions, we can deserialize the response and
	//! return a more descriptive error message based on that.
	if (!response.reason.empty()) {
		throw HTTPException(response, "%s request to endpoint '%s' returned an error response (HTTP %n). Reason: %s",
		                    method, url, int(response.status), response.reason);
	}

	//! If this was not a request error this means the server responded - report the response status and response
	throw HTTPException(response, "%s request to endpoint '%s' returned an error response (HTTP %n)", method, url,
	                    int(response.status));
}

static IRCEntryLookupStatus CheckVerificationResponse(ClientContext &context, HTTPStatusCode &status) {
	// The following response codes return "schema does not exist"
	// This list can change, some error codes we want to surface to the user (i.e PaymentRequired_402)
	// but others not (Forbidden_403).
	// We log 400, 401, and 500 just in case.
	switch (status) {
	case HTTPStatusCode::OK_200:
	case HTTPStatusCode::NoContent_204:
		return IRCEntryLookupStatus::EXISTS;
	case HTTPStatusCode::Forbidden_403:
	case HTTPStatusCode::NotFound_404:
		return IRCEntryLookupStatus::NOT_FOUND;
		break;
	case HTTPStatusCode::BadRequest_400:
	case HTTPStatusCode::Unauthorized_401:
#ifndef DEBUG
		// Our local docker IRC can return 500 randomly, in debug we want to throw the error
		// Glue returns 500 if the schema doesn't exist.
	case HTTPStatusCode::InternalServerError_500:
#endif
		DUCKDB_LOG(context, IcebergLogType, "VerifySchemaExistence returned status code %s",
		           EnumUtil::ToString(status));
		return IRCEntryLookupStatus::API_ERROR;
	default:
		break;
	}
	return IRCEntryLookupStatus::API_ERROR;
}

bool IRCAPI::VerifyResponse(ClientContext &context, IcebergCatalog &catalog, IRCEndpointBuilder &url_builder,
                            bool execute_head) {
	HTTPHeaders headers(*context.db);
	IRCEntryLookupStatus entry_status = IRCEntryLookupStatus::API_ERROR;
	unique_ptr<HTTPResponse> response;
	if (execute_head) {
		// First response of Head request
		response = catalog.auth_handler->Request(RequestType::HEAD_REQUEST, context, url_builder, headers);
		// the httputil currently only sets 200 and 304 response to success
		// for AWS all responses < 400 are successful
		entry_status = CheckVerificationResponse(context, response->status);
		switch (entry_status) {
		case IRCEntryLookupStatus::EXISTS:
			return true;
		case IRCEntryLookupStatus::NOT_FOUND:
			return false;
		default:
			break;
		}
	}
	D_ASSERT(entry_status == IRCEntryLookupStatus::API_ERROR);
	response = catalog.auth_handler->Request(RequestType::GET_REQUEST, context, url_builder, headers);
	// if execute head has a weird response, fall back to GET just in case.
	// check response of GET REQUEST
	entry_status = CheckVerificationResponse(context, response->status);
	switch (entry_status) {
	case IRCEntryLookupStatus::EXISTS:
		return true;
	case IRCEntryLookupStatus::NOT_FOUND:
		return false;
	default:
		// both head and get responses have returned a status that is an
		// error status
		ThrowException(url_builder.GetURLEncoded(), *response, response->reason);
	}
}

bool IRCAPI::VerifySchemaExistence(ClientContext &context, IcebergCatalog &catalog, const string &schema) {
	auto namespace_items = ParseSchemaName(schema);

	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(IRCPathComponent::NamespaceComponent(namespace_items, catalog.namespace_separator));
	bool execute_head =
	    catalog.supported_urls.find("HEAD /v1/{prefix}/namespaces/{namespace}") != catalog.supported_urls.end();
	return VerifyResponse(context, catalog, url_builder, execute_head);
}

bool IRCAPI::VerifyTableExistence(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema,
                                  const string &table) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(
	    IRCPathComponent::NamespaceComponent(schema.namespace_items, catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("tables"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(table));
	bool execute_head = catalog.supported_urls.find("HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}") !=
	                    catalog.supported_urls.end();
	return VerifyResponse(context, catalog, url_builder, execute_head);
}

IcebergLoadTableRequest::IcebergLoadTableRequest(vector<string> namespace_items, string table_name)
    : namespace_items(std::move(namespace_items)), table_name(std::move(table_name)) {
}

IcebergLoadTableResult IcebergLoadTableRequest::Execute(ClientContext &context, IcebergCatalog &catalog) const {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(IRCPathComponent::NamespaceComponent(namespace_items, catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("tables"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(table_name));

	HTTPHeaders headers(*context.db);
	if (catalog.attach_options.access_mode == IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		headers.Insert("X-Iceberg-Access-Delegation", "vended-credentials");
	}
	auto result = catalog.auth_handler->Request(RequestType::GET_REQUEST, context, url_builder, headers);
	IcebergLoadTableResult ret;
	ret.status_ = result->status;
	if (result->status != HTTPStatusCode::OK_200) {
		unique_ptr<JSONDocument> out_doc;
		auto error_obj = ICUtils::GetErrorMessage(result->body, out_doc);
		if (!error_obj.IsValid()) {
			throw InvalidConfigurationException(result->body);
		}
		ret.error_ = rest_api_objects::IcebergErrorResponse::FromJSON(error_obj);
		return ret;
	}
	auto doc = ICUtils::APIResultToDoc(result->body);
	auto metadata_root = doc->GetRoot();
	ret.result_ =
	    make_uniq<const rest_api_objects::LoadTableResult>(rest_api_objects::LoadTableResult::FromJSON(metadata_root));
	return ret;
}

static unique_ptr<HTTPResponse> LoadCredentials(ClientContext &context, IcebergCatalog &catalog,
                                                const IcebergSchemaEntry &schema, const string &table) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(
	    IRCPathComponent::NamespaceComponent(schema.namespace_items, catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("tables"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(table));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("credentials"));

	HTTPHeaders headers(*context.db);
	if (catalog.attach_options.access_mode == IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		headers.Insert("X-Iceberg-Access-Delegation", "vended-credentials");
	}
	return catalog.auth_handler->Request(RequestType::GET_REQUEST, context, url_builder, headers);
}

IcebergLoadTableResult IRCAPI::GetTable(ClientContext &context, IcebergCatalog &catalog,
                                        const IcebergSchemaEntry &schema, const string &table_name) {
	return IcebergLoadTableRequest(schema.namespace_items, table_name).Execute(context, catalog);
}

APIResult<unique_ptr<const rest_api_objects::LoadCredentialsResponse>>
IRCAPI::GetTableCredentials(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema,
                            const string &table_name) {
	auto ret = APIResult<unique_ptr<const rest_api_objects::LoadCredentialsResponse>>();
	auto result = LoadCredentials(context, catalog, schema, table_name);
	if (result->status != HTTPStatusCode::OK_200) {
		unique_ptr<JSONDocument> out_doc;
		auto error_obj = ICUtils::GetErrorMessage(result->body, out_doc);
		if (!error_obj.IsValid()) {
			throw InvalidConfigurationException(result->body);
		}
		ret.status_ = result->status;
		ret.error_ = rest_api_objects::IcebergErrorResponse::FromJSON(error_obj);
		return ret;
	}
	auto doc = ICUtils::APIResultToDoc(result->body);
	auto metadata_root = doc->GetRoot();
	ret.result_ = make_uniq<const rest_api_objects::LoadCredentialsResponse>(
	    rest_api_objects::LoadCredentialsResponse::FromJSON(metadata_root));
	return ret;
}

APIResult<unique_ptr<const rest_api_objects::GetNamespaceResponse>>
IRCAPI::GetNamespace(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema) {
	if (catalog.supported_urls.find("GET /v1/{prefix}/namespaces/{namespace}") == catalog.supported_urls.end()) {
		throw NotImplementedException("This Iceberg REST catalog server does not support this operation");
	}

	auto ret = APIResult<unique_ptr<const rest_api_objects::GetNamespaceResponse>>();

	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(
	    IRCPathComponent::NamespaceComponent(schema.namespace_items, catalog.namespace_separator));

	HTTPHeaders headers(*context.db);
	if (catalog.attach_options.access_mode == IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		headers.Insert("X-Iceberg-Access-Delegation", "vended-credentials");
	}
	auto result = catalog.auth_handler->Request(RequestType::GET_REQUEST, context, url_builder, headers);

	if (result->status != HTTPStatusCode::OK_200) {
		unique_ptr<JSONDocument> out_doc;
		auto error_obj = ICUtils::GetErrorMessage(result->body, out_doc);
		if (!error_obj.IsValid()) {
			throw InvalidConfigurationException(result->body);
		}
		ret.status_ = result->status;
		ret.error_ = rest_api_objects::IcebergErrorResponse::FromJSON(error_obj);
		return ret;
	}
	auto doc = ICUtils::APIResultToDoc(result->body);
	auto metadata_root = doc->GetRoot();
	ret.result_ = make_uniq<const rest_api_objects::GetNamespaceResponse>(
	    rest_api_objects::GetNamespaceResponse::FromJSON(metadata_root));
	return ret;
}

IcebergListTablesResult IRCAPI::GetTables(ClientContext &context, IcebergCatalog &catalog,
                                          const IcebergSchemaEntry &schema) {
	return IcebergListTablesRequest(schema.namespace_items).Execute(context, catalog);
}

IcebergListTablesRequest::IcebergListTablesRequest(vector<string> namespace_items)
    : namespace_items(std::move(namespace_items)) {
}

IcebergListTablesResult IcebergListTablesRequest::Execute(ClientContext &context, IcebergCatalog &catalog) const {
	vector<rest_api_objects::TableIdentifier> all_identifiers;
	string page_token;

	do {
		auto url_builder = catalog.GetBaseUrl();
		url_builder.AddPrefixComponents(catalog.prefix);
		url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
		url_builder.AddPathComponent(
		    IRCPathComponent::NamespaceComponent(namespace_items, catalog.namespace_separator));
		url_builder.AddPathComponent(IRCPathComponent::RegularComponent("tables"));
		if (!page_token.empty()) {
			url_builder.SetParam("pageToken", IRCPathComponent::RegularComponent(page_token));
		}

		HTTPHeaders headers(*context.db);
		if (catalog.attach_options.access_mode == IRCAccessDelegationMode::VENDED_CREDENTIALS) {
			headers.Insert("X-Iceberg-Access-Delegation", "vended-credentials");
		}
		auto response = catalog.auth_handler->Request(RequestType::GET_REQUEST, context, url_builder, headers);
		if (!response->Success()) {
			if (response->status == HTTPStatusCode::NotFound_404) {
				// A missing namespace has no entries. Native view binding may probe
				// the catalog's default namespace before trying replacement scans.
				return vector<rest_api_objects::TableIdentifier>();
			}
			if (response->status == HTTPStatusCode::Forbidden_403 ||
			    response->status == HTTPStatusCode::Unauthorized_401) {
				// when listing tables, if a user is not allowed to list a schema for one of the error reasons above
				// we log a warning to notify the user. We do not error, otherwise the user won't be able to see any
				// results.
				context.WarnUser(StringUtil::Format("GET %s returned status code %s", url_builder.GetURLEncoded(),
				                                    EnumUtil::ToString(response->status)));
				// no listing if the user cannot list tables for a schema.
				return nullopt;
			}
			auto url = url_builder.GetURLEncoded();
			ThrowException(url, *response, "GET");
		}

		auto doc = ICUtils::APIResultToDoc(response->body);
		auto root = doc->GetRoot();
		auto list_tables_response = rest_api_objects::ListTablesResponse::FromJSON(root);

		if (!list_tables_response.identifiers) {
			throw NotImplementedException("List of 'identifiers' is missing, missing support for Iceberg V1");
		}
		auto &identifiers = *list_tables_response.identifiers;

		all_identifiers.insert(all_identifiers.end(), std::make_move_iterator(identifiers.begin()),
		                       std::make_move_iterator(identifiers.end()));

		if (list_tables_response.next_page_token) {
			page_token = list_tables_response.next_page_token->value;
		} else {
			page_token.clear();
		}
	} while (!page_token.empty());

	return all_identifiers;
}

IcebergListSchemasResult IRCAPI::GetSchemas(ClientContext &context, IcebergCatalog &catalog,
                                            const vector<string> &parent) {
	return IcebergListSchemasRequest(parent).Execute(context, catalog);
}

IcebergListSchemasRequest::IcebergListSchemasRequest(vector<string> parent) : parent(std::move(parent)) {
}

IcebergListSchemasResult IcebergListSchemasRequest::Execute(ClientContext &context, IcebergCatalog &catalog) const {
	IcebergListSchemasResult result;
	string page_token = "";
	do {
		auto url_builder = catalog.GetBaseUrl();
		url_builder.AddPrefixComponents(catalog.prefix);
		url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
		if (!parent.empty()) {
			url_builder.SetParam("parent", IRCPathComponent::NamespaceComponent(parent, catalog.namespace_separator));
		}
		if (!page_token.empty()) {
			url_builder.SetParam("pageToken", IRCPathComponent::RegularComponent(page_token));
		}
		HTTPHeaders headers(*context.db);
		auto response = catalog.auth_handler->Request(RequestType::GET_REQUEST, context, url_builder, headers);
		if (!response->Success()) {
			if (response->status == HTTPStatusCode::Forbidden_403 ||
			    response->status == HTTPStatusCode::Unauthorized_401 ||
			    response->status == HTTPStatusCode::NotFound_404) {
				// when listing tables, if a user is not allowed to list a schema for one of the error reasons above
				// we log a warning to notify the user. We do not error, otherwise the user won't be able to see any
				// results.
				context.WarnUser(StringUtil::Format("GET %s returned %s", url_builder.GetURLEncoded(),
				                                    EnumUtil::ToString(response->status)));
				// return empty result if user cannot list schemas.
				result.complete = false;
				return result;
			}
			auto url = url_builder.GetURLEncoded();
			ThrowException(url, *response, "GET");
		}

		auto doc = ICUtils::APIResultToDoc(response->body);
		auto root = doc->GetRoot();
		auto list_namespaces_response = rest_api_objects::ListNamespacesResponse::FromJSON(root);
		if (!list_namespaces_response.namespaces) {
			//! FIXME: old code expected 'namespaces' to always be present, but it's not a required property
			return result;
		}
		auto &schemas = *list_namespaces_response.namespaces;
		for (auto &schema : schemas) {
			IRCAPISchema schema_result;
			schema_result.catalog_name = catalog.GetName().GetIdentifierName();
			schema_result.items = std::move(schema.value);

			if (catalog.attach_options.support_nested_namespaces) {
				auto new_parent = parent;
				new_parent.push_back(schema_result.items.back());
				auto nested_namespaces = IcebergListSchemasRequest(std::move(new_parent)).Execute(context, catalog);
				result.schemas.insert(result.schemas.end(), std::make_move_iterator(nested_namespaces.schemas.begin()),
				                      std::make_move_iterator(nested_namespaces.schemas.end()));
				result.complete = result.complete && nested_namespaces.complete;
			}
			result.schemas.push_back(schema_result);
		}

		if (list_namespaces_response.next_page_token) {
			page_token = list_namespaces_response.next_page_token->value;
		} else {
			page_token.clear();
		}
	} while (!page_token.empty());

	return result;
}

static CommitResult BuildCommitResult(ClientContext &context, const unique_ptr<HTTPResponse> &response) {
	CommitResult result;
	result.status = response->status;
	result.reason = response->reason;
	result.body = response->body;
	result.headers = response->headers;
	result.success = response->status == HTTPStatusCode::OK_200 || response->status == HTTPStatusCode::NoContent_204;
	if (result.success) {
		return result;
	}

	unique_ptr<JSONDocument> out_doc;
	auto error_obj = ICUtils::GetErrorMessage(response->body, out_doc);
	if (error_obj.IsValid()) {
		result.error_ = rest_api_objects::IcebergErrorResponse::FromJSON(error_obj);
		if (result.error_->_error.stack) {
			string stack_trace;
			for (const auto &str : *result.error_->_error.stack) {
				stack_trace.append(str + "\n");
			}
			DUCKDB_LOG(context, IcebergLogType, stack_trace);
		}
	}
	return result;
}

CommitResult IRCAPI::CommitMultiTableUpdate(ClientContext &context, IcebergCatalog &catalog, const string &body) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("transactions"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("commit"));
	HTTPHeaders headers(*context.db);
	headers.Insert("Content-Type", "application/json");
	// Some catalogs (e.g. BigLake) require this header on the commit request itself, not just on
	// table/credential loads, or they reject the commit with a 400 asking for vended-credentials.
	if (catalog.attach_options.access_mode == IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		headers.Insert("X-Iceberg-Access-Delegation", "vended-credentials");
	}
	ICUtils::LogPostBody(context, url_builder, body);
	auto response = catalog.auth_handler->Request(RequestType::POST_REQUEST, context, url_builder, headers, body);
	return BuildCommitResult(context, response);
}

CommitResult IRCAPI::CommitTableUpdate(ClientContext &context, IcebergCatalog &catalog, const vector<string> &schema,
                                       const string &table, const string &body) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(IRCPathComponent::NamespaceComponent(schema, catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("tables"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(table));
	HTTPHeaders headers(*context.db);
	headers.Insert("Content-Type", "application/json");
	// Some catalogs (e.g. BigLake) require this header on the commit request itself, not just on
	// table/credential loads, or they reject the commit with a 400 asking for vended-credentials.
	if (catalog.attach_options.access_mode == IRCAccessDelegationMode::VENDED_CREDENTIALS) {
		headers.Insert("X-Iceberg-Access-Delegation", "vended-credentials");
	}
	ICUtils::LogPostBody(context, url_builder, body);
	auto response = catalog.auth_handler->Request(RequestType::POST_REQUEST, context, url_builder, headers, body);
	return BuildCommitResult(context, response);
}

void IRCAPI::CommitTableDelete(ClientContext &context, IcebergCatalog &catalog, const vector<string> &schema,
                               const string &table) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(IRCPathComponent::NamespaceComponent(schema, catalog.namespace_separator));

	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("tables"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(table));
	url_builder.SetParam("purgeRequested", IRCPathComponent::RegularComponent(
	                                           Value::BOOLEAN(catalog.attach_options.purge_requested).ToString()));

	HTTPHeaders headers(*context.db);
	auto response = catalog.auth_handler->Request(RequestType::DELETE_REQUEST, context, url_builder, headers);
	// Glue/S3Tables follow spec and return 204, apache/iceberg-rest-fixture docker image returns 200
	if (response->status != HTTPStatusCode::NoContent_204 && response->status != HTTPStatusCode::OK_200) {
		throw HTTPException(*response, "Request to '%s' returned a non-200 status code (%s), with reason: %s, body: %s",
		                    url_builder.GetURLEncoded(), EnumUtil::ToString(response->status), response->reason,
		                    response->body);
	}
}

void IRCAPI::CommitTableRename(ClientContext &context, IcebergCatalog &catalog, const string &body) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("tables"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("rename"));

	HTTPHeaders headers(*context.db);
	headers.Insert("Content-Type", "application/json");
	ICUtils::LogPostBody(context, url_builder, body);
	auto response = catalog.auth_handler->Request(RequestType::POST_REQUEST, context, url_builder, headers, body);
	// Glue/S3Tables follow spec and return 204, apache/iceberg-rest-fixture docker image returns 200
	if (response->status != HTTPStatusCode::NoContent_204 && response->status != HTTPStatusCode::OK_200) {
		throw HTTPException(*response, "Request to '%s' returned a non-200 status code (%s), with reason: %s, body: %s",
		                    url_builder.GetURLEncoded(), EnumUtil::ToString(response->status), response->reason,
		                    response->body);
	}
}

void IRCAPI::CommitNamespaceCreate(ClientContext &context, IcebergCatalog &catalog, string body) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	HTTPHeaders headers(*context.db);
	headers.Insert("Content-Type", "application/json");
	ICUtils::LogPostBody(context, url_builder, body);
	auto response = catalog.auth_handler->Request(RequestType::POST_REQUEST, context, url_builder, headers, body);
	if (response->status != HTTPStatusCode::OK_200) {
		throw HTTPException(*response, "Request to '%s' returned a non-200 status code (%s), with reason: %s, body: %s",
		                    url_builder.GetURLEncoded(), EnumUtil::ToString(response->status), response->reason,
		                    response->body);
	}
}

void IRCAPI::CommitNamespaceDrop(ClientContext &context, IcebergCatalog &catalog,
                                 const vector<string> &namespace_items) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(IRCPathComponent::NamespaceComponent(namespace_items, catalog.namespace_separator));

	HTTPHeaders headers(*context.db);
	string body = "";
	auto response = catalog.auth_handler->Request(RequestType::DELETE_REQUEST, context, url_builder, headers, body);
	// Glue/S3Tables follow spec and return 204, apache/iceberg-rest-fixture docker image returns 200
	if (response->status != HTTPStatusCode::NoContent_204 && response->status != HTTPStatusCode::OK_200) {
		throw HTTPException(*response, "Request to '%s' returned a non-200 status code (%s), with reason: %s, body: %s",
		                    url_builder.GetURLEncoded(), EnumUtil::ToString(response->status), response->reason,
		                    response->body);
	}
}

void IRCAPI::CommitNamespacePropertiesUpdate(ClientContext &context, IcebergCatalog &catalog, string body,
                                             const vector<string> &namespace_items) {
	if (catalog.supported_urls.find("POST /v1/{prefix}/namespaces/{namespace}/properties") ==
	    catalog.supported_urls.end()) {
		throw NotImplementedException("This Iceberg REST catalog server does not support this operation");
	}
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(IRCPathComponent::NamespaceComponent(namespace_items, catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("properties"));

	HTTPHeaders headers(*context.db);
	headers.Insert("Content-Type", "application/json");
	auto response = catalog.auth_handler->Request(RequestType::POST_REQUEST, context, url_builder, headers, body);
	if (response->status != HTTPStatusCode::OK_200) {
		throw HTTPException(*response, "Request to '%s' returned a non-200 status code (%s), with reason: %s, body: %s",
		                    url_builder.GetURLEncoded(), EnumUtil::ToString(response->status), response->reason,
		                    response->body);
	}
}

rest_api_objects::LoadTableResult IRCAPI::CommitNewTable(ClientContext &context, IcebergCatalog &catalog,
                                                         const vector<string> &namespace_items,
                                                         const IcebergCreateTableRequest &request) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(IRCPathComponent::NamespaceComponent(namespace_items, catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("tables"));

	const auto stage_create = catalog.attach_options.stage_create_tables;
	auto create_table_json = request.CreateTableToJSON(stage_create);

	try {
		HTTPHeaders headers(*context.db);
		headers.Insert("Content-Type", "application/json");
		// if you are creating a table with stage create, you need vended credentials
		if (catalog.attach_options.access_mode == IRCAccessDelegationMode::VENDED_CREDENTIALS) {
			headers.Insert("X-Iceberg-Access-Delegation", "vended-credentials");
		}
		ICUtils::LogPostBody(context, url_builder, create_table_json);
		auto response =
		    catalog.auth_handler->Request(RequestType::POST_REQUEST, context, url_builder, headers, create_table_json);
		if (response->status != HTTPStatusCode::OK_200) {
			throw HTTPException(
			    *response, "Request to '%s' returned a non-200 status code (%s), with reason: %s, body: %s",
			    url_builder.GetURLEncoded(), EnumUtil::ToString(response->status), response->reason, response->body);
		}
		auto doc = ICUtils::APIResultToDoc(response->body);
		auto root = doc->GetRoot();
		auto load_table_result = rest_api_objects::LoadTableResult::FromJSON(root);
		return load_table_result;
	} catch (const HTTPException &) {
		// Non-200 already classified by HTTP status; rethrow so the status survives.
		throw;
	} catch (const std::exception &e) {
		throw InvalidConfigurationException("Request to '%s' failed: %s", url_builder.GetURLEncoded(), e.what());
	}
}

// ─── View operations ─────────────────────────────────────────────────────────

IcebergListViewsResult IRCAPI::GetViews(ClientContext &context, IcebergCatalog &catalog,
                                        const IcebergSchemaEntry &schema) {
	return IcebergListViewsRequest(schema.namespace_items).Execute(context, catalog);
}

IcebergListViewsRequest::IcebergListViewsRequest(vector<string> namespace_items)
    : namespace_items(std::move(namespace_items)) {
}

IcebergListViewsResult IcebergListViewsRequest::Execute(ClientContext &context, IcebergCatalog &catalog) const {
	vector<rest_api_objects::TableIdentifier> all_identifiers;
	string page_token;

	do {
		auto url_builder = catalog.GetBaseUrl();
		url_builder.AddPrefixComponents(catalog.prefix);
		url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
		url_builder.AddPathComponent(
		    IRCPathComponent::NamespaceComponent(namespace_items, catalog.namespace_separator));
		url_builder.AddPathComponent(IRCPathComponent::RegularComponent("views"));
		if (!page_token.empty()) {
			url_builder.SetParam("pageToken", IRCPathComponent::RegularComponent(page_token));
		}

		HTTPHeaders headers(*context.db);
		auto response = catalog.auth_handler->Request(RequestType::GET_REQUEST, context, url_builder, headers);
		if (!response->Success()) {
			if (response->status == HTTPStatusCode::NotFound_404) {
				// A missing namespace has no entries. Native view binding may probe
				// the catalog's default namespace before trying replacement scans.
				return vector<rest_api_objects::TableIdentifier>();
			}
			if (response->status == HTTPStatusCode::Forbidden_403 ||
			    response->status == HTTPStatusCode::Unauthorized_401) {
				context.WarnUser(StringUtil::Format("GET %s returned status code %s", url_builder.GetURLEncoded(),
				                                    EnumUtil::ToString(response->status)));
				return nullopt;
			}
			auto url = url_builder.GetURLEncoded();
			ThrowException(url, *response, "GET");
		}

		auto doc = ICUtils::APIResultToDoc(response->body);
		auto root = doc->GetRoot();
		auto list_response = rest_api_objects::ListTablesResponse::FromJSON(root);

		if (list_response.identifiers) {
			all_identifiers.insert(all_identifiers.end(), std::make_move_iterator(list_response.identifiers->begin()),
			                       std::make_move_iterator(list_response.identifiers->end()));
		}

		if (list_response.next_page_token) {
			page_token = list_response.next_page_token->value;
		} else {
			page_token.clear();
		}
	} while (!page_token.empty());

	return all_identifiers;
}

IcebergLoadViewResult IRCAPI::GetView(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema,
                                      const string &view_name) {
	return IcebergLoadViewRequest(schema.namespace_items, view_name).Execute(context, catalog);
}

IcebergLoadViewRequest::IcebergLoadViewRequest(vector<string> namespace_items, string view_name)
    : namespace_items(std::move(namespace_items)), view_name(std::move(view_name)) {
}

IcebergLoadViewResult IcebergLoadViewRequest::Execute(ClientContext &context, IcebergCatalog &catalog) const {
	auto ret = IcebergLoadViewResult();

	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(IRCPathComponent::NamespaceComponent(namespace_items, catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("views"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(view_name));

	HTTPHeaders headers(*context.db);
	auto response = catalog.auth_handler->Request(RequestType::GET_REQUEST, context, url_builder, headers);
	ret.status_ = response->status;
	if (response->status != HTTPStatusCode::OK_200) {
		unique_ptr<JSONDocument> out_doc;
		auto error_obj = ICUtils::GetErrorMessage(response->body, out_doc);
		if (!error_obj.IsValid()) {
			throw InvalidConfigurationException(response->body);
		}
		ret.error_ = rest_api_objects::IcebergErrorResponse::FromJSON(error_obj);
		return ret;
	}
	auto doc = ICUtils::APIResultToDoc(response->body);
	auto root = doc->GetRoot();
	ret.result_ = make_uniq<const rest_api_objects::LoadViewResult>(rest_api_objects::LoadViewResult::FromJSON(root));
	return ret;
}

void IRCAPI::CommitNewView(ClientContext &context, IcebergCatalog &catalog, const IcebergSchemaEntry &schema,
                           const string &json_body) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(
	    IRCPathComponent::NamespaceComponent(schema.namespace_items, catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("views"));

	HTTPHeaders headers(*context.db);
	headers.Insert("Content-Type", "application/json");
	auto response = catalog.auth_handler->Request(RequestType::POST_REQUEST, context, url_builder, headers, json_body);
	if (response->status != HTTPStatusCode::OK_200) {
		throw InvalidConfigurationException(
		    "Request to '%s' returned a non-200 status code (%s), with reason: %s, body: %s",
		    url_builder.GetURLEncoded(), EnumUtil::ToString(response->status), response->reason, response->body);
	}
}

void IRCAPI::CommitViewDelete(ClientContext &context, IcebergCatalog &catalog, const vector<string> &schema,
                              const string &view_name) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPrefixComponents(catalog.prefix);
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("namespaces"));
	url_builder.AddPathComponent(IRCPathComponent::NamespaceComponent(schema, catalog.namespace_separator));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("views"));
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent(view_name));

	HTTPHeaders headers(*context.db);
	auto response = catalog.auth_handler->Request(RequestType::DELETE_REQUEST, context, url_builder, headers);
	if (response->status != HTTPStatusCode::NoContent_204 && response->status != HTTPStatusCode::OK_200) {
		throw InvalidConfigurationException(
		    "Request to '%s' returned a non-200 status code (%s), with reason: %s, body: %s",
		    url_builder.GetURLEncoded(), EnumUtil::ToString(response->status), response->reason, response->body);
	}
}

rest_api_objects::CatalogConfig IRCAPI::GetCatalogConfig(ClientContext &context, IcebergCatalog &catalog,
                                                         const string &warehouse) {
	auto url_builder = catalog.GetBaseUrl();
	url_builder.AddPathComponent(IRCPathComponent::RegularComponent("config"));
	if (!warehouse.empty()) {
		url_builder.SetParam("warehouse", IRCPathComponent::RegularComponent(warehouse));
	}
	string body = "";
	HTTPHeaders headers(*context.db);
	auto response = catalog.auth_handler->Request(RequestType::GET_REQUEST, context, url_builder, headers, body);
	if (response->status != HTTPStatusCode::OK_200) {
		// Attach-time config read (not a commit path), so this keeps InvalidConfigurationException.
		throw InvalidConfigurationException("Request to '%s' returned a non-200 status code (%s), with reason: %s",
		                                    url_builder.GetURLEncoded(), EnumUtil::ToString(response->status),
		                                    response->reason);
	}
	auto doc = ICUtils::APIResultToDoc(response->body);
	auto root = doc->GetRoot();
	return rest_api_objects::CatalogConfig::FromJSON(root);
}

} // namespace duckdb
