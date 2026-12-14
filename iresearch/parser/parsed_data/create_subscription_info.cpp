#include "iresearch/parser/parsed_data/create_subscription_info.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

CreateSubscriptionInfo::CreateSubscriptionInfo()
    : CreateInfo(CatalogType::SUBSCRIPTION_ENTRY, Identifier::InvalidSchema()) {
}

std::unique_ptr<CreateInfo> CreateSubscriptionInfo::Copy() const {
	auto result = std::make_unique<CreateSubscriptionInfo>();
	CopyProperties(*result);
	result->conninfo = conninfo;
	result->publications = publications;
	result->slot_name = slot_name;
	result->enabled = enabled;
	result->binary = binary;
	result->copy_data = copy_data;
	result->create_slot = create_slot;
	result->disable_on_error = disable_on_error;
	result->password_required = password_required;
	result->run_as_owner = run_as_owner;
	result->failover = failover;
	result->origin = origin;
	result->synchronous_commit = synchronous_commit;
	result->streaming = streaming;
	result->relations = relations;
	result->remote_lsn = remote_lsn;
	result->skip_lsn = skip_lsn;
	result->options = options;
	return std::move(result);
}

std::string CreateSubscriptionInfo::ToString() const {
	const bool has_options = !options.empty();
	return absl::StrCat("CREATE SUBSCRIPTION ", SQLIdentifier::ToString(GetQualifiedName().Name()), " CONNECTION ",
	                    SQLString::ToString(conninfo), " PUBLICATION ",
	                    absl::StrJoin(publications, ", ", SQLIdentifierFormatter()), has_options ? " WITH " : "",
	                    has_options ? RenderSubscriptionOptions(options) : std::string(), ";");
}

} // namespace duckdb
