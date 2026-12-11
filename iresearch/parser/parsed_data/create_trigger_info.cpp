#include "iresearch/parser/parsed_data/create_trigger_info.hpp"
#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

CreateTriggerInfo::CreateTriggerInfo()
    : CreateInfo(CatalogType::TRIGGER_ENTRY, Identifier::InvalidSchema()), timing(TriggerTiming::AFTER),
      event_type(TriggerEventType::INSERT_EVENT), for_each(TriggerForEach::STATEMENT) {
}

unique_ptr<CreateInfo> CreateTriggerInfo::Copy() const {
	auto result = make_uniq<CreateTriggerInfo>();
	CopyProperties(*result);
	result->SetTriggerName(GetTriggerName());
	result->base_table = unique_ptr_cast<TableRef, BaseTableRef>(base_table->Copy());
	result->timing = timing;
	result->event_type = event_type;
	result->columns = columns;
	result->for_each = for_each;
	result->referencing_new_table = referencing_new_table;
	result->referencing_old_table = referencing_old_table;
	result->trigger_action = trigger_action->Copy();
	result->firing = firing;
	return std::move(result);
}

string CreateTriggerInfo::ToString() const {
	auto result = absl::StrCat("CREATE", on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? " OR REPLACE" : "",
	                           " TRIGGER ",
	                           on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "");
	if (!IsInvalidSchema(GetQualifiedName().Schema())) {
		absl::StrAppend(&result, SQLIdentifier::ToString(GetQualifiedName().Schema()), ".");
	}
	absl::StrAppend(&result, SQLIdentifier::ToString(GetTriggerName()), " ", magic_enum::enum_name(timing), " ",
	                magic_enum::enum_name(event_type));
	if (event_type == TriggerEventType::UPDATE_EVENT && !columns.empty()) {
		result += " OF ";
		for (idx_t i = 0; i < columns.size(); i++) {
			absl::StrAppend(&result, i > 0 ? ", " : "", SQLIdentifier::ToString(columns[i]));
		}
	}
	absl::StrAppend(&result, " ON ", base_table->ToString());
	if (!referencing_new_table.empty() || !referencing_old_table.empty()) {
		result += " REFERENCING";
		if (!referencing_new_table.empty()) {
			absl::StrAppend(&result, " NEW TABLE AS ", SQLIdentifier::ToString(referencing_new_table));
		}
		if (!referencing_old_table.empty()) {
			absl::StrAppend(&result, " OLD TABLE AS ", SQLIdentifier::ToString(referencing_old_table));
		}
	}
	absl::StrAppend(&result, " FOR EACH ", magic_enum::enum_name(for_each), " ", trigger_action->ToString(), ";");
	return result;
}

} // namespace duckdb
