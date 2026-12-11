#include "iresearch/parser/parsed_data/create_trigger_info.hpp"
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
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
	auto &schema = GetQualifiedName().Schema();
	const bool qualified = !IsInvalidSchema(schema);
	const bool of_columns = event_type == TriggerEventType::UPDATE_EVENT && !columns.empty();
	const bool new_table = !referencing_new_table.empty();
	const bool old_table = !referencing_old_table.empty();
	string column_list;
	if (of_columns) {
		column_list = absl::StrJoin(columns, ", ", [](string *out, const Identifier &column) {
			absl::StrAppend(out, SQLIdentifier::ToString(column));
		});
	}
	return absl::StrCat(
	    "CREATE", on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? " OR REPLACE" : "", " TRIGGER ",
	    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	    qualified ? SQLIdentifier::ToString(schema) : string(), qualified ? "." : "",
	    SQLIdentifier::ToString(GetTriggerName()), " ", magic_enum::enum_name(timing), " ",
	    magic_enum::enum_name(event_type), of_columns ? " OF " : "", column_list, " ON ", base_table->ToString(),
	    new_table || old_table ? " REFERENCING" : "", new_table ? " NEW TABLE AS " : "",
	    new_table ? SQLIdentifier::ToString(referencing_new_table) : string(), old_table ? " OLD TABLE AS " : "",
	    old_table ? SQLIdentifier::ToString(referencing_old_table) : string(), " FOR EACH ",
	    magic_enum::enum_name(for_each), " ", trigger_action->ToString(), ";");
}

} // namespace duckdb
