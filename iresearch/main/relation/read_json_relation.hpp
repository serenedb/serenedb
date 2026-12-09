#pragma once

#include "iresearch/main/relation/table_function_relation.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/common/named_parameter_map.hpp"
#include "iresearch/parser/column_definition.hpp"
#include "iresearch/common/string.hpp"
#include "iresearch/common/vector.hpp"

namespace duckdb {

class ReadJSONRelation : public TableFunctionRelation {
public:
	ReadJSONRelation(const shared_ptr<ClientContext> &context, string json_file, named_parameter_map_t options,
	                 bool auto_detect, string alias = "");
	ReadJSONRelation(const shared_ptr<ClientContext> &context, vector<string> &json_file, named_parameter_map_t options,
	                 bool auto_detect, string alias = "");
	~ReadJSONRelation() override;
	string json_file;
	string alias;

public:
	Identifier GetAlias() override;

private:
	void InitializeAlias(const vector<string> &input);
};

} // namespace duckdb
