//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/replacement_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/common/enums/file_compression_type.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/strip.h>
#include <span>

namespace duckdb {

class ClientContext;
class TableRef;

struct ReplacementScanData {
public:
	virtual ~ReplacementScanData() {
	}

public:
	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct ReplacementScanInput {
public:
	ReplacementScanInput(QualifiedName name_p, CatalogEntryRetriever &retriever_p)
	    : name(std::move(name_p)), catalog_name(name.Catalog().GetIdentifierName()),
	      schema_name(name.Schema().GetIdentifierName()), table_name(name.Name().GetIdentifierName()),
	      retriever(retriever_p) {
	}

public:
	//! The (optionally qualified) name being looked up
	QualifiedName name;
	//! Backwards-compatible accessors pointing into the QualifiedName above
	const string &catalog_name;
	const string &schema_name;
	const string &table_name;
	CatalogEntryRetriever &retriever;
};

typedef unique_ptr<TableRef> (*replacement_scan_t)(ClientContext &context, ReplacementScanInput &input,
                                                   optional_ptr<ReplacementScanData> data);

//! Replacement table scans are automatically attempted when a table name cannot be found in the schema
//! This allows you to do e.g. SELECT * FROM 'filename.csv', and automatically convert this into a CSV scan
struct ReplacementScan {
	explicit ReplacementScan(replacement_scan_t function, unique_ptr<ReplacementScanData> data_p = nullptr)
	    : function(function), data(std::move(data_p)) {
	}

	static bool CanReplace(std::string_view table_name, std::span<const std::string_view> extensions) {
		const auto lower_table_name = StringUtil::Lower(table_name);
		std::string_view lower_name = lower_table_name;
		if (!absl::ConsumeSuffix(&lower_name, CompressionExtensionFromType(FileCompressionType::GZIP))) {
			absl::ConsumeSuffix(&lower_name, CompressionExtensionFromType(FileCompressionType::ZSTD));
		}

		return absl::c_any_of(extensions, [&](std::string_view extension) {
			const auto query_suffix = absl::StrCat(".", extension, "?");
			const auto suffix = std::string_view(query_suffix).substr(0, query_suffix.size() - 1);
			return lower_name.ends_with(suffix) || absl::StrContains(lower_name, query_suffix);
		});
	}

	static string GetFullPath(const string &catalog, const string &schema, const string &table) {
		string table_name = catalog;
		if (!schema.empty()) {
			table_name += (!table_name.empty() ? "." : "") + schema;
		}
		table_name += (!table_name.empty() ? "." : "") + table;
		return table_name;
	}

	//! Joins every component of the name, which can be qualified deeper than [catalog, schema]
	static string GetFullPath(const QualifiedName &name) {
		string table_name;
		for (auto &component : name.Path()) {
			if (component.empty()) {
				continue;
			}
			table_name += (!table_name.empty() ? "." : "") + component.GetIdentifierName();
		}
		return table_name;
	}

	static string GetFullPath(ReplacementScanInput &input) {
		return GetFullPath(input.name);
	}

	replacement_scan_t function;
	unique_ptr<ReplacementScanData> data;
};

} // namespace duckdb
