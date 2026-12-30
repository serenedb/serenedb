////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/synchronization/mutex.h>

#include <span>
#include <utility>

#include "iresearch/types/type_map.hpp"
#include "server/formats/json/enums.hpp"
#include "server/formats/json/reader_options.hpp"
#include "server/formats/json/source.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/function/scalar/date/strftime_format.hpp"
#include "server/function/scalar/json/transform.hpp"
#include "server/function/table_function.hpp"

namespace duckdb {

struct JSONStructureNode;

//! Where a column of a GeoJSON Feature scan reads its value from. A Feature has
//! two independent namespaces - its own members and its "properties" - which
//! can both contain the same name, so columns are resolved by position rather
//! than by name. The key is kept separately from the column name, which may
//! have been deduplicated.
struct JSONFeatureColumn {
  //! Whether to read from the Feature's "properties" object instead of from the
  //! Feature itself
  bool from_properties;
  //! The JSON key to read
  std::string key;
};

struct JSONScanData : public TableFunctionData {
 public:
  JSONScanData();
  ~JSONScanData() override;

  void InitializeFormats() { InitializeFormats(options.auto_detect); }
  void InitializeFormats(bool auto_detect);
  void SetKeys(const std::vector<Identifier>& names,
               const std::vector<LogicalType>& types);

 public:
  //! JSON reader options
  JSONReaderOptions options;

  //! The set of keys to extract (case sensitive)
  std::vector<std::string> key_names;
  //! For JSONRecordType::FEATURES: where each column reads its value from, in
  //! bind order
  std::vector<JSONFeatureColumn> feature_columns;

  //! The date format map
  std::unique_ptr<DateFormatMap> date_format_map;
  //! Options when transforming the JSON to columnar data
  JSONTransformOptions transform_options;

  optional_idx max_threads;
  optional_idx estimated_cardinality_per_file;

  //! Whether the detected JSON structure is kept around, so that the schemas of
  //! multiple files can be combined into one later on - see
  //! JSONScan::CombineStructures
  bool keep_structure = false;
  //! Whether "record_type" was auto-detected rather than specified by the user
  bool record_type_auto_detected = false;
  //! Whether the scan reads files whose structure is not detected here
  bool has_unseen_files = false;
  //! Whether the structure describes every record of the files it comes from
  bool saw_every_record = false;
  bool names_differ_only_in_case = false;
  //! The detected structure - only set when "keep_structure" is set and the
  //! schema was auto-detected
  std::unique_ptr<JSONStructureNode> structure;
};

struct JSONScanInfo : public TableFunctionInfo {
 public:
  explicit JSONScanInfo(
    JSONScanType type_p = JSONScanType::INVALID,
    JSONFormat format_p = JSONFormat::AUTO_DETECT,
    JSONRecordType record_type_p = JSONRecordType::AUTO_DETECT,
    bool auto_detect_p = false)
    : type(type_p),
      format(format_p),
      record_type(record_type_p),
      auto_detect(auto_detect_p) {}

  JSONScanType type;
  JSONFormat format;
  JSONRecordType record_type;
  bool auto_detect;
};

struct JSONScan {
 public:
  //! Parse a single read_json option - returns false if the option is not a
  //! JSON reader option
  static bool ParseOption(ClientContext& context, const Identifier& key,
                          const Value& value, JSONReaderOptions& options);

  //! Determine the names/types that are read from the given set of files -
  //! performing auto-detection if required.
  static void BindSchema(
    ClientContext& context, JSONScanData& json_data, MultiFileList& files,
    std::vector<std::shared_ptr<JsonSource>>& sampled_sources,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names);
  static void FinalizeBind(JSONScanData& json_data,
                           std::span<Identifier> names);
  static void DeduplicateColumnNames(std::span<Identifier> names);

  static void AutoDetect(
    ClientContext& context, JSONScanData& json_data,
    std::span<const OpenFileInfo> files,
    std::vector<std::shared_ptr<JsonSource>>& sampled_sources,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names);
  //! Sample the given files and build the JSON structure that describes all of
  //! them
  static std::unique_ptr<JSONStructureNode> DetectStructure(
    ClientContext& context, JSONScanData& json_data,
    std::span<const OpenFileInfo> files,
    std::vector<std::shared_ptr<JsonSource>>& sampled_sources);
  //! Derive the columns that are read from a detected JSON structure. A key
  //! that only had nulls can still get a value when the scan reads other
  //! records than those the structure describes
  static void StructureToColumns(
    ClientContext& context, JSONReaderOptions& options,
    const JSONStructureNode& node, bool saw_every_record,
    std::vector<JSONFeatureColumn>& feature_columns,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names);

  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data,
                        const BoundTableFunction& function);

  static void TableFunctionDefaults(TableFunction& table_function);
  //! The named parameters shared by all read_json variants
  static void AddReadJSONParameters(TableFunction& table_function);
  //! The named parameters that steer the schema auto-detection
  static void AddAutoDetectParameters(TableFunction& table_function);
};

}  // namespace duckdb
