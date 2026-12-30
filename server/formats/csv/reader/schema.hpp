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

#include <span>

#include "iresearch/types/logical_type.hpp"
#include "server/formats/csv/sniffer/result.hpp"

namespace duckdb {

//! Basic CSV Column Info
struct CSVColumnInfo {
  CSVColumnInfo(const Identifier& name_p, const LogicalType& type_p)
    : name(name_p), type(type_p) {}
  Identifier name;
  LogicalType type;
};

//! Basic CSV Schema
struct CSVSchema {
  explicit CSVSchema(const bool empty = false) : empty(empty) {}

  CSVSchema(std::span<const Identifier> names,
            std::span<const LogicalType> types, const std::string& file_path,
            idx_t rows_read, const bool empty = false);

  //! Initializes the schema based on names and types
  void Initialize(std::span<const Identifier> names,
                  std::span<const LogicalType> types,
                  const std::string& file_path);

  //! If the schema is empty
  bool Empty() const { return columns.empty(); }

  //! Whether this schema was determined on a file without any data
  bool IsEmptyFile() const { return empty; }

  //! We merge two schemas by ensuring that the column types are compatible
  //! between both
  void MergeSchemas(const CSVSchema& other, bool null_padding);

  //! Check if two schemas match.
  bool SchemasMatch(std::string& error_message, SnifferResult& sniffer_result,
                    const std::string& cur_file_path,
                    bool is_minimal_sniffer) const;

  //! How many rows were read when generating this schema, this is only used for
  //! sniffing during the binder
  idx_t GetRowsRead() const { return rows_read; }

  std::span<const CSVColumnInfo> Columns() const { return columns; }

  //! Get a vector with names
  std::vector<Identifier> GetNames() const;

  //! Get a vector with types
  std::vector<LogicalType> GetTypes() const;

  //! Replace any SQLNull types with Varchar
  void ReplaceNullWithVarchar();

 private:
  //! If a type can be cast to another
  static bool CanWeCastIt(LogicalTypeId source, LogicalTypeId destination);
  std::vector<CSVColumnInfo> columns;
  identifier_map_t<idx_t> name_idx_map;
  std::string file_path;
  idx_t rows_read = 0;
  bool empty = false;
};

}  // namespace duckdb
