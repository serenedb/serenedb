////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "pg/catalog/functions/functions.h"

namespace sdb::pg {
namespace {

constexpr duckdb::BuiltinMacro kMacros[] = {
  // clang-format off
  {.name = "pg_get_keywords",
   .query =
   R"(SELECT word,
             catcode,
             NULL::BOOLEAN AS barelabel,
             CASE catcode
               WHEN 'R' THEN 'reserved'
               WHEN 'T' THEN 'reserved (can be function or type name)'
               WHEN 'C' THEN 'unreserved (cannot be function or type name)'
               ELSE 'unreserved'
             END AS catdesc,
             NULL::TEXT AS baredesc
      FROM (SELECT keyword_name AS word,
                   CASE
                     WHEN bool_or(keyword_category = 'reserved') THEN 'R'
                     WHEN bool_or(keyword_category = 'unreserved') THEN 'U'
                     WHEN bool_or(keyword_category = 'type_function') AND
                          bool_or(keyword_category = 'column_name') THEN 'U'
                     WHEN bool_or(keyword_category = 'type_function') THEN 'T'
                     ELSE 'C'
                   END::"char" AS catcode
            FROM sdb_keywords()
            GROUP BY keyword_name)
      ORDER BY word)"},

  {.name = "pg_stat_get_activity",
   .parameters = {{"target_pid"}},
   .query =
   R"(SELECT S.datid AS datid,
             S.pid AS pid,
             S.usesysid AS usesysid,
             S.application_name AS application_name,
             S.state AS state,
             S.query AS query,
             NULL::TEXT AS wait_event_type,
             NULL::TEXT AS wait_event,
             to_timestamp(S.xact_start_us / 1000000.0) AS xact_start,
             to_timestamp(S.query_start_us / 1000000.0) AS query_start,
             to_timestamp(S.backend_start_us / 1000000.0) AS backend_start,
             to_timestamp(S.state_change_us / 1000000.0) AS state_change,
             S.client_addr::INET AS client_addr,
             S.client_hostname AS client_hostname,
             S.client_port AS client_port,
             NULL::XID AS backend_xid,
             NULL::XID AS backend_xmin,
             CASE WHEN S.state IS NULL THEN NULL
                  WHEN S.client_port IS NULL THEN 'background worker'
                  ELSE 'client backend' END AS backend_type,
             S.ssl AS ssl,
             S.sslversion AS sslversion,
             S.sslcipher AS sslcipher,
             S.sslbits AS sslbits,
             S.ssl_client_dn AS ssl_client_dn,
             S.ssl_client_serial AS ssl_client_serial,
             S.ssl_issuer_dn AS ssl_issuer_dn,
             CASE WHEN S.ssl IS NOT NULL THEN false END AS gss_auth,
             NULL::TEXT AS gss_princ,
             CASE WHEN S.ssl IS NOT NULL THEN false END AS gss_enc,
             CASE WHEN S.ssl IS NOT NULL THEN false END AS gss_delegation,
             NULL::INTEGER AS leader_pid,
             NULL::BIGINT AS query_id
      FROM pg_catalog.sdb_progress AS S
      WHERE target_pid IS NULL OR S.pid = target_pid)"},

  {.name = "pg_stat_get_progress_info",
   .parameters = {{"cmdtype"}},
   .query =
   R"(SELECT S.pid AS pid,
             S.datid AS datid,
             S.relid AS relid,
             CAST(CASE upper(cmdtype)
                    WHEN 'VACUUM' THEN CASE S.phase
                                         WHEN 'initializing' THEN 0
                                         WHEN 'scanning heap' THEN 1
                                         WHEN 'vacuuming indexes' THEN 2
                                         WHEN 'vacuuming heap' THEN 3
                                         WHEN 'cleaning up indexes' THEN 4
                                         WHEN 'truncating heap' THEN 5
                                         WHEN 'performing final cleanup' THEN 6
                                       END
                    WHEN 'ANALYZE' THEN CASE S.phase
                                          WHEN 'initializing' THEN 0
                                          WHEN 'acquiring sample rows' THEN 1
                                          WHEN 'acquiring inherited sample rows' THEN 2
                                          WHEN 'computing statistics' THEN 3
                                          WHEN 'computing extended statistics' THEN 4
                                          WHEN 'finalizing analyze' THEN 5
                                        END
                    WHEN 'CLUSTER' THEN 1
                    WHEN 'CREATE INDEX' THEN CASE S.command
                                               WHEN 'CREATE INDEX' THEN 1
                                               WHEN 'REINDEX' THEN 3
                                             END
                    WHEN 'BASEBACKUP' THEN CASE S.phase
                                             WHEN 'initializing' THEN 0
                                             WHEN 'waiting for checkpoint to finish' THEN 1
                                             WHEN 'estimating backup size' THEN 2
                                             WHEN 'streaming database files' THEN 3
                                             WHEN 'waiting for wal archiving to finish' THEN 4
                                             WHEN 'transferring wal files' THEN 5
                                           END
                    WHEN 'COPY' THEN S.bytes_processed
                    ELSE 0
                  END AS BIGINT) AS param1,
             CAST(CASE upper(cmdtype)
                    WHEN 'VACUUM' THEN S.steps_total
                    WHEN 'CLUSTER' THEN CASE S.phase
                                          WHEN 'initializing' THEN 0
                                          WHEN 'seq scanning heap' THEN 1
                                          WHEN 'index scanning heap' THEN 2
                                          WHEN 'sorting tuples' THEN 3
                                          WHEN 'writing new heap' THEN 4
                                          WHEN 'swapping relation files' THEN 5
                                          WHEN 'rebuilding index' THEN 6
                                          WHEN 'performing final cleanup' THEN 7
                                        END
                    WHEN 'BASEBACKUP' THEN S.bytes_total
                    WHEN 'COPY' THEN S.bytes_total
                    ELSE 0
                  END AS BIGINT) AS param2,
             CAST(CASE upper(cmdtype)
                    WHEN 'VACUUM' THEN S.step
                    WHEN 'CLUSTER' THEN S.current_relid
                    WHEN 'BASEBACKUP' THEN S.bytes_processed
                    WHEN 'COPY' THEN S.tuples_processed
                    ELSE 0
                  END AS BIGINT) AS param3,
             CAST(CASE upper(cmdtype)
                    WHEN 'CLUSTER' THEN S.tuples_processed
                    WHEN 'BASEBACKUP' THEN S.items_total
                    ELSE 0
                  END AS BIGINT) AS param4,
             CAST(CASE upper(cmdtype)
                    WHEN 'BASEBACKUP' THEN S.items_processed
                    WHEN 'COPY' THEN CASE S.command
                                       WHEN 'COPY FROM' THEN 1
                                       WHEN 'COPY TO' THEN 2
                                     END
                    ELSE 0
                  END AS BIGINT) AS param5,
             CAST(CASE upper(cmdtype)
                    WHEN 'ANALYZE' THEN S.items_total
                    WHEN 'CLUSTER' THEN S.steps_total
                    WHEN 'COPY' THEN CASE S.io_type
                                       WHEN 'FILE' THEN 1
                                       WHEN 'PROGRAM' THEN 2
                                       WHEN 'PIPE' THEN 3
                                       WHEN 'CALLBACK' THEN 4
                                     END
                    ELSE 0
                  END AS BIGINT) AS param6,
             CAST(CASE upper(cmdtype)
                    WHEN 'ANALYZE' THEN S.items_processed
                    WHEN 'CLUSTER' THEN S.step
                    WHEN 'CREATE INDEX' THEN S.current_relid
                    ELSE 0
                  END AS BIGINT) AS param7,
             CAST(CASE upper(cmdtype)
                    WHEN 'ANALYZE' THEN S.current_relid
                    ELSE 0
                  END AS BIGINT) AS param8,
             CAST(CASE upper(cmdtype)
                    WHEN 'VACUUM' THEN S.items_total
                    ELSE 0
                  END AS BIGINT) AS param9,
             CAST(CASE upper(cmdtype)
                    WHEN 'VACUUM' THEN S.items_processed
                    WHEN 'CREATE INDEX' THEN CASE S.phase
                                               WHEN 'initializing' THEN 0
                                               WHEN 'building index' THEN 2
                                             END
                    ELSE 0
                  END AS BIGINT) AS param10,
             0::BIGINT AS param11,
             CAST(CASE upper(cmdtype)
                    WHEN 'CREATE INDEX' THEN S.tuples_total
                    ELSE 0
                  END AS BIGINT) AS param12,
             CAST(CASE upper(cmdtype)
                    WHEN 'CREATE INDEX' THEN S.tuples_processed
                    ELSE 0
                  END AS BIGINT) AS param13,
             0::BIGINT AS param14,
             0::BIGINT AS param15,
             0::BIGINT AS param16,
             0::BIGINT AS param17,
             0::BIGINT AS param18,
             0::BIGINT AS param19,
             0::BIGINT AS param20
      FROM pg_catalog.sdb_progress AS S
      WHERE CASE upper(cmdtype)
              WHEN 'COPY' THEN S.command IN ('COPY FROM', 'COPY TO')
              WHEN 'CREATE INDEX' THEN S.command IN ('CREATE INDEX', 'REINDEX')
              ELSE S.command = upper(cmdtype)
            END)"},

  {.name = "pg_stat_get_recovery_prefetch",
   .query =
   R"(SELECT NULL::TIMESTAMPTZ AS stats_reset,
             0::BIGINT AS prefetch,
             0::BIGINT AS hit,
             0::BIGINT AS skip_init,
             0::BIGINT AS skip_new,
             0::BIGINT AS skip_fpw,
             0::BIGINT AS skip_rep,
             0::INTEGER AS wal_distance,
             0::INTEGER AS block_distance,
             0::INTEGER AS io_depth)"},

  {.name = "pg_stat_get_archiver",
   .query =
   R"(SELECT 0::BIGINT AS archived_count,
             NULL::TEXT AS last_archived_wal,
             NULL::TIMESTAMPTZ AS last_archived_time,
             0::BIGINT AS failed_count,
             NULL::TEXT AS last_failed_wal,
             NULL::TIMESTAMPTZ AS last_failed_time,
             NULL::TIMESTAMPTZ AS stats_reset)"},

  {.name = "pg_stat_get_wal",
   .query =
   R"(SELECT 0::BIGINT AS wal_records,
             0::BIGINT AS wal_fpi,
             0::NUMERIC AS wal_bytes,
             0::BIGINT AS wal_buffers_full,
             NULL::TIMESTAMPTZ AS stats_reset)"},

  // PG regexp functions wrapping DuckDB builtins

  {"regexp_count", {{"text"}, {"pattern"}},
   "len(regexp_extract_all(text, pattern))"},
  {"regexp_count", {{"text"}, {"pattern"}, {"start"}},
   "len(regexp_extract_all(text[start:], pattern))"},

  {"regexp_substr", {{"text"}, {"pattern"}},
   "CASE WHEN regexp_matches(text, pattern) THEN regexp_extract(text, pattern) END"},
  {"regexp_substr", {{"text"}, {"pattern"}, {"start"}},
   "CASE WHEN regexp_matches(text[start:], pattern) THEN regexp_extract(text[start:], pattern) END"},

  // PG array functions missing from DuckDB

  {"array_remove", {{"arr"}, {"elem"}},
   "list_filter(arr, lambda x: x IS DISTINCT FROM elem)"},

  {"trim_array", {{"arr"}, {"n"}}, "arr[:len(arr) - n]"},

  {"array_positions", {{"arr"}, {"elem"}},
   "list_filter(list_transform(arr, lambda x, i: CASE WHEN x IS NOT DISTINCT FROM elem THEN i ELSE NULL END), lambda x: x IS NOT NULL)"},

  {"array_replace", {{"arr"}, {"old_elem"}, {"new_elem"}},
   "list_transform(arr, lambda x: CASE WHEN x IS NOT DISTINCT FROM old_elem THEN new_elem ELSE x END)"},

  {"array_lower", {{"arr"}, {"dim"}},
   "CASE WHEN array_length(arr, dim) IS NULL THEN NULL ELSE 1 END"},

  {"array_upper", {{"arr"}, {"dim"}}, "array_length(arr, dim)"},

  // PG datetime functions missing from DuckDB
  {"clock_timestamp", {}, "now()"},
  // timeofday: wall clock as formatted text
  {"timeofday", {},
   "strftime(now()::timestamp, '%a %b %d %H:%M:%S %Y UTC')"},

  // PG math functions missing from DuckDB

  // Degree-based trigonometric functions
  {"sind", {{"x"}}, "sin(radians(x))"},
  {"cosd", {{"x"}}, "cos(radians(x))"},
  {"tand", {{"x"}}, "tan(radians(x))"},
  {"asind", {{"x"}}, "degrees(asin(x))"},
  {"acosd", {{"x"}}, "degrees(acos(x))"},
  {"atand", {{"x"}}, "degrees(atan(x))"},
  {"atan2d", {{"y"}, {"x"}}, "degrees(atan2(y, x))"},

  {"int4inc", {{"x", "integer"}}, "x + 1"},
  {"int8_sum", {{"running_sum"}, {"value", "bigint"}},
   R"(coalesce(running_sum + CAST(value AS DECIMAL(19, 0)), running_sum,
               CAST(value AS DECIMAL(19, 0))))"},
  {"numeric_inc", {{"x"}}, "x + CAST(1 AS DECIMAL(1, 0))"},
  {"numeric_exp", {{"x"}}, "dexp(x)"},
  {"numeric_ln", {{"x"}}, "dlog1(x)"},
  {"numeric_log", {{"b"}, {"x"}}, "log(b, x)"},
  {"numeric_sqrt", {{"x"}}, "dsqrt(x)"},
  {"pg_lsn", {{"x"}}, "CAST(x AS pg_lsn)"},
  {"pg_wal_lsn_diff", {{"a"}, {"b"}}, "CAST(a AS pg_lsn) - CAST(b AS pg_lsn)"},

  {"casefold", {{"s", "varchar"}}, "lower(s)"},
  {"string_to_table", {{"s", "varchar"}, {"sep", "varchar"}},
   "unnest(string_to_array(s, sep))"},
  {"string_to_table",
   {{"s", "varchar"}, {"sep", "varchar"}, {"null_string", "varchar"}},
   "unnest(string_to_array(s, sep, null_string))"},
  {"textlen", {{"s", "varchar"}}, "CAST(length(s) AS INTEGER)"},
  {"similar_escape", {{"pattern", "varchar"}, {"esc", "varchar"}},
   R"(CASE WHEN esc IS NULL THEN similar_to_escape(pattern)
           ELSE similar_to_escape(pattern, esc) END)"},

  // adbin / conbin already hold the deparsed expression rather than a node
  // tree, so deparsing it is handing it back.
  {"pg_get_expr", {{"node_text"}, {"rel_oid"}}, "CAST(node_text AS TEXT)"},
  {"pg_get_expr", {{"node_text"}, {"rel_oid"}, {"pretty_bool"}},
   "CAST(node_text AS TEXT)"},

  {"oidvectortypes", {{"v"}},
   R"(array_to_string(
        list_transform(v, lambda x: pg_catalog.format_type(x, NULL)), ', '))"},

  {"pg_indexam_has_property", {{"am"}, {"property"}},
   R"(CASE (SELECT amname FROM pg_catalog.pg_am WHERE oid = am AND amtype = 'i')
        WHEN 'inverted' THEN CASE lower(property)
          WHEN 'can_order' THEN false WHEN 'can_unique' THEN true
          WHEN 'can_multi_col' THEN true WHEN 'can_exclude' THEN false
          WHEN 'can_include' THEN true END
      END)"},

  {"pg_index_has_property", {{"index"}, {"property"}},
   R"(CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_index i
                        WHERE i.indexrelid = index)
        THEN CASE lower(property)
          WHEN 'clusterable' THEN false WHEN 'index_scan' THEN true
          WHEN 'bitmap_scan' THEN false WHEN 'backward_scan' THEN false END
      END)"},

  {"pg_index_column_has_property", {{"index"}, {"attno"}, {"property"}},
   R"(CASE WHEN attno >= 1 AND attno <= (SELECT i.indnatts FROM pg_catalog.pg_index i
                                         WHERE i.indexrelid = index)
        THEN CASE lower(property)
          WHEN 'orderable' THEN false WHEN 'distance_orderable' THEN false
          WHEN 'returnable' THEN false WHEN 'search_array' THEN false
          WHEN 'search_nulls' THEN false END
      END)"},

  // Recovery status: SereneDB is always a primary (no WAL-replay standby
  // mode), so both are constant false. pgAdmin calls these on every connect.
  {"pg_is_in_recovery", {}, "false"},
  {"pg_is_wal_replay_paused", {}, "false"},

  {"pg_relation_is_publishable", {{"a"}}, "false"},
  {.name = "pg_partition_ancestors",
   .parameters = {{"relid"}},
   .query = "SELECT CAST(relid AS regclass) AS relid"},
  {"pg_indexam_progress_phasename", {{"a"}, {"b"}}, "CAST(NULL AS TEXT)"},
  {"pg_statistics_obj_is_visible", {{"a"}}, "CAST(NULL AS BOOLEAN)"},
  {"pg_conversion_is_visible", {{"a"}},
   "(SELECT true FROM pg_catalog.pg_conversion WHERE oid = a)"},
  {"pg_opclass_is_visible", {{"a"}},
   "(SELECT true FROM pg_catalog.pg_opclass WHERE oid = a)"},
  {"pg_operator_is_visible", {{"a"}},
   "(SELECT true FROM pg_catalog.pg_operator WHERE oid = a)"},
  {"pg_opfamily_is_visible", {{"a"}},
   "(SELECT true FROM pg_catalog.pg_opfamily WHERE oid = a)"},
  {"pg_ts_config_is_visible", {{"a"}},
   "(SELECT true FROM pg_catalog.pg_ts_config WHERE oid = a)"},
  {"pg_ts_parser_is_visible", {{"a"}},
   "(SELECT true FROM pg_catalog.pg_ts_parser WHERE oid = a)"},
  {"pg_ts_template_is_visible", {{"a"}},
   "(SELECT true FROM pg_catalog.pg_ts_template WHERE oid = a)"},

  {.name = "pg_options_to_table",
   .parameters = {{"opts"}},
   .query =
   R"(SELECT CAST(CASE WHEN strpos(o, '=') = 0 THEN o
                       ELSE substr(o, 1, strpos(o, '=') - 1) END AS TEXT) AS option_name,
             CAST(CASE WHEN strpos(o, '=') = 0 THEN NULL
                       ELSE substr(o, strpos(o, '=') + 1) END AS TEXT) AS option_value
      FROM unnest(CAST(opts AS TEXT[])) AS t(o))"},

  // --- Real, PG-faithful privilege / row-security oracles. These return PG's
  // actual answer for every reachable input (not permissive placeholders). ---

  // SereneDB has no RLS (no CREATE POLICY, relrowsecurity always false), so
  // row security is never active -- PG also returns false for every reachable
  // input (no-policy table, system oid, non-owner). Matches PG.
  {"row_security_active", {{"a"}},
   "CASE WHEN CAST(a AS regclass) IS NOT NULL THEN false END"},

  // Real: name||'_'||oid, matching PG's nameconcatoid.
  {"nameconcatoid", {{"a"}, {"b"}},
   "CAST(a || '_' || CAST(b AS TEXT) AS TEXT)"},

  {"getdatabaseencoding", {}, "'UTF8'"},
  {"getpgusername", {}, "CAST(current_user AS name)"},
  {"pg_jit_available", {}, "false"},
  {"pg_numa_available", {}, "false"},
  {"pg_sleep_for", {{"duration", "interval"}},
   R"(pg_sleep(extract(epoch FROM clock_timestamp() + duration) -
               extract(epoch FROM clock_timestamp())))"},
  {"pg_sleep_until", {{"wakeup", "timestamptz"}},
   R"(pg_sleep(extract(epoch FROM wakeup) -
               extract(epoch FROM clock_timestamp())))"},
  {"pg_blocking_pids", {{"pid", "integer"}},
   "CASE WHEN pid IS NOT NULL THEN '{}'::INTEGER[] END"},
  {"pg_safe_snapshot_blocking_pids", {{"pid", "integer"}},
   "CASE WHEN pid IS NOT NULL THEN '{}'::INTEGER[] END"},
  {.name = "pg_available_wal_summaries",
   .query =
   R"(SELECT NULL::bigint AS tli,
             NULL::pg_lsn AS start_lsn,
             NULL::pg_lsn AS end_lsn
      WHERE false)"},
  {"make_interval",
   {{"years", "integer", "0"}, {"months", "integer", "0"},
    {"weeks", "integer", "0"}, {"days", "integer", "0"},
    {"hours", "integer", "0"}, {"mins", "integer", "0"},
    {"secs", "double", "0.0"}},
   R"(to_months(years::BIGINT * 12 + months) +
      to_days(weeks::BIGINT * 7 + days) +
      to_microseconds(hours::BIGINT * 3600000000 + mins::BIGINT * 60000000 +
                      round_even(secs * 1000000, 0)::BIGINT))"},
  {"sdb_json_value", {{"v"}},
   R"(CASE WHEN v IS NULL THEN 'null'
           WHEN typeof(v) = 'JSON' OR typeof(v) LIKE 'DECIMAL%'
             THEN CAST(v AS VARCHAR)
           WHEN typeof(v) = 'TIMESTAMP'
             THEN '"' || replace(CAST(v AS VARCHAR), ' ', 'T') || '"'
           WHEN typeof(v) = 'TIMESTAMP WITH TIME ZONE'
             THEN '"' || regexp_replace(replace(CAST(v AS VARCHAR), ' ', 'T'),
                                        '([+-][0-9][0-9])$', '\1:00') || '"'
           WHEN CAST(to_json(v) AS VARCHAR) IN ('NaN', 'Infinity', '-Infinity')
             THEN '"' || CAST(to_json(v) AS VARCHAR) || '"'
           ELSE CAST(to_json(v) AS VARCHAR) END)"},
  {"sdb_json_array", {{"elements"}},
   R"(CAST('[' || array_to_string(list_transform(elements, lambda e, i:
        CASE WHEN i > 1 AND e IS NOT NULL AND
                  (typeof(e) LIKE 'STRUCT%' OR typeof(e) LIKE '%]')
             THEN chr(10) || ' ' ELSE '' END || sdb_json_value(e)), ', ') ||
           ']' AS JSON))"},
  {"sdb_json_member", {{"key"}, {"value"}},
   R"(CASE WHEN key IS NULL THEN error('null value not allowed for object key')
           ELSE CAST(to_json(CAST(key AS VARCHAR)) AS VARCHAR) END ||
      ' : ' || sdb_json_value(value))"},
  {"sdb_json_strict_member", {{"key"}, {"value"}},
   R"(CASE WHEN key IS NULL OR value IS NOT NULL
           THEN sdb_json_member(key, value) END)"},
  {"sdb_json_pair", {{"key"}, {"value"}},
   R"({'key': CAST(key AS VARCHAR), 'member': sdb_json_member(key, value)})"},
  {"sdb_json_strict_pair", {{"key"}, {"value"}},
   R"({'key': CAST(key AS VARCHAR),
       'member': sdb_json_strict_member(key, value)})"},
  {"sdb_json_object", {{"members"}},
   R"(CASE WHEN members IS NOT NULL
           THEN CAST('{ ' || coalesce(array_to_string(members, ', '), '') ||
                     ' }' AS JSON) END)"},
  {"sdb_json_repeated", {{"keys"}},
   "list_filter(keys, lambda k, i: list_position(keys, k) < i)[1]"},
  {"sdb_json_unique_object", {{"pairs"}},
   R"(CASE WHEN len(pairs) <>
                list_unique(list_transform(pairs, lambda p: p.key))
             THEN error('duplicate JSON object key value: ' ||
                        CAST(to_json(sdb_json_repeated(
                          list_transform(pairs, lambda p: p.key))) AS VARCHAR))
           ELSE sdb_json_object(list_transform(pairs, lambda p: p.member))
      END)"},
  {"json_agg", {{"x"}}, "sdb_json_array(list(x))"},
  {"json_agg_strict", {{"x"}},
   "sdb_json_array(list_filter(list(x), lambda e: e IS NOT NULL))"},
  {"json_object_agg", {{"key"}, {"value"}},
   R"(CAST('{ ' || string_agg(sdb_json_member(key, value), ', ') || ' }'
           AS JSON))"},
  {"json_object_agg_strict", {{"key"}, {"value"}},
   "sdb_json_object(list(sdb_json_strict_member(key, value)))"},
  {"json_object_agg_unique", {{"key"}, {"value"}},
   "sdb_json_unique_object(list(sdb_json_pair(key, value)))"},
  {"json_object_agg_unique_strict", {{"key"}, {"value"}},
   "sdb_json_unique_object(list(sdb_json_strict_pair(key, value)))"},
  // clang-format on
};

}  // namespace

const std::span<const duckdb::BuiltinMacro> kPgCatalogMacros = kMacros;

}  // namespace sdb::pg
