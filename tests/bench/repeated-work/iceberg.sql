SET threads = 1;
CREATE TEMP TABLE iceberg_parts AS
SELECT i::INTEGER AS file_id, CASE WHEN i % 16 = 0 THEN 'NaN'::DOUBLE ELSE (i % 16)::DOUBLE END AS p
FROM range(512) f(i);

COPY (
    SELECT file_id, p, (file_id * 16 + r)::INTEGER AS id
    FROM iceberg_parts CROSS JOIN range(16) t(r)
    ORDER BY file_id, id
) TO 'BENCH_HOME/iceberg_rows' (FORMAT parquet, PARTITION_BY file_id, FIELD_IDS {p: 1, id: 2});

COPY (
    SELECT file_id * 16 AS id FROM iceberg_parts WHERE isnan(p) ORDER BY id
) TO 'BENCH_HOME/iceberg_deletes.parquet' (FORMAT parquet, FIELD_IDS {id: 2});

COPY (
    SELECT 1::INTEGER AS status, 1::BIGINT AS snapshot_id, 1::BIGINT AS sequence_number, 1::BIGINT AS file_sequence_number,
           {content: 0::INTEGER, file_path: filename, file_format: 'PARQUET', partition: {p: p},
            record_count: 16::BIGINT, file_size_in_bytes: size::BIGINT} AS data_file
    FROM read_blob('BENCH_HOME/iceberg_rows/*/*.parquet')
    JOIN iceberg_parts ON regexp_extract(filename, 'file_id=([0-9]+)', 1)::INTEGER = iceberg_parts.file_id
    ORDER BY iceberg_parts.file_id
) TO 'BENCH_HOME/iceberg_data.avro' (
    FORMAT avro,
    METADATA {'schema-id': '0', 'partition-spec-id': '0', 'format-version': '2', 'content': 'data'},
    FIELD_IDS {status: 0, snapshot_id: 1, sequence_number: 3, file_sequence_number: 4,
               data_file: {__duckdb_field_id: 2, content: 134, file_path: 100, file_format: 101,
                           partition: {__duckdb_field_id: 102, p: 1000}, record_count: 103, file_size_in_bytes: 104}}
);

COPY (
    SELECT 1::INTEGER AS status, 1::BIGINT AS snapshot_id, 2::BIGINT AS sequence_number, 2::BIGINT AS file_sequence_number,
           {content: 2::INTEGER, file_path: filename, file_format: 'PARQUET', partition: {p: 'NaN'::DOUBLE},
            record_count: 32::BIGINT, file_size_in_bytes: size::BIGINT, equality_ids: [2]} AS data_file
    FROM read_blob('BENCH_HOME/iceberg_deletes.parquet')
) TO 'BENCH_HOME/iceberg_deletes.avro' (
    FORMAT avro,
    METADATA {'schema-id': '0', 'partition-spec-id': '0', 'format-version': '2', 'content': 'deletes'},
    FIELD_IDS {status: 0, snapshot_id: 1, sequence_number: 3, file_sequence_number: 4,
               data_file: {__duckdb_field_id: 2, content: 134, file_path: 100, file_format: 101,
                           partition: {__duckdb_field_id: 102, p: 1000}, record_count: 103, file_size_in_bytes: 104,
                           equality_ids: {__duckdb_field_id: 135, list: 136}}}
);

COPY (
    SELECT filename AS manifest_path, size::BIGINT AS manifest_length, 0::INTEGER AS partition_spec_id,
           is_delete::INTEGER AS content, (1 + is_delete::INTEGER)::BIGINT AS sequence_number,
           (1 + is_delete::INTEGER)::BIGINT AS min_sequence_number, 1::BIGINT AS added_snapshot_id,
           CASE WHEN is_delete THEN 1 ELSE 512 END AS added_files_count,
           0::INTEGER AS existing_files_count, 0::INTEGER AS deleted_files_count,
           [{contains_null: false, contains_nan: true,
             lower_bound: CASE WHEN NOT is_delete THEN unhex('000000000000f03f') END,
             upper_bound: CASE WHEN NOT is_delete THEN unhex('0000000000002e40') END}] AS partitions
    FROM (SELECT filename, size, filename LIKE '%deletes.avro' AS is_delete FROM read_blob('BENCH_HOME/iceberg_*.avro')) manifests
    ORDER BY content
) TO 'BENCH_HOME/manifest_list.avro' (
    FORMAT avro,
    FIELD_IDS {manifest_path: 500, manifest_length: 501, partition_spec_id: 502, content: 517, sequence_number: 515,
               min_sequence_number: 516, added_snapshot_id: 503, added_files_count: 504,
               existing_files_count: 505, deleted_files_count: 506,
               partitions: {__duckdb_field_id: 507,
                            list: {__duckdb_field_id: 508, contains_null: 509, contains_nan: 518,
                                   lower_bound: {__duckdb_field_id: 510, __duckdb_nullable: true},
                                   upper_bound: {__duckdb_field_id: 511, __duckdb_nullable: true}}}}
);

COPY (
    SELECT to_json({
        'format-version': 2, 'table-uuid': 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee', 'location': 'BENCH_HOME',
        'last-sequence-number': 2, 'last-updated-ms': 1700000000000, 'last-column-id': 128, 'current-schema-id': 0,
        'schemas': [{'type': 'struct', 'schema-id': 0, 'fields': list({
            'id': i::INTEGER, 'name': CASE WHEN i = 1 THEN 'p' WHEN i = 2 THEN 'id' ELSE 'extra_' || i::TEXT END,
            'required': false, 'type': CASE WHEN i = 1 THEN 'double' ELSE 'int' END
        } ORDER BY i)}],
        'default-spec-id': 0,
        'partition-specs': [{'spec-id': 0, 'fields': [{'source-id': 1, 'field-id': 1000, 'name': 'p', 'transform': 'identity'}]}],
        'last-partition-id': 1000, 'default-sort-order-id': 0, 'sort-orders': [{'order-id': 0, 'fields': []}],
        'current-snapshot-id': 1,
        'snapshots': [{'snapshot-id': 1, 'sequence-number': 2, 'timestamp-ms': 1700000000000, 'schema-id': 0,
                       'manifest-list': 'BENCH_HOME/manifest_list.avro', 'summary': {'operation': 'overwrite'}}]
    })::TEXT::BLOB
    FROM range(1, 129) f(i)
) TO 'BENCH_HOME/iceberg.metadata.json' (FORMAT blob);
RESET threads;
