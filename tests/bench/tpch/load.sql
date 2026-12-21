CREATE TABLE customer WITH (compaction_interval = 0) AS SELECT * FROM read_parquet({{customer}});
CREATE TABLE lineitem WITH (compaction_interval = 0) AS SELECT * FROM read_parquet({{lineitem}});
CREATE TABLE nation WITH (compaction_interval = 0) AS SELECT * FROM read_parquet({{nation}});
CREATE TABLE orders WITH (compaction_interval = 0) AS SELECT * FROM read_parquet({{orders}});
CREATE TABLE part WITH (compaction_interval = 0) AS SELECT * FROM read_parquet({{part}});
CREATE TABLE partsupp WITH (compaction_interval = 0) AS SELECT * FROM read_parquet({{partsupp}});
CREATE TABLE region WITH (compaction_interval = 0) AS SELECT * FROM read_parquet({{region}});
CREATE TABLE supplier WITH (compaction_interval = 0) AS SELECT * FROM read_parquet({{supplier}});
