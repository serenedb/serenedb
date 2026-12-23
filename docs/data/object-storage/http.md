---
redirect_from:
- /docs/cookbook/network_cloud_storage/http_import
- /docs/guides/import/http_import
- /docs/guides/network_cloud_storage/http_import
- /docs/preview/guides/network_cloud_storage/http_import
- /docs/stable/guides/network_cloud_storage/http_import
title: "HTTP Parquet Import: read Parquet files from a URL"
sidebar_label: HTTP Parquet Import
description: "Query a Parquet file over HTTP or HTTPS in SereneDB by passing its URL to read_parquet, or by writing the URL in the FROM clause."
split: page
sidebar_position: 3
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB can read Parquet files over `http(s)`:

<SqlLogicTest id="data/object-storage/http/example_003" />

For example:

<SqlLogicTest id="data/object-storage/http/example_004" />

Moreover, the `read_parquet` function itself can also be omitted thanks to the replacement scan mechanism:

<SqlLogicTest id="data/object-storage/http/example_005" />

To send a token or other headers with the request, create an [`http` secret](./credentials.md#http-secrets).

If a server ignores a byte range and returns the whole file, concurrent readers of the same URL in a query share one probe and one full download. Set `auto_fallback_to_full_download = false` to report an error instead. The [HTTP log](../../operate/logging.md) lists the probe: a `GET` with a `Range` header, answered with `OK_200`.
