---
redirect_from:
- /docs/guides/file_formats/file_access
- /docs/preview/guides/file_formats/file_access
- /docs/stable/guides/file_formats/file_access
title: "Local File Paths and file: URLs"
sidebar_label: 'File Access with the file: Protocol'
description: "Access local files in SereneDB with file: URLs. See the accepted forms, such as file:///path, and the unsupported ones, such as relative paths and remote hosts."
split: page
---

SereneDB supports using the `file:` protocol. It currently supports the following formats:

* `file:/some/path` (host omitted completely)
* `file:///some/path` (empty host)
* `file://localhost/some/path` (`localhost` as host)

Note that the following formats are *not* supported because they are non-standard:

* `file:some/relative/path` (relative path)
* `file://some/path` (double-slash path)

Additionally, the `file:` protocol currently does not support remote (non-localhost) hosts.
