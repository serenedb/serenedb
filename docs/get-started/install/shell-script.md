---
redirect_from:
    - /docs/installation/shell-script
title: Install with the shell script
sidebar_label: Shell script
description: "Install SereneDB on Linux with a one-line shell script, without root. Then start the server with serened and choose where it stores its data."
sidebar_position: 1
split: page
---

import DocCallout from "@site/src/components/DocCallout";

# Install with the shell script

The quickest way to install SereneDB on Linux. No root needed.

```sh
curl https://linux.serenedb.com | sh
```

This installs the `serenedb` and `serened` commands for your user. On macOS, Windows or an unsupported CPU architecture the script stops and points you to [Docker](./docker.md).

<DocCallout type="tip">
If `serened` is not found afterwards, the script prints the one line to add to your `~/.bashrc` or `~/.zshrc`.
</DocCallout>

## Start the server

```sh
mkdir -p serenedb-data && chmod 700 serenedb-data
serened
```

The server listens on `127.0.0.1:7890` and stores its data in a `serenedb-data` folder in the current directory. The folder holds passwords, secrets and data, and `chmod 700` lets only your user open it. To use a different location, create it the same way and pass it as an argument: `serened ~/serenedb-data`.

Your server is running. Continue with the [Quick Start](../quick-start.md) to connect and run your first query.
