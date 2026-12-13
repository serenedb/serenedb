---
redirect_from:
    - /docs/installation/tarball
title: Install from a tarball
sidebar_label: Tarball
description: "Install SereneDB from a Linux tarball on offline servers or in custom setups. Unpack it, add it to your PATH and start the server."
sidebar_position: 4
split: page
---

# Install from a tarball

A self-contained build you can unpack anywhere. Useful for offline servers or custom setups.

## Download and unpack

Download `serenedb-<version>-linux-<arch>.tar.gz` for your architecture (`amd64` or `arm64`) from [GitHub Releases](https://github.com/serenedb/serenedb/releases) and unpack it:

```sh
tar -xzf serenedb-*-linux-*.tar.gz
```

This creates a `serenedb-<version>-linux-<arch>/` directory with the binary under `usr/bin`. Add that directory to your `PATH` (use the real directory name):

```sh
export PATH="$PWD/serenedb-<version>-linux-<arch>/usr/bin:$PATH"
```

Add the `export` line to your `~/.bashrc` or `~/.zshrc` to keep it after you close the terminal.

## Start the server

```sh
mkdir -p serenedb-data && chmod 700 serenedb-data
serened
```

The server listens on `127.0.0.1:7890` and stores its data in a `serenedb-data` folder in the current directory. The folder holds passwords, secrets and data, and `chmod 700` lets only your user open it. To use a different location, create it the same way and pass it as an argument: `serened ~/serenedb-data`.

Your server is running. Continue with the [Quick Start](../quick-start.md) to connect and run your first query.
