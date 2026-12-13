---
redirect_from:
    - /docs/sql/statements/create_secret
title: CREATE SECRET
description: "Add a secret to the Secrets Manager with CREATE SECRET and remove it with DROP SECRET. psql keeps CREATE SECRET, with its credentials, in its plain-text history."
split: headings
sidebar_position: 16
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './create-secret.diagram.js';
import DocCallout from "@site/src/components/DocCallout";

The `CREATE SECRET` statement creates a new secret in the [Secrets Manager](../../../data/object-storage/credentials.md). `CREATE SECRET` and `DROP SECRET` require a superuser.

## Syntax for `CREATE SECRET`

<RailroadDiagram source={RailroadSource} production="rrdiagram1" />

<DocCallout type="attention">
psql keeps `CREATE SECRET` statements, with their credentials, in its history file as plain text. So does an interactive [`serenedb shell`](../../cli/serenedb-shell.md), in `~/.sdb_history` or the file that `SDB_HISTORY` names.
</DocCallout>

## Syntax for `DROP SECRET`

<RailroadDiagram source={RailroadSource} production="rrdiagram2" />
