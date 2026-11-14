-- SPDX-License-Identifier: Apache-2.0
-- Copyright 2026 The Karakoram Authors

-- Entries retain their original ID and cluster_uid on import: both are AAD.
CREATE TABLE encryption_keyring (
    owner TEXT NOT NULL,
    id TEXT NOT NULL,
    cluster_uid TEXT NOT NULL,
    namespace TEXT NOT NULL,
    kms TEXT NOT NULL,
    key_json BLOB NOT NULL,
    kcv TEXT NOT NULL,
    wrapped BLOB NOT NULL,
    imported INTEGER NOT NULL,
    created INTEGER NOT NULL,
    rewrapped INTEGER,
    PRIMARY KEY (owner, id)
);
CREATE INDEX encryption_keyring_owner ON encryption_keyring(owner);
CREATE INDEX encryption_keyring_kms ON encryption_keyring(namespace, kms);

CREATE TABLE encryption_kv (
    owner TEXT NOT NULL,
    mount TEXT NOT NULL,
    path TEXT NOT NULL,
    version INTEGER NOT NULL CHECK(version > 0),
    entry TEXT NOT NULL,
    sealed BLOB NOT NULL,
    created INTEGER NOT NULL,
    deleted INTEGER,
    PRIMARY KEY (owner, mount, path, version),
    FOREIGN KEY (owner, entry) REFERENCES encryption_keyring(owner, id)
);
