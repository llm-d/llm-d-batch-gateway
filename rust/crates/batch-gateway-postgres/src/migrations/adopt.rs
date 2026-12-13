//! Adoption of the tables builds before migrations created: each table
//! group (files, batches, worker tables) is absent or carries a version in a
//! version table of its own. Adoption brings every group to the baseline,
//! creating absent groups and upgrading older ones in place, drops the
//! version tables and records the baseline, in one transaction.

use sqlx::{AssertSqlSafe, Connection as _, PgConnection};

use crate::{
    batches::{schema as batch_schema, worker::schema as worker_schema},
    files::schema as file_schema,
    migrations::{
        LegacySchema, MIGRATIONS, MigrationError, MigrationNumber, SchemaTables,
        baseline_contracts, history,
    },
    schema::validate_tables,
};

/// The advisory lock key builds before migrations held while initializing
/// their tables, with the current schema as the second key.
const LEGACY_LOCK: &str = "batch-gateway-schema-init";

/// What exists of one table group.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Group {
    /// None of its tables.
    Absent,
    /// Every table, version table included.
    Present,
    /// Some of its tables.
    Partial,
}

/// The group made of `tables`, given which exist.
fn group(existing: &[bool]) -> Group {
    if existing.iter().all(|exists| *exists) {
        Group::Present
    } else if existing.iter().any(|exists| *exists) {
        Group::Partial
    } else {
        Group::Absent
    }
}

/// The tables of builds before migrations for `tables`, or `None` when none
/// exists.
pub(crate) async fn detect(
    connection: &mut PgConnection,
    tables: &SchemaTables,
) -> Result<Option<LegacySchema>, MigrationError> {
    let (files, batches) = (&tables.files, &tables.batches);
    let names = [
        files.as_str().to_owned(),
        file_schema::store_binding_table(files),
        file_schema::legacy_version_table(files),
        batches.as_str().to_owned(),
        batch_schema::legacy_version_table(batches),
        worker_schema::ledger_table(batches),
        worker_schema::attempts_table(batches),
        worker_schema::legacy_version_table(batches),
    ];
    let existing: Vec<bool> = sqlx::query_scalar(
        "SELECT to_regclass(n) IS NOT NULL FROM unnest($1::text[]) WITH ORDINALITY AS t(n, o) \
         ORDER BY o",
    )
    .bind(names.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    let [
        files_exists,
        binding_exists,
        files_version,
        batches_exists,
        batches_version,
        ledger_exists,
        attempts_exists,
        worker_version,
    ] = existing.as_slice()
    else {
        return Err(MigrationError::Unrecognized(format!(
            "expected {} table lookups, got {}",
            names.len(),
            existing.len()
        )));
    };
    let groups = [
        (
            "files",
            group(&[*files_exists, *binding_exists, *files_version]),
            file_schema::legacy_version_table(files),
        ),
        (
            "batches",
            group(&[*batches_exists, *batches_version]),
            batch_schema::legacy_version_table(batches),
        ),
        (
            "worker",
            group(&[*ledger_exists, *attempts_exists, *worker_version]),
            worker_schema::legacy_version_table(batches),
        ),
    ];
    let mut versions = [None; 3];
    for ((name, group, version_table), version) in groups.iter().zip(&mut versions) {
        match group {
            Group::Absent => {}
            Group::Partial => {
                return Err(MigrationError::Unrecognized(format!(
                    "only some tables of the {name} group exist, without a migration recorded \
                     for files table `{files}` and batches table `{batches}`"
                )));
            }
            Group::Present => *version = Some(stored_version(connection, version_table).await?),
        }
    }
    let [files_version, batches_version, worker_version] = versions;
    if worker_version.is_some() && batches_version.is_none() {
        return Err(MigrationError::Unrecognized(format!(
            "the worker tables of `{batches}` exist without the batches table"
        )));
    }
    let legacy = LegacySchema {
        files: files_version,
        batches: batches_version,
        worker: worker_version,
    };
    Ok((legacy.files.is_some() || legacy.batches.is_some()).then_some(legacy))
}

/// The one version stamped in `version_table`.
async fn stored_version(
    connection: &mut PgConnection,
    version_table: &str,
) -> Result<i64, MigrationError> {
    let versions: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT version FROM {version_table}"
    )))
    .fetch_all(connection)
    .await?;
    match versions.as_slice() {
        [version] => Ok(*version),
        _ => Err(MigrationError::Unrecognized(format!(
            "`{version_table}` holds {} versions instead of one",
            versions.len()
        ))),
    }
}

/// Bring the tables of builds before migrations to the baseline and record
/// it, in one transaction under the lock those builds took. Returns what
/// was adopted, or `None` when there was nothing to adopt.
pub(crate) async fn adopt(
    connection: &mut PgConnection,
    tables: &SchemaTables,
) -> Result<Option<LegacySchema>, MigrationError> {
    let Some(baseline) = MIGRATIONS.first() else {
        return Ok(None);
    };
    let mut transaction = connection.begin().await?;
    sqlx::query(
        "SELECT set_config('lock_timeout', '30s', true), \
         pg_advisory_xact_lock(hashtext($1), hashtext(current_schema()))",
    )
    .bind(LEGACY_LOCK)
    .execute(&mut *transaction)
    .await?;
    let Some(legacy) = detect(&mut transaction, tables).await? else {
        return Ok(None);
    };
    let before = [
        legacy
            .files
            .map(|_| file_schema::base_contracts(&tables.files)),
        legacy
            .batches
            .map(|_| batch_schema::base_contracts(&tables.batches)),
        legacy
            .worker
            .map(|_| worker_schema::base_contracts(&tables.batches)),
    ]
    .into_iter()
    .flatten()
    .flatten()
    .collect::<Vec<_>>();
    validate_tables(&mut transaction, &before).await?;
    let statements = upgrade(tables, &legacy)?;
    sqlx::raw_sql(AssertSqlSafe(statements.join(";\n")))
        .execute(&mut *transaction)
        .await?;
    validate_tables(&mut transaction, &baseline_contracts(tables)).await?;
    history::record(
        &mut transaction,
        tables,
        baseline,
        &baseline.checksum(tables),
        baseline.number,
        Some(legacy.to_string()),
    )
    .await?;
    transaction.commit().await?;
    tracing::info!(
        files = %tables.files,
        batches = %tables.batches,
        adopted_from = %legacy,
        number = %MigrationNumber(1),
        "adopted the schema of an earlier build as the baseline"
    );
    Ok(Some(legacy))
}

/// The statements that bring `legacy` to the baseline and drop its version
/// tables.
fn upgrade(tables: &SchemaTables, legacy: &LegacySchema) -> Result<Vec<String>, MigrationError> {
    let (files, batches) = (&tables.files, &tables.batches);
    let unknown = |table: String, version: i64| MigrationError::LegacyVersion { table, version };
    let mut statements = Vec::new();
    match legacy.files {
        None => {
            statements.extend(file_schema::table_ddl(files));
            statements.extend(file_schema::usage_ddl(files));
        }
        Some(file_schema::LEGACY_VERSION_WITHOUT_LEDGER) => {
            statements.extend(file_schema::usage_ddl(files));
            statements.push(file_schema::fill_usage(files));
        }
        Some(file_schema::LEGACY_VERSION) => {}
        Some(version) => return Err(unknown(file_schema::legacy_version_table(files), version)),
    }
    match legacy.batches {
        None => statements.extend(batch_schema::table_ddl(batches)),
        Some(batch_schema::LEGACY_VERSION_WITHOUT_TRACE) => {
            statements.extend(batch_schema::trace_upgrade(batches));
            statements.push(batch_schema::takeover_upgrade(batches));
        }
        Some(batch_schema::LEGACY_VERSION_WITHOUT_TAKEOVERS) => {
            statements.push(batch_schema::takeover_upgrade(batches));
        }
        Some(batch_schema::LEGACY_VERSION) => {}
        Some(version) => {
            return Err(unknown(
                batch_schema::legacy_version_table(batches),
                version,
            ));
        }
    }
    match legacy.worker {
        None => statements.extend(worker_schema::table_ddl(batches)),
        Some(worker_schema::LEGACY_VERSION_WITHOUT_DISPATCH_ORDER) => {
            statements.extend(worker_schema::dispatch_order_upgrade(batches));
        }
        Some(worker_schema::LEGACY_VERSION) => {}
        Some(version) => {
            return Err(unknown(
                worker_schema::legacy_version_table(batches),
                version,
            ));
        }
    }
    statements.push(retire(tables));
    Ok(statements)
}

/// The statement dropping the version tables of builds before migrations,
/// which such a build recreates when it starts against migrated tables.
pub(crate) fn retire(tables: &SchemaTables) -> String {
    format!(
        "DROP TABLE IF EXISTS {}, {}, {}",
        file_schema::legacy_version_table(&tables.files),
        batch_schema::legacy_version_table(&tables.batches),
        worker_schema::legacy_version_table(&tables.batches)
    )
}

#[cfg(test)]
mod tests {
    use crate::{
        batches::schema::batches_table,
        files::schema::files_table,
        migrations::{
            LegacySchema, MigrationError, SchemaTables,
            adopt::{Group, group, upgrade},
        },
    };

    fn tables() -> SchemaTables {
        SchemaTables {
            files: files_table("f").unwrap(),
            batches: batches_table("b").unwrap(),
        }
    }

    #[test]
    fn groups_are_whole_or_absent() {
        assert_eq!(group(&[true, true, true]), Group::Present);
        assert_eq!(group(&[false, false]), Group::Absent);
        assert_eq!(group(&[true, false, true]), Group::Partial);
        assert_eq!(group(&[false, true]), Group::Partial);
    }

    #[test]
    fn each_legacy_version_gets_its_upgrades() {
        let current = LegacySchema {
            files: Some(2),
            batches: Some(3),
            worker: Some(2),
        };
        assert_eq!(
            upgrade(&tables(), &current).unwrap(),
            ["DROP TABLE IF EXISTS f_schema_version, b_schema_version, b_wrk_version"]
        );
        let oldest = LegacySchema {
            files: Some(1),
            batches: Some(1),
            worker: Some(1),
        };
        let statements = upgrade(&tables(), &oldest).unwrap();
        assert_eq!(statements.len(), 9, "{statements:#?}");
        assert!(statements[0].starts_with("CREATE TABLE f_usage"));
        assert!(statements[2].starts_with("INSERT INTO f_usage"));
        assert!(statements[3].contains("ADD COLUMN traceparent"));
        assert!(statements[5].contains("ADD COLUMN takeovers"));
        assert!(statements[6].contains("ADD COLUMN prefix_hash"));
        let absent = LegacySchema {
            files: None,
            batches: Some(2),
            worker: None,
        };
        let statements = upgrade(&tables(), &absent).unwrap();
        assert!(statements[0].starts_with("CREATE TABLE f ("));
        assert!(
            statements
                .iter()
                .any(|s| s.starts_with("CREATE TABLE b_req ("))
        );
        assert!(
            statements
                .iter()
                .any(|s| s.contains("ADD COLUMN takeovers"))
        );
        for (legacy, table) in [
            (
                LegacySchema {
                    files: Some(3),
                    ..current
                },
                "f_schema_version",
            ),
            (
                LegacySchema {
                    batches: Some(0),
                    ..current
                },
                "b_schema_version",
            ),
            (
                LegacySchema {
                    worker: Some(9),
                    ..current
                },
                "b_wrk_version",
            ),
        ] {
            let error = upgrade(&tables(), &legacy).unwrap_err();
            assert!(
                matches!(&error, MigrationError::LegacyVersion { table: got, .. } if got == table),
                "{error:?}"
            );
        }
    }
}
