//! IronOraClaw: Oracle AI Database boot settings for the local runtime.
//!
//! Boot-layer resolution only: which database the operator selected and how
//! to reach it. Composition maps the result onto the filesystem substrate's
//! connection type, the same way it maps `[storage].url` for PostgreSQL.

use crate::{RebornConfigFile, StorageBackend};

/// Easy Connect pieces used when `IRONORACLAW_ORACLE_DSN` is unset.
const DEFAULT_HOST: &str = "localhost";
const DEFAULT_PORT: &str = "1521";
const DEFAULT_SERVICE: &str = "FREEPDB1";
const DEFAULT_USER: &str = "ironoraclaw";
const DEFAULT_POOL_MAX: u32 = 8;

/// Resolved Oracle AI Database connection settings.
#[derive(Clone, PartialEq, Eq)]
pub struct OracleStorageSettings {
    /// Easy Connect string, TNS alias, or Autonomous Database DSN.
    pub connect_string: String,
    pub username: String,
    pub password: String,
    pub max_connections: u32,
}

impl std::fmt::Debug for OracleStorageSettings {
    /// Never renders the password.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OracleStorageSettings")
            .field("connect_string", &self.connect_string)
            .field("username", &self.username)
            .field("max_connections", &self.max_connections)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum OracleStorageConfigError {
    #[error("DATABASE_BACKEND must be `oracle` or `libsql` for the local runtime; got `{0}`")]
    UnknownBackend(String),
    #[error("Oracle AI Database storage requires IRONORACLAW_ORACLE_PASSWORD")]
    MissingPassword,
    #[error("IRONORACLAW_ORACLE_POOL_MAX must be a positive integer; got `{0}`")]
    InvalidPoolMax(String),
}

/// Decide whether the local runtime stores its durable data in Oracle AI
/// Database, and resolve the connection when it does.
///
/// Selection: `DATABASE_BACKEND=oracle|oracledb` selects Oracle and
/// `DATABASE_BACKEND=libsql` keeps the embedded database; when it is unset,
/// `[storage] backend = "oracle"`, `IRONORACLAW_ORACLE_DSN` or
/// `IRONORACLAW_ORACLE_HOST` select Oracle.
///
/// Connection: `IRONORACLAW_ORACLE_DSN` wins; otherwise `_HOST` (`localhost`),
/// `_PORT` (`1521`) and `_SERVICE` (`FREEPDB1`) form an Easy Connect string.
/// `IRONORACLAW_ORACLE_USER` defaults to `ironoraclaw`;
/// `IRONORACLAW_ORACLE_PASSWORD` is required (no default is ever assumed);
/// `IRONORACLAW_ORACLE_POOL_MAX` defaults to 8.
///
/// `env` looks up one variable; blank values count as unset.
pub fn resolve_oracle_storage(
    config_file: Option<&RebornConfigFile>,
    env: impl Fn(&str) -> Option<String>,
) -> Result<Option<OracleStorageSettings>, OracleStorageConfigError> {
    let var = |name: &str| {
        env(name)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    };
    let config_selects_oracle = config_file
        .and_then(|file| file.storage.as_ref())
        .and_then(|storage| storage.backend.as_ref())
        .is_some_and(|backend| *backend == StorageBackend::Oracle);
    let dsn = var("IRONORACLAW_ORACLE_DSN");
    let host = var("IRONORACLAW_ORACLE_HOST");
    let selected = match var("DATABASE_BACKEND") {
        Some(backend) if matches!(backend.to_ascii_lowercase().as_str(), "oracle" | "oracledb") => {
            true
        }
        Some(backend) if backend.eq_ignore_ascii_case("libsql") => false,
        Some(other) => return Err(OracleStorageConfigError::UnknownBackend(other)),
        None => config_selects_oracle || dsn.is_some() || host.is_some(),
    };
    if !selected {
        return Ok(None);
    }
    let connect_string = dsn.unwrap_or_else(|| {
        format!(
            "{}:{}/{}",
            host.unwrap_or_else(|| DEFAULT_HOST.to_string()),
            var("IRONORACLAW_ORACLE_PORT").unwrap_or_else(|| DEFAULT_PORT.to_string()),
            var("IRONORACLAW_ORACLE_SERVICE").unwrap_or_else(|| DEFAULT_SERVICE.to_string()),
        )
    });
    let password =
        var("IRONORACLAW_ORACLE_PASSWORD").ok_or(OracleStorageConfigError::MissingPassword)?;
    let max_connections = match var("IRONORACLAW_ORACLE_POOL_MAX") {
        Some(raw) => match raw.parse::<u32>() {
            Ok(value) if value > 0 => value,
            _ => return Err(OracleStorageConfigError::InvalidPoolMax(raw)),
        },
        None => DEFAULT_POOL_MAX,
    };
    Ok(Some(OracleStorageSettings {
        connect_string,
        username: var("IRONORACLAW_ORACLE_USER").unwrap_or_else(|| DEFAULT_USER.to_string()),
        password,
        max_connections,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolve(
        config: Option<&RebornConfigFile>,
        vars: &[(&str, &str)],
    ) -> Result<Option<OracleStorageSettings>, OracleStorageConfigError> {
        resolve_oracle_storage(config, |name| {
            vars.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        })
    }

    #[test]
    fn nothing_selected_keeps_the_embedded_database() {
        assert_eq!(resolve(None, &[]), Ok(None));
        assert_eq!(
            resolve(None, &[("IRONORACLAW_ORACLE_PASSWORD", "pw")]),
            Ok(None)
        );
    }

    #[test]
    fn database_backend_oracle_uses_free_container_defaults() {
        let settings = resolve(
            None,
            &[
                ("DATABASE_BACKEND", "OracleDB"),
                ("IRONORACLAW_ORACLE_PASSWORD", " pw "),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(settings.connect_string, "localhost:1521/FREEPDB1");
        assert_eq!(settings.username, "ironoraclaw");
        assert_eq!(settings.password, "pw");
        assert_eq!(settings.max_connections, 8);
        assert!(!format!("{settings:?}").contains("pw"));
    }

    #[test]
    fn dsn_selects_oracle_and_wins_over_host_parts() {
        let settings = resolve(
            None,
            &[
                ("IRONORACLAW_ORACLE_DSN", "mydb_high"),
                ("IRONORACLAW_ORACLE_HOST", "ignored"),
                ("IRONORACLAW_ORACLE_USER", "agent"),
                ("IRONORACLAW_ORACLE_PASSWORD", "pw"),
                ("IRONORACLAW_ORACLE_POOL_MAX", "16"),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(settings.connect_string, "mydb_high");
        assert_eq!(settings.username, "agent");
        assert_eq!(settings.max_connections, 16);
    }

    #[test]
    fn host_parts_build_an_easy_connect_string() {
        let settings = resolve(
            None,
            &[
                ("IRONORACLAW_ORACLE_HOST", "db.internal"),
                ("IRONORACLAW_ORACLE_PORT", "1522"),
                ("IRONORACLAW_ORACLE_SERVICE", "ORCLPDB"),
                ("IRONORACLAW_ORACLE_PASSWORD", "pw"),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(settings.connect_string, "db.internal:1522/ORCLPDB");
    }

    #[test]
    fn config_file_storage_backend_selects_oracle() {
        let config = RebornConfigFile::parse_text(
            "[storage]\nbackend = \"oracle\"\n",
            std::path::Path::new("config.toml"),
        )
        .unwrap();
        let settings = resolve(Some(&config), &[("IRONORACLAW_ORACLE_PASSWORD", "pw")]);
        assert!(matches!(settings, Ok(Some(_))));
        // An explicit libsql choice overrides the config file and the env hints.
        assert_eq!(
            resolve(
                Some(&config),
                &[
                    ("DATABASE_BACKEND", "libsql"),
                    ("IRONORACLAW_ORACLE_HOST", "db"),
                ]
            ),
            Ok(None)
        );
    }

    #[test]
    fn invalid_selection_and_settings_fail_closed() {
        assert_eq!(
            resolve(None, &[("DATABASE_BACKEND", "postgres")]),
            Err(OracleStorageConfigError::UnknownBackend("postgres".into()))
        );
        assert_eq!(
            resolve(None, &[("DATABASE_BACKEND", "oracle")]),
            Err(OracleStorageConfigError::MissingPassword)
        );
        for bad in ["0", "-1", "many"] {
            assert_eq!(
                resolve(
                    None,
                    &[
                        ("DATABASE_BACKEND", "oracle"),
                        ("IRONORACLAW_ORACLE_PASSWORD", "pw"),
                        ("IRONORACLAW_ORACLE_POOL_MAX", bad),
                    ]
                ),
                Err(OracleStorageConfigError::InvalidPoolMax(bad.into()))
            );
        }
    }
}
