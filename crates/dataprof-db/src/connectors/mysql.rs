//! MySQL/MariaDB database connector

#[cfg(not(feature = "mysql"))]
use super::common::feature_not_enabled_error;
#[cfg(feature = "mysql")]
use super::common::{end_read_only_transaction, not_connected_error, read_only_transaction};
use crate::connection::ConnectionInfo;
#[cfg(feature = "mysql")]
use crate::security::{validate_base_query, validate_sql_identifier};
use crate::{DataProfilerError, DatabaseConfig, DatabaseConnector, QueryColumns};
#[cfg(feature = "mysql")]
use crate::{process_rows_to_columns, streaming_profile_loop};
use async_trait::async_trait;

#[cfg(feature = "mysql")]
use {sqlx::mysql::MySqlPool, sqlx::mysql::MySqlPoolOptions};

/// MySQL/MariaDB connector
pub struct MySqlConnector {
    #[allow(dead_code)]
    config: DatabaseConfig,
    #[allow(dead_code)]
    connection_info: ConnectionInfo,
    #[cfg(feature = "mysql")]
    pool: Option<MySqlPool>,
    #[cfg(not(feature = "mysql"))]
    #[allow(dead_code)]
    pool: Option<()>,
}

impl MySqlConnector {
    /// Create a new MySQL connector
    pub fn new(config: DatabaseConfig) -> Result<Self, DataProfilerError> {
        let connection_info = ConnectionInfo::parse(&config.connection_string)?;

        if connection_info.database_type() != "mysql" {
            return Err(DataProfilerError::DatabaseConfigError {
                message: format!(
                    "Invalid connection string for MySQL: expected a mysql:// URL, got a {} URL",
                    connection_info.database_type()
                ),
            });
        }

        Ok(Self {
            config,
            connection_info,
            pool: None,
        })
    }
}

#[async_trait]
impl DatabaseConnector for MySqlConnector {
    async fn connect(&mut self) -> Result<(), DataProfilerError> {
        #[cfg(feature = "mysql")]
        {
            // The URL as configured, query included: its TLS settings
            // (`sslmode`, `ssl-mode`, the certificate paths) are read by
            // sqlx, and a rebuilt URL without them connects unverified.
            let connection_string = &self.config.connection_string;

            let pool = MySqlPoolOptions::new()
                .max_connections(self.config.max_connections.unwrap_or(10))
                .acquire_timeout(
                    self.config
                        .connection_timeout
                        .unwrap_or(std::time::Duration::from_secs(30)),
                )
                .connect(connection_string)
                .await
                .map_err(|e| {
                    DataProfilerError::database_connection(&format!(
                        "Failed to connect to MySQL: {}",
                        e
                    ))
                })?;

            self.pool = Some(pool);
            Ok(())
        }

        #[cfg(not(feature = "mysql"))]
        {
            Err(DataProfilerError::database_feature_disabled(
                "MySQL", "mysql",
            ))
        }
    }

    async fn disconnect(&mut self) -> Result<(), DataProfilerError> {
        #[cfg(feature = "mysql")]
        {
            if let Some(pool) = &self.pool {
                pool.close().await;
                self.pool = None;
            }
        }
        Ok(())
    }

    #[allow(unused_variables)]
    async fn profile_query(&mut self, query: &str) -> Result<QueryColumns, DataProfilerError> {
        #[cfg(feature = "mysql")]
        {
            // The batch path runs the same check as the streaming one, so a
            // statement the database would not refuse, such as MySQL's
            // INTO OUTFILE, is refused here too.
            let query = validate_base_query(query)?;
            let pool = self.pool.as_ref().ok_or_else(not_connected_error)?;
            let mut transaction =
                read_only_transaction(pool, "START TRANSACTION READ ONLY").await?;

            let rows = sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
                .fetch_all(&mut *transaction)
                .await
                .map_err(|e| {
                    DataProfilerError::database_query(&format!("Query execution failed: {}", e))
                })?;
            end_read_only_transaction(transaction).await?;

            // `u64` first: MySQL is the only backend with an unsigned 64-bit
            // integer, and without an arm a BIGINT UNSIGNED falls past every
            // signed arm into `bool` and renders as "true" (#365). DECIMAL
            // follows for the same reason PostgreSQL needs it.
            // MySQL TIME is a signed interval, decoded natively as MySqlTime.
            process_rows_to_columns!(
                rows,
                [
                    u64,
                    ::sqlx::types::BigDecimal,
                    ::sqlx::mysql::types::MySqlTime
                ]
            )
        }

        #[cfg(not(feature = "mysql"))]
        Err(feature_not_enabled_error("MySQL", "mysql"))
    }

    #[allow(unused_variables)]
    async fn profile_query_streaming(
        &mut self,
        query: &str,
        batch_size: usize,
    ) -> Result<QueryColumns, DataProfilerError> {
        #[cfg(feature = "mysql")]
        {
            let pool = self.pool.as_ref().ok_or_else(not_connected_error)?;
            let mut transaction =
                read_only_transaction(pool, "START TRANSACTION READ ONLY").await?;

            let columns: Result<QueryColumns, DataProfilerError> = streaming_profile_loop!(
                &mut *transaction,
                query,
                batch_size,
                "MySQL",
                [
                    u64,
                    ::sqlx::types::BigDecimal,
                    ::sqlx::mysql::types::MySqlTime
                ]
            );
            let columns = columns?;
            end_read_only_transaction(transaction).await?;
            Ok(columns)
        }

        #[cfg(not(feature = "mysql"))]
        Err(feature_not_enabled_error("MySQL", "mysql"))
    }

    #[allow(unused_variables)]
    async fn get_table_schema(
        &mut self,
        table_name: &str,
    ) -> Result<Vec<String>, DataProfilerError> {
        #[cfg(feature = "mysql")]
        {
            use sqlx::Row;

            let pool = self.pool.as_ref().ok_or_else(not_connected_error)?;

            let query = r#"
                SELECT COLUMN_NAME
                FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_NAME = ?
                ORDER BY ORDINAL_POSITION
            "#;

            let rows = sqlx::query(query)
                .bind(table_name)
                .fetch_all(pool)
                .await
                .map_err(|e| {
                    DataProfilerError::database_query(&format!("Failed to get table schema: {}", e))
                })?;

            let mut columns = Vec::new();
            for row in rows {
                let column_name: String = row.try_get(0).map_err(|e| {
                    DataProfilerError::database_query(&format!("Failed to read column name: {}", e))
                })?;
                columns.push(column_name);
            }

            Ok(columns)
        }

        #[cfg(not(feature = "mysql"))]
        Err(feature_not_enabled_error("MySQL", "mysql"))
    }

    #[allow(unused_variables)]
    async fn count_table_rows(&mut self, table_name: &str) -> Result<u64, DataProfilerError> {
        #[cfg(feature = "mysql")]
        {
            let pool = self.pool.as_ref().ok_or_else(not_connected_error)?;

            validate_sql_identifier(table_name)?;
            let query = format!("SELECT COUNT(*) FROM {}", table_name);
            let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
                .fetch_one(pool)
                .await
                .map_err(|e| {
                    DataProfilerError::database_query(&format!("Failed to count rows: {}", e))
                })?;

            Ok(count as u64)
        }

        #[cfg(not(feature = "mysql"))]
        Err(feature_not_enabled_error("MySQL", "mysql"))
    }

    async fn test_connection(&mut self) -> Result<bool, DataProfilerError> {
        #[cfg(feature = "mysql")]
        {
            let pool = self.pool.as_ref().ok_or_else(not_connected_error)?;

            let result: i32 = sqlx::query_scalar("SELECT 1")
                .fetch_one(pool)
                .await
                .map_err(|e| {
                    DataProfilerError::database_query(&format!("Connection test failed: {}", e))
                })?;

            Ok(result == 1)
        }

        #[cfg(not(feature = "mysql"))]
        Err(feature_not_enabled_error("MySQL", "mysql"))
    }
}

/// MySQL `JSON` through serde_json. MySQL has no array type.
///
/// Matched by the column's type name: sqlx would also decode text and blob
/// columns as JSON, and those already took an earlier arm or stay unsupported.
#[cfg(feature = "mysql")]
impl crate::DecodeStructured for sqlx::mysql::MySqlRow {
    fn decode_structured(&self, index: usize) -> Option<crate::StructuredValue> {
        let (text, tag) = self.decode_structured_cell(index)?;
        Some(crate::StructuredValue {
            // decode-audit: no-data — public adapter: JSON `null` renders empty.
            text: text.unwrap_or_default(),
            container: tag.is_container(),
        })
    }

    fn decode_structured_cell(
        &self,
        index: usize,
    ) -> Option<(Option<String>, dataprof_core::ingested::CellTag)> {
        use sqlx::{Column, Row, TypeInfo};

        if self.column(index).type_info().name() != "JSON" {
            return None;
        }
        // MySQL validates a JSON value on write, keeps every number within
        // `f64` range (a DECIMAL has at most 65 digits) and caps nesting at
        // 100, all inside what serde_json reads. Should a value still fail,
        // keep its text.
        //
        // A DECIMAL cast to a JSON value keeps every digit, which serde_json
        // rounds to the nearest f64: such a value is read from its text too,
        // so distinct values stay distinct (#1165). A DECIMAL inside a
        // container, as JSON_OBJECT puts it, stays the f64, as in a JSON file.
        // Both calls fail only on NULL, which the `Option<String>` arm took
        // first.
        let text = || {
            let raw = self.try_get_raw(index).expect("a decoded column index");
            <&str as sqlx::Decode<sqlx::MySql>>::decode(raw).expect("a non-null JSON value is text")
        };
        Some(match self.try_get::<sqlx::types::JsonValue, _>(index) {
            Ok(value)
                if !(value.as_number().is_some_and(serde_json::Number::is_f64)
                    && dataprof_json::record::is_lossy_float_scalar(text().as_bytes())) =>
            {
                super::common::json_structured_cell(&value)
            }
            _ => super::common::raw_json_structured_cell(text()),
        })
    }
}
