//! Snowflake source metadata for one table and the table metadata derived
//! from it.

use connector_sdk::{
    Column, ColumnType, Constraint, ConstraintKind, Reported, TableKind, TableMetadata,
    TableReference, UniqueKind,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::type_mapping::map_column;

/// The `TABLE_TYPE` of ordinary, transient, dynamic, Iceberg, and hybrid
/// tables.
pub(crate) const BASE_TABLE: &str = "BASE TABLE";

/// What Snowflake's `INFORMATION_SCHEMA` and its `SHOW ... KEYS` commands show
/// about one table to the session's role.
///
/// It is the source metadata document. `INFORMATION_SCHEMA` shows a table to
/// a role with any privilege on it, and every column of a table it shows, so
/// the document holds every column. It leaves out what changes without a
/// change of the table's definition, such as owners, sizes, row counts, and
/// creation and alteration times.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnowflakeTable {
    /// `TABLE_CATALOG`, the database.
    pub database: String,
    /// `TABLE_SCHEMA`.
    pub schema: String,
    pub name: String,
    /// `TABLE_TYPE`, such as `BASE TABLE`, `EXTERNAL TABLE`, `EVENT TABLE`,
    /// `VIEW`, or `MATERIALIZED VIEW`.
    pub table_type: String,
    /// `IS_TRANSIENT`: the table keeps no Fail-safe history.
    pub transient: bool,
    /// `IS_DYNAMIC`: a dynamic table, which Snowflake refreshes from its query.
    pub dynamic: bool,
    /// `IS_ICEBERG`: an Apache Iceberg table.
    pub iceberg: bool,
    /// `IS_HYBRID`: a hybrid table, which enforces its keys.
    pub hybrid: bool,
    /// `COMMENT`.
    pub comment: Option<String>,
    /// Columns in `ORDINAL_POSITION` order.
    pub columns: Vec<SnowflakeColumn>,
    /// The primary key, from `SHOW PRIMARY KEYS`.
    pub primary_key: Option<SnowflakeKey>,
    /// Unique keys in name order, from `SHOW UNIQUE KEYS`.
    pub unique_keys: Vec<SnowflakeKey>,
    /// Foreign keys in name order, from `SHOW IMPORTED KEYS`.
    pub foreign_keys: Vec<SnowflakeForeignKey>,
}

/// One column, from `INFORMATION_SCHEMA.COLUMNS`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnowflakeColumn {
    pub name: String,
    /// `ORDINAL_POSITION`, from 1.
    pub ordinal_position: u32,
    /// `IS_NULLABLE`.
    pub nullable: bool,
    /// `DATA_TYPE`, with aliases resolved, such as `NUMBER` for `INT` or
    /// `TEXT` for `VARCHAR`.
    pub data_type: String,
    /// `NUMERIC_PRECISION`, for `NUMBER` and `FLOAT`.
    pub numeric_precision: Option<i64>,
    /// `NUMERIC_SCALE`, for `NUMBER`.
    pub numeric_scale: Option<i64>,
    /// `DATETIME_PRECISION`, the fractional second digits of `TIME` and the
    /// timestamp types.
    pub datetime_precision: Option<i64>,
    /// `CHARACTER_MAXIMUM_LENGTH`, the length in characters of `TEXT`.
    pub character_maximum_length: Option<i64>,
    /// `CHARACTER_OCTET_LENGTH`, the length in bytes of `TEXT` and `BINARY`.
    pub character_octet_length: Option<i64>,
    /// `COLLATION_NAME`, the collation specification of a `TEXT` column that
    /// declares one, such as `en-ci`.
    pub collation_name: Option<String>,
    /// `COMMENT`.
    pub comment: Option<String>,
}

/// A primary or unique key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnowflakeKey {
    pub name: String,
    /// The key's columns in key order.
    pub columns: Vec<String>,
    /// `rely`: whether the key is declared `RELY` for query optimization.
    pub rely: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnowflakeForeignKey {
    pub name: String,
    /// The key's columns in key order.
    pub columns: Vec<String>,
    /// The referenced table and columns; `None` when `SHOW IMPORTED KEYS`
    /// does not name them all.
    pub referenced: Option<SnowflakeReferencedTable>,
    /// `rely`: whether the key is declared `RELY` for query optimization.
    pub rely: bool,
}

/// The table and columns a foreign key references.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SnowflakeReferencedTable {
    pub database: String,
    pub schema: String,
    pub table: String,
    /// The referenced columns, paired with the key's columns by position.
    pub columns: Vec<String>,
}

/// The table kind of a `TABLE_TYPE` and its `IS_DYNAMIC` flag.
///
/// An event table is the kind of table it is. A dynamic table is its own
/// kind, since Snowflake maintains its rows from its query. A kind Snowflake
/// adds later is another kind in its own term.
pub(crate) fn table_kind(table_type: &str, dynamic: bool) -> TableKind {
    match table_type {
        BASE_TABLE if dynamic => TableKind::Other("DYNAMIC TABLE".to_owned()),
        BASE_TABLE | "EVENT TABLE" => TableKind::Table,
        "EXTERNAL TABLE" => TableKind::External,
        "VIEW" => TableKind::View,
        other => TableKind::Other(other.to_owned()),
    }
}

impl SnowflakeColumn {
    /// The Data Source type as table metadata states it: `DATA_TYPE` with
    /// the parameters `INFORMATION_SCHEMA` gives for it and the collation,
    /// such as `NUMBER(38,0)`, `TIMESTAMP_NTZ(9)`, or
    /// `TEXT(10) COLLATE 'en-ci'`.
    pub(crate) fn data_source_type(&self) -> String {
        let parameters = match self.data_type.as_str() {
            "NUMBER" => self
                .numeric_precision
                .zip(self.numeric_scale)
                .map(|(precision, scale)| format!("({precision},{scale})")),
            "TEXT" => self
                .character_maximum_length
                .map(|length| format!("({length})")),
            // Snowflake measures `BINARY` in bytes and leaves its
            // `CHARACTER_MAXIMUM_LENGTH` NULL.
            "BINARY" => self
                .character_maximum_length
                .or(self.character_octet_length)
                .map(|length| format!("({length})")),
            "TIME" | "TIMESTAMP_NTZ" | "TIMESTAMP_LTZ" | "TIMESTAMP_TZ" => self
                .datetime_precision
                .map(|precision| format!("({precision})")),
            _ => None,
        };
        let collation = self
            .collation_name
            .as_ref()
            .map(|collation| format!(" COLLATE '{}'", collation.replace('\'', "''")));
        format!(
            "{}{}{}",
            self.data_type,
            parameters.unwrap_or_default(),
            collation.unwrap_or_default()
        )
    }

    /// The column as table metadata states it. Snowflake offers no column
    /// identifiers through `INFORMATION_SCHEMA`.
    fn to_column(&self) -> Column {
        let data_source_type = self.data_source_type();
        let ty = match map_column(self) {
            Ok(analytics_type) => ColumnType::Mapped {
                data_source_type,
                analytics_type,
            },
            Err(reason) => ColumnType::Unsupported {
                data_source_type,
                reason,
            },
        };
        Column {
            name: self.name.clone(),
            ordinal: self.ordinal_position,
            nullable: self.nullable,
            source_id: Reported::NotOffered,
            ty,
        }
    }
}

impl SnowflakeTable {
    pub(crate) fn reference(&self) -> TableReference {
        TableReference::new(vec![
            self.database.clone(),
            self.schema.clone(),
            self.name.clone(),
        ])
        .expect("Snowflake names are never empty")
    }

    /// The table's keys. Hybrid tables enforce them; other tables only
    /// declare them. A foreign key whose referenced table is not named
    /// leaves the constraints missing.
    fn table_constraints(&self) -> Reported<Vec<Constraint>> {
        let enforced = self.hybrid;
        let primary_key = self.primary_key.iter().map(|key| {
            Some(Constraint {
                name: key.name.clone(),
                enforced,
                kind: ConstraintKind::PrimaryKey {
                    columns: key.columns.clone(),
                },
            })
        });
        let unique_keys = self.unique_keys.iter().map(|key| {
            Some(Constraint {
                name: key.name.clone(),
                enforced,
                kind: ConstraintKind::Unique {
                    columns: key.columns.clone(),
                    kind: UniqueKind::Constraint,
                    condition: None,
                },
            })
        });
        let foreign_keys = self.foreign_keys.iter().map(|key| {
            let referenced = key.referenced.as_ref()?;
            Some(Constraint {
                name: key.name.clone(),
                enforced,
                kind: ConstraintKind::ForeignKey {
                    columns: key.columns.clone(),
                    referenced_table: TableReference::new(vec![
                        referenced.database.clone(),
                        referenced.schema.clone(),
                        referenced.table.clone(),
                    ])
                    .ok()?,
                    referenced_columns: referenced.columns.clone(),
                },
            })
        });
        match primary_key
            .chain(unique_keys)
            .chain(foreign_keys)
            .collect::<Option<Vec<_>>>()
        {
            Some(constraints) => Reported::Value(constraints),
            None => Reported::Missing {
                reason: "a foreign key references a table the role cannot see".to_owned(),
            },
        }
    }

    /// Derives the table's table metadata.
    pub(crate) fn to_table_metadata(&self) -> TableMetadata {
        TableMetadata::new(
            self.reference(),
            table_kind(&self.table_type, self.dynamic),
            Reported::NotOffered,
            self.columns
                .iter()
                .map(SnowflakeColumn::to_column)
                .collect(),
            false,
            self.table_constraints(),
        )
    }
}

#[cfg(test)]
mod tests {
    use analytics_types::{AnalyticsType, DecimalType};
    use connector_sdk::UnsupportedReason;

    use super::*;

    fn column(name: &str, ordinal_position: u32, data_type: &str) -> SnowflakeColumn {
        SnowflakeColumn {
            name: name.to_owned(),
            ordinal_position,
            nullable: ordinal_position != 1,
            data_type: data_type.to_owned(),
            numeric_precision: None,
            numeric_scale: None,
            datetime_precision: None,
            character_maximum_length: None,
            character_octet_length: None,
            collation_name: None,
            comment: None,
        }
    }

    fn orders() -> SnowflakeTable {
        SnowflakeTable {
            database: "SALES".to_owned(),
            schema: "PUBLIC".to_owned(),
            name: "ORDERS".to_owned(),
            table_type: BASE_TABLE.to_owned(),
            transient: false,
            dynamic: false,
            iceberg: false,
            hybrid: false,
            comment: Some("All orders".to_owned()),
            columns: vec![
                SnowflakeColumn {
                    numeric_precision: Some(38),
                    numeric_scale: Some(0),
                    ..column("ID", 1, "NUMBER")
                },
                column("PAYLOAD", 2, "VARIANT"),
                SnowflakeColumn {
                    character_maximum_length: Some(20),
                    collation_name: Some("en-ci".to_owned()),
                    ..column("code", 3, "TEXT")
                },
                SnowflakeColumn {
                    datetime_precision: Some(9),
                    ..column("PLACED_AT", 4, "TIMESTAMP_TZ")
                },
            ],
            primary_key: Some(SnowflakeKey {
                name: "ORDERS_PK".to_owned(),
                columns: vec!["ID".to_owned()],
                rely: false,
            }),
            unique_keys: vec![SnowflakeKey {
                name: "ORDERS_CODE_UK".to_owned(),
                columns: vec!["code".to_owned()],
                rely: true,
            }],
            foreign_keys: vec![SnowflakeForeignKey {
                name: "ORDERS_CUSTOMER_FK".to_owned(),
                columns: vec!["ID".to_owned()],
                referenced: Some(SnowflakeReferencedTable {
                    database: "SALES".to_owned(),
                    schema: "CRM".to_owned(),
                    table: "CUSTOMERS".to_owned(),
                    columns: vec!["ID".to_owned()],
                }),
                rely: false,
            }],
        }
    }

    #[test]
    fn columns_keep_their_positions_and_unmapped_types_are_kept() {
        let metadata = orders().to_table_metadata();
        assert_eq!(
            metadata.table().names(),
            ["SALES", "PUBLIC", "ORDERS"].map(str::to_owned)
        );
        assert_eq!(metadata.kind(), &TableKind::Table);
        assert_eq!(metadata.source_id(), &Reported::NotOffered);
        assert!(!metadata.columns_may_be_hidden());
        let columns = metadata.columns();
        assert_eq!(
            columns
                .iter()
                .map(|column| (column.name.as_str(), column.ordinal, column.nullable))
                .collect::<Vec<_>>(),
            [
                ("ID", 1, false),
                ("PAYLOAD", 2, true),
                ("code", 3, true),
                ("PLACED_AT", 4, true)
            ]
        );
        assert_eq!(
            columns[0].ty,
            ColumnType::Mapped {
                data_source_type: "NUMBER(38,0)".to_owned(),
                analytics_type: AnalyticsType::Decimal(DecimalType::new(38, 0).unwrap()),
            }
        );
        assert_eq!(
            columns[1].ty,
            ColumnType::Unsupported {
                data_source_type: "VARIANT".to_owned(),
                reason: UnsupportedReason::NotMapped,
            }
        );
        assert_eq!(
            columns[2].ty,
            ColumnType::Mapped {
                data_source_type: "TEXT(20) COLLATE 'en-ci'".to_owned(),
                analytics_type: AnalyticsType::Text,
            }
        );
        assert_eq!(
            columns[3].ty,
            ColumnType::Mapped {
                data_source_type: "TIMESTAMP_TZ(9)".to_owned(),
                analytics_type: AnalyticsType::TimestampTz,
            }
        );
        assert!(metadata.is_complete());
    }

    #[test]
    fn keys_are_declared_on_standard_tables_and_enforced_on_hybrid_tables() {
        for hybrid in [false, true] {
            let table = SnowflakeTable { hybrid, ..orders() };
            let Reported::Value(constraints) = table.to_table_metadata().constraints().clone()
            else {
                panic!("the constraints are read");
            };
            assert_eq!(
                constraints,
                vec![
                    Constraint {
                        name: "ORDERS_PK".to_owned(),
                        enforced: hybrid,
                        kind: ConstraintKind::PrimaryKey {
                            columns: vec!["ID".to_owned()],
                        },
                    },
                    Constraint {
                        name: "ORDERS_CODE_UK".to_owned(),
                        enforced: hybrid,
                        kind: ConstraintKind::Unique {
                            columns: vec!["code".to_owned()],
                            kind: UniqueKind::Constraint,
                            condition: None,
                        },
                    },
                    Constraint {
                        name: "ORDERS_CUSTOMER_FK".to_owned(),
                        enforced: hybrid,
                        kind: ConstraintKind::ForeignKey {
                            columns: vec!["ID".to_owned()],
                            referenced_table: TableReference::new(
                                ["SALES", "CRM", "CUSTOMERS"].map(str::to_owned).to_vec()
                            )
                            .unwrap(),
                            referenced_columns: vec!["ID".to_owned()],
                        },
                    },
                ]
            );
        }
    }

    #[test]
    fn a_foreign_key_to_an_unnamed_table_leaves_the_constraints_missing() {
        let mut table = orders();
        table.foreign_keys[0].referenced = None;
        let metadata = table.to_table_metadata();
        assert!(matches!(metadata.constraints(), Reported::Missing { .. }));
        assert!(!metadata.is_complete());
    }

    #[test]
    fn table_types_map_to_kinds() {
        for (table_type, dynamic, kind) in [
            ("BASE TABLE", false, TableKind::Table),
            (
                "BASE TABLE",
                true,
                TableKind::Other("DYNAMIC TABLE".to_owned()),
            ),
            ("EVENT TABLE", false, TableKind::Table),
            ("EXTERNAL TABLE", false, TableKind::External),
            ("VIEW", false, TableKind::View),
            (
                "MATERIALIZED VIEW",
                false,
                TableKind::Other("MATERIALIZED VIEW".to_owned()),
            ),
        ] {
            assert_eq!(table_kind(table_type, dynamic), kind, "{table_type}");
        }
    }

    #[test]
    fn data_source_types_state_their_parameters() {
        for (column, expected) in [
            (column("F", 1, "FLOAT"), "FLOAT"),
            (
                SnowflakeColumn {
                    character_octet_length: Some(8_388_608),
                    ..column("B", 1, "BINARY")
                },
                "BINARY(8388608)",
            ),
            (
                SnowflakeColumn {
                    character_maximum_length: Some(16),
                    character_octet_length: Some(8_388_608),
                    ..column("B", 1, "BINARY")
                },
                "BINARY(16)",
            ),
            (column("B", 1, "BINARY"), "BINARY"),
            (
                SnowflakeColumn {
                    character_maximum_length: Some(10),
                    character_octet_length: Some(40),
                    ..column("V", 1, "TEXT")
                },
                "TEXT(10)",
            ),
            (
                SnowflakeColumn {
                    datetime_precision: Some(0),
                    ..column("T", 1, "TIME")
                },
                "TIME(0)",
            ),
            (
                SnowflakeColumn {
                    collation_name: Some("it's".to_owned()),
                    ..column("S", 1, "TEXT")
                },
                "TEXT COLLATE 'it''s'",
            ),
        ] {
            assert_eq!(column.data_source_type(), expected);
        }
    }
}
