use std::{collections::HashMap, sync::Arc};

use arrow::{
    array::{Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray, new_null_array},
    datatypes::{DataType, FieldRef, Fields, SchemaRef},
    record_batch::{RecordBatch, RecordBatchOptions},
};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::error::{CommonError, Result};

/// Why a batch cannot take the table's schema.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchemaTransitionError {
    /// The batch carries a column the table schema does not have — the table
    /// was loaded before the column was added, or the column was never added.
    #[error("column '{column}' is not in the table schema")]
    ColumnNotInTable {
        /// Name of the column.
        column: String,
    },
    /// The table requires a column the batch does not carry; NULL cannot fill it.
    #[error("required column '{column}' is missing from the batch")]
    RequiredColumnMissing {
        /// Name of the column.
        column: String,
    },
    /// The column exists on both sides with a different Arrow type or nullability.
    #[error("column '{column}' differs in type or nullability from the table schema")]
    ColumnTypeChanged {
        /// Name of the column.
        column: String,
    },
}

/// Where one column of the table schema comes from.
#[derive(Debug)]
enum ColumnOrigin {
    /// The column at this index of the source batch.
    ///
    /// `should_retag` is `true` when nested `FieldRef` metadata (such as
    /// `PARQUET:field_id`) or `Map`/`List` wrapper field names differ from the
    /// target column's `DataType`, so [`SchemaTransition::apply`] rebuilds the
    /// container metadata without copying underlying buffers.
    Source { index: usize, should_retag: bool },
    /// Absent from the source and optional in the table: filled with NULL.
    /// Holds the NULL array of the longest batch seen so far; shorter batches
    /// take a zero-copy slice of it.
    Absent { null_array: Option<ArrayRef> },
}

/// Rule turning batches of one source schema into batches of the table schema.
///
/// Columns come out in the table's order; a column the source lacks and the
/// table holds as optional is filled with NULL. A source column is taken only
/// when its structural Arrow `DataType`, non-`PARQUET:field_id` nested field
/// metadata, and nullability match the table column's; nothing is cast. Nested
/// container columns whose `PARQUET:field_id` metadata or `Map`/`List` wrapper
/// field names differ from the table schema are zero-copy retagged to the
/// table's `DataType` in [`Self::apply`].
#[derive(Debug)]
pub struct SchemaTransition {
    source_schema: SchemaRef,
    target_schema: SchemaRef,
    /// `None` when the source schema equals the target schema: batches pass through.
    column_origins: Option<Vec<ColumnOrigin>>,
}

impl SchemaTransition {
    /// Build the rule taking `source_schema` batches to `target_schema`.
    ///
    /// `target_schema` must not repeat a column name; this rule does not check it.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaTransitionError::ColumnNotInTable`] when the source has a
    /// column the target lacks — reported ahead of any other difference — then
    /// [`SchemaTransitionError::ColumnTypeChanged`] or
    /// [`SchemaTransitionError::RequiredColumnMissing`] for the first target
    /// column that cannot be produced.
    pub fn try_new(
        source_schema: SchemaRef,
        target_schema: SchemaRef,
    ) -> std::result::Result<Self, SchemaTransitionError> {
        if source_schema == target_schema {
            return Ok(Self {
                source_schema,
                target_schema,
                column_origins: None,
            });
        }

        let source_index_by_name: HashMap<&str, usize> = source_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| (field.name().as_str(), index))
            .collect();
        let mut column_origins = Vec::with_capacity(target_schema.fields().len());
        let mut matched_columns = 0usize;
        // The target pass runs to the end so it can count the source columns it
        // takes; an extra source column outranks the first target-side error.
        let mut target_error = None;
        for field in target_schema.fields() {
            let origin = match source_index_by_name.get(field.name().as_str()) {
                Some(&index) => {
                    matched_columns += 1;
                    let source_field = &source_schema.fields()[index];
                    let source_type = source_field.data_type();
                    let target_type = field.data_type();
                    let is_exact_type = source_type == target_type;
                    if (!is_exact_type && !is_data_type_compatible(source_type, target_type))
                        || source_field.is_nullable() != field.is_nullable()
                    {
                        target_error.get_or_insert_with(|| SchemaTransitionError::ColumnTypeChanged {
                            column: field.name().clone(),
                        });
                    }
                    ColumnOrigin::Source {
                        index,
                        should_retag: !is_exact_type,
                    }
                }
                None if field.is_nullable() => ColumnOrigin::Absent { null_array: None },
                None => {
                    target_error.get_or_insert_with(|| SchemaTransitionError::RequiredColumnMissing {
                        column: field.name().clone(),
                    });
                    ColumnOrigin::Absent { null_array: None }
                }
            };
            column_origins.push(origin);
        }

        if matched_columns != source_schema.fields().len() {
            // Failing path only: name the source column no target column took —
            // one the target lacks, or a repeat of a name the target took once.
            let extra_column = source_schema
                .fields()
                .iter()
                .enumerate()
                .find(|(index, field)| {
                    source_index_by_name.get(field.name().as_str()) != Some(index)
                        || target_schema.field_with_name(field.name()).is_err()
                })
                .map(|(_, field)| field.name().clone());
            if let Some(column) = extra_column {
                return Err(SchemaTransitionError::ColumnNotInTable { column });
            }
        }
        if let Some(error) = target_error {
            return Err(error);
        }

        Ok(Self {
            source_schema,
            target_schema,
            column_origins: Some(column_origins),
        })
    }

    /// Schema of the batches this rule accepts.
    #[must_use]
    pub const fn source_schema(&self) -> &SchemaRef {
        &self.source_schema
    }

    /// Rebuild `batch` in the target schema.
    ///
    /// `batch` must carry [`Self::source_schema`]; a pass-through rule returns
    /// it unchanged.
    ///
    /// # Errors
    ///
    /// Returns [`CommonError::Write`] when `batch` lacks a column the rule
    /// takes from the source, or when Arrow refuses the rebuilt batch.
    pub fn apply(&mut self, batch: RecordBatch) -> Result<RecordBatch> {
        let Some(column_origins) = self.column_origins.as_mut() else {
            return Ok(batch);
        };

        let row_count = batch.num_rows();
        let mut columns = Vec::with_capacity(column_origins.len());
        for (field, origin) in self.target_schema.fields().iter().zip(column_origins.iter_mut()) {
            let column = match origin {
                ColumnOrigin::Source { index, should_retag } => {
                    let source_column = batch.columns().get(*index).ok_or_else(|| {
                        CommonError::Write(format!(
                            "batch has no column at index {index} for '{}' of the table schema",
                            field.name()
                        ))
                    })?;
                    if *should_retag {
                        retag_array(source_column, field.data_type())?
                    } else {
                        Arc::clone(source_column)
                    }
                }
                ColumnOrigin::Absent { null_array } => {
                    let nulls = match null_array.take() {
                        Some(nulls) if nulls.len() >= row_count => nulls,
                        _ => new_null_array(field.data_type(), row_count),
                    };
                    let column = nulls.slice(0, row_count);
                    *null_array = Some(nulls);
                    column
                }
            };
            columns.push(column);
        }

        RecordBatch::try_new_with_options(
            Arc::clone(&self.target_schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(row_count)),
        )
        .map_err(|err| CommonError::Write(format!("failed to rebuild batch in the table schema: {err}")))
    }
}

/// Check that two nested field metadata maps match on every entry except
/// `PARQUET:field_id`.
fn are_field_metadata_compatible(
    source_metadata: &HashMap<String, String>,
    target_metadata: &HashMap<String, String>,
) -> bool {
    let source_count = source_metadata
        .keys()
        .filter(|key| key.as_str() != PARQUET_FIELD_ID_META_KEY)
        .count();
    let target_count = target_metadata
        .keys()
        .filter(|key| key.as_str() != PARQUET_FIELD_ID_META_KEY)
        .count();
    source_count == target_count
        && source_metadata
            .iter()
            .filter(|(key, _)| key.as_str() != PARQUET_FIELD_ID_META_KEY)
            .all(|(key, value)| target_metadata.get(key) == Some(value))
}

/// Check that two nested Arrow fields match in nullability, non-`PARQUET:field_id`
/// metadata, structural data type, and (when `should_match_name` is `true`) name.
fn is_field_compatible(source_field: &FieldRef, target_field: &FieldRef, should_match_name: bool) -> bool {
    (!should_match_name || source_field.name() == target_field.name())
        && source_field.is_nullable() == target_field.is_nullable()
        && are_field_metadata_compatible(source_field.metadata(), target_field.metadata())
        && is_data_type_compatible(source_field.data_type(), target_field.data_type())
}

/// Check that two Arrow [`DataType`]s are structurally identical while ignoring
/// nested `PARQUET:field_id` metadata and `Map`/`List` wrapper field names.
///
/// Structural type, `Struct` child field names, non-`PARQUET:field_id` metadata,
/// `Map` sort flag, and nullability checks remain strict.
fn is_data_type_compatible(source_type: &DataType, target_type: &DataType) -> bool {
    if source_type == target_type {
        return true;
    }
    match (source_type, target_type) {
        (DataType::List(source_element), DataType::List(target_element))
        | (DataType::LargeList(source_element), DataType::LargeList(target_element)) => {
            is_field_compatible(source_element, target_element, false)
        }
        (
            DataType::FixedSizeList(source_element, source_size),
            DataType::FixedSizeList(target_element, target_size),
        ) => source_size == target_size && is_field_compatible(source_element, target_element, false),
        (DataType::Map(source_entries, source_sorted), DataType::Map(target_entries, target_sorted)) => {
            source_sorted == target_sorted
                && source_entries.is_nullable() == target_entries.is_nullable()
                && are_field_metadata_compatible(source_entries.metadata(), target_entries.metadata())
                && match (source_entries.data_type(), target_entries.data_type()) {
                    (DataType::Struct(source_pair), DataType::Struct(target_pair))
                        if source_pair.len() == 2 && target_pair.len() == 2 =>
                    {
                        source_pair
                            .iter()
                            .zip(target_pair.iter())
                            .all(|(source_entry, target_entry)| is_field_compatible(source_entry, target_entry, false))
                    }
                    _ => false,
                }
        }
        (DataType::Struct(source_fields), DataType::Struct(target_fields)) => {
            source_fields.len() == target_fields.len()
                && source_fields
                    .iter()
                    .zip(target_fields.iter())
                    .all(|(source_field, target_field)| is_field_compatible(source_field, target_field, true))
        }
        _ => false,
    }
}

/// Zero-copy retag a [`StructArray`]'s child columns so every nested [`FieldRef`]
/// matches `target_fields`.
fn retag_struct_columns(struct_array: &StructArray, target_fields: &Fields) -> Result<StructArray> {
    if struct_array.columns().len() != target_fields.len() {
        return Err(CommonError::Write(format!(
            "struct array has {} columns but target schema expects {}",
            struct_array.columns().len(),
            target_fields.len()
        )));
    }
    if target_fields.is_empty() {
        return Ok(StructArray::new_empty_fields(
            struct_array.len(),
            struct_array.nulls().cloned(),
        ));
    }
    let retagged_columns = struct_array
        .columns()
        .iter()
        .zip(target_fields.iter())
        .map(|(column, target_field)| retag_array(column, target_field.data_type()))
        .collect::<Result<Vec<_>>>()?;
    StructArray::try_new(target_fields.clone(), retagged_columns, struct_array.nulls().cloned())
        .map_err(|err| CommonError::Write(format!("failed to retag StructArray: {err}")))
}

/// Zero-copy retag nested container arrays so inner [`FieldRef`] metadata
/// (notably `PARQUET:field_id`) and `Map`/`List` wrapper names match `target_type`.
fn retag_array(array: &ArrayRef, target_type: &DataType) -> Result<ArrayRef> {
    if array.data_type() == target_type {
        return Ok(Arc::clone(array));
    }
    match target_type {
        DataType::List(target_element) => {
            let list_array = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                CommonError::Write(format!(
                    "expected ListArray to retag to {target_type:?}, got {:?}",
                    array.data_type()
                ))
            })?;
            let values = retag_array(list_array.values(), target_element.data_type())?;
            let rebuilt = ListArray::try_new(
                Arc::clone(target_element),
                list_array.offsets().clone(),
                values,
                list_array.nulls().cloned(),
            )
            .map_err(|err| CommonError::Write(format!("failed to retag ListArray: {err}")))?;
            Ok(Arc::new(rebuilt))
        }
        DataType::LargeList(target_element) => {
            let list_array = array.as_any().downcast_ref::<LargeListArray>().ok_or_else(|| {
                CommonError::Write(format!(
                    "expected LargeListArray to retag to {target_type:?}, got {:?}",
                    array.data_type()
                ))
            })?;
            let values = retag_array(list_array.values(), target_element.data_type())?;
            let rebuilt = LargeListArray::try_new(
                Arc::clone(target_element),
                list_array.offsets().clone(),
                values,
                list_array.nulls().cloned(),
            )
            .map_err(|err| CommonError::Write(format!("failed to retag LargeListArray: {err}")))?;
            Ok(Arc::new(rebuilt))
        }
        DataType::FixedSizeList(target_element, target_size) => {
            let list_array = array.as_any().downcast_ref::<FixedSizeListArray>().ok_or_else(|| {
                CommonError::Write(format!(
                    "expected FixedSizeListArray to retag to {target_type:?}, got {:?}",
                    array.data_type()
                ))
            })?;
            let values = retag_array(list_array.values(), target_element.data_type())?;
            let rebuilt = FixedSizeListArray::try_new_with_length(
                Arc::clone(target_element),
                *target_size,
                values,
                list_array.nulls().cloned(),
                list_array.len(),
            )
            .map_err(|err| CommonError::Write(format!("failed to retag FixedSizeListArray: {err}")))?;
            Ok(Arc::new(rebuilt))
        }
        DataType::Map(target_entries, is_sorted) => {
            let map_array = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                CommonError::Write(format!(
                    "expected MapArray to retag to {target_type:?}, got {:?}",
                    array.data_type()
                ))
            })?;
            let DataType::Struct(target_entry_fields) = target_entries.data_type() else {
                return Err(CommonError::Write(format!(
                    "MapArray target entries field is not Struct: {:?}",
                    target_entries.data_type()
                )));
            };
            let rebuilt_entries = retag_struct_columns(map_array.entries(), target_entry_fields)?;
            let rebuilt = MapArray::try_new(
                Arc::clone(target_entries),
                map_array.offsets().clone(),
                rebuilt_entries,
                map_array.nulls().cloned(),
                *is_sorted,
            )
            .map_err(|err| CommonError::Write(format!("failed to retag MapArray: {err}")))?;
            Ok(Arc::new(rebuilt))
        }
        DataType::Struct(target_fields) => {
            let struct_array = array.as_any().downcast_ref::<StructArray>().ok_or_else(|| {
                CommonError::Write(format!(
                    "expected StructArray to retag to {target_type:?}, got {:?}",
                    array.data_type()
                ))
            })?;
            let rebuilt = retag_struct_columns(struct_array, target_fields)?;
            Ok(Arc::new(rebuilt))
        }
        _ => Ok(Arc::clone(array)),
    }
}

/// Schemas and batches shared by the tests of [`SchemaTransition`] and of its users.
#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;

    use arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema, SchemaRef},
        record_batch::RecordBatch,
    };
    use iceberg::spec::{ListType, MapType, NestedField, NestedFieldRef, Schema as IcebergSchema, StructType, Type};

    /// A schema of `fields`, under an `Arc` of its own.
    pub(crate) fn schema(fields: Vec<Field>) -> SchemaRef {
        Arc::new(Schema::new(fields))
    }

    /// Required `Int64` column `id`.
    pub(crate) fn id_field() -> Field {
        Field::new("id", DataType::Int64, false)
    }

    /// Optional `Utf8` column `name`.
    pub(crate) fn name_field() -> Field {
        Field::new("name", DataType::Utf8, true)
    }

    /// Optional `List<Int64>` column `tags`.
    pub(crate) fn tags_field() -> Field {
        Field::new(
            "tags",
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            true,
        )
    }

    /// A batch of the `id` column alone, under a schema `Arc` of its own.
    pub(crate) fn id_batch(ids: &[i64]) -> RecordBatch {
        RecordBatch::try_new(schema(vec![id_field()]), vec![Arc::new(Int64Array::from(ids.to_vec()))])
            .expect("id batch")
    }

    /// Recursively reassign every Iceberg field ID sibling-first (assigning
    /// all direct fields of a `Struct`/`Map` before recursing into their child
    /// containers) to simulate catalog-side field ID reassignment on
    /// `create_table`.
    pub(crate) fn reassign_iceberg_ids_siblings_first(source: &IcebergSchema) -> IcebergSchema {
        fn reassign_nested_field(field: &NestedField, assigned_id: i32, next_id: &mut i32) -> NestedFieldRef {
            let reassigned_type = reassign_type_bfs(field.field_type.as_ref(), next_id);
            Arc::new(NestedField {
                id: assigned_id,
                name: field.name.clone(),
                required: field.required,
                field_type: Box::new(reassigned_type),
                doc: field.doc.clone(),
                initial_default: field.initial_default.clone(),
                write_default: field.write_default.clone(),
            })
        }

        fn reassign_type_bfs(field_type: &Type, next_id: &mut i32) -> Type {
            match field_type {
                Type::Primitive(_) | Type::Variant(_) => field_type.clone(),
                Type::Struct(struct_type) => {
                    let fields = struct_type.fields();
                    let assigned_ids: Vec<i32> = fields
                        .iter()
                        .map(|_| {
                            let current_id = *next_id;
                            *next_id += 1;
                            current_id
                        })
                        .collect();
                    let reassigned = fields
                        .iter()
                        .zip(assigned_ids)
                        .map(|(field, assigned_id)| reassign_nested_field(field, assigned_id, next_id))
                        .collect();
                    Type::Struct(StructType::new(reassigned))
                }
                Type::List(list_type) => {
                    let element_id = *next_id;
                    *next_id += 1;
                    let element = reassign_nested_field(&list_type.element_field, element_id, next_id);
                    Type::List(ListType::new(element))
                }
                Type::Map(map_type) => {
                    let key_id = *next_id;
                    *next_id += 1;
                    let value_id = *next_id;
                    *next_id += 1;
                    let key = reassign_nested_field(&map_type.key_field, key_id, next_id);
                    let value = reassign_nested_field(&map_type.value_field, value_id, next_id);
                    Type::Map(MapType::new(key, value))
                }
            }
        }

        let mut next_id = 1;
        let Type::Struct(reassigned_root) = reassign_type_bfs(&Type::Struct(source.as_struct().clone()), &mut next_id)
        else {
            unreachable!("root schema type is always Struct");
        };
        IcebergSchema::builder()
            .with_schema_id(source.schema_id())
            .with_fields(reassigned_root.fields().iter().cloned())
            .build()
            .expect("breadth-first Iceberg schema")
    }
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::{
            Array, FixedSizeListBuilder, Int64Array, LargeListBuilder, ListArray, ListBuilder, MapBuilder,
            MapFieldNames, StringArray, StringBuilder, StructArray,
        },
        buffer::OffsetBuffer,
        datatypes::{DataType, Field, Fields},
    };

    use super::{
        test_support::{id_batch, id_field, name_field, reassign_iceberg_ids_siblings_first, schema, tags_field},
        *,
    };
    use crate::schema::{events_schema, logs_schema, metrics_schema, operations_schema, spans_schema};

    fn try_transition(
        source: Vec<Field>,
        target: Vec<Field>,
    ) -> std::result::Result<SchemaTransition, SchemaTransitionError> {
        SchemaTransition::try_new(schema(source), schema(target))
    }

    fn column_names(batch: &RecordBatch) -> Vec<String> {
        batch.schema().fields().iter().map(|field| field.name().clone()).collect()
    }

    fn field_id_meta(field_id: &str) -> HashMap<String, String> {
        HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string())])
    }

    fn map_field(
        name: &str,
        entries_name: &str,
        key_name: &str,
        value_name: &str,
        key_id: &str,
        value_id: &str,
        is_sorted: bool,
    ) -> Field {
        let key_field = Field::new(key_name, DataType::Utf8, false).with_metadata(field_id_meta(key_id));
        let value_field = Field::new(value_name, DataType::Utf8, true).with_metadata(field_id_meta(value_id));
        let entries_field = Field::new(
            entries_name,
            DataType::Struct(Fields::from(vec![key_field, value_field])),
            false,
        );
        Field::new(name, DataType::Map(Arc::new(entries_field), is_sorted), false)
    }

    fn build_nested_container_schema(
        entries_name: &str,
        key_name: &str,
        value_name: &str,
        list_item_name: &str,
        base_id: i32,
    ) -> SchemaRef {
        let list_field = Field::new(
            "stops",
            DataType::List(Arc::new(
                Field::new(list_item_name, DataType::Utf8, false)
                    .with_metadata(field_id_meta(&(base_id + 2).to_string())),
            )),
            true,
        );
        let large_list_field = Field::new(
            "large_tags",
            DataType::LargeList(Arc::new(
                Field::new(list_item_name, DataType::Utf8, true)
                    .with_metadata(field_id_meta(&(base_id + 3).to_string())),
            )),
            true,
        );
        let fixed_list_field = Field::new(
            "pair",
            DataType::FixedSizeList(
                Arc::new(
                    Field::new(list_item_name, DataType::Utf8, false)
                        .with_metadata(field_id_meta(&(base_id + 4).to_string())),
                ),
                2,
            ),
            true,
        );
        let event_struct_fields = Fields::from(vec![
            Field::new("event_name", DataType::Utf8, false).with_metadata(field_id_meta(&(base_id + 6).to_string())),
            map_field(
                "event_attrs",
                entries_name,
                key_name,
                value_name,
                &(base_id + 7).to_string(),
                &(base_id + 8).to_string(),
                false,
            ),
        ]);
        let events_field = Field::new(
            "events",
            DataType::List(Arc::new(
                Field::new(list_item_name, DataType::Struct(event_struct_fields), false)
                    .with_metadata(field_id_meta(&(base_id + 5).to_string())),
            )),
            true,
        );
        schema(vec![
            map_field(
                "attrs",
                entries_name,
                key_name,
                value_name,
                &base_id.to_string(),
                &(base_id + 1).to_string(),
                false,
            ),
            list_field,
            large_list_field,
            fixed_list_field,
            events_field,
        ])
    }

    fn build_nested_container_batch(source_schema: &SchemaRef) -> RecordBatch {
        let mut map_builder = MapBuilder::new(
            Some(MapFieldNames {
                entry: "key_value".to_string(),
                key: "k".to_string(),
                value: "v".to_string(),
            }),
            StringBuilder::new(),
            StringBuilder::new(),
        );
        map_builder.keys().append_value("service");
        map_builder.values().append_value("checkout");
        map_builder.append(true).expect("map row 0");
        map_builder.keys().append_value("env");
        map_builder.values().append_null();
        map_builder.append(true).expect("map row 1");
        let attrs_column = retag_array(
            &(Arc::new(map_builder.finish()) as ArrayRef),
            source_schema.field(0).data_type(),
        )
        .expect("tag source map");

        let mut list_builder = ListBuilder::new(StringBuilder::new());
        list_builder.values().append_value("stop-a");
        list_builder.append(true);
        list_builder.append(false);
        let stops_column = retag_array(
            &(Arc::new(list_builder.finish()) as ArrayRef),
            source_schema.field(1).data_type(),
        )
        .expect("tag source list");

        let mut large_list_builder = LargeListBuilder::new(StringBuilder::new());
        large_list_builder.values().append_value("t1");
        large_list_builder.append(true);
        large_list_builder.append(false);
        let large_tags_column = retag_array(
            &(Arc::new(large_list_builder.finish()) as ArrayRef),
            source_schema.field(2).data_type(),
        )
        .expect("tag source large list");

        let mut fixed_list_builder = FixedSizeListBuilder::new(StringBuilder::new(), 2);
        fixed_list_builder.values().append_value("a");
        fixed_list_builder.values().append_value("b");
        fixed_list_builder.append(true);
        fixed_list_builder.values().append_value("c");
        fixed_list_builder.values().append_value("d");
        fixed_list_builder.append(true);
        let pair_column = retag_array(
            &(Arc::new(fixed_list_builder.finish()) as ArrayRef),
            source_schema.field(3).data_type(),
        )
        .expect("tag source fixed list");

        let DataType::List(event_element_field) = source_schema.field(4).data_type() else {
            panic!("events must be a List");
        };
        let DataType::Struct(event_struct_fields) = event_element_field.data_type() else {
            panic!("events element must be a Struct");
        };
        let mut event_map_builder = MapBuilder::new(
            Some(MapFieldNames {
                entry: "key_value".to_string(),
                key: "k".to_string(),
                value: "v".to_string(),
            }),
            StringBuilder::new(),
            StringBuilder::new(),
        );
        event_map_builder.keys().append_value("code");
        event_map_builder.values().append_value("200");
        event_map_builder.append(true).expect("event map 0");
        let event_attrs = retag_array(
            &(Arc::new(event_map_builder.finish()) as ArrayRef),
            event_struct_fields[1].data_type(),
        )
        .expect("tag event map");
        let event_struct = StructArray::try_new(
            event_struct_fields.clone(),
            vec![Arc::new(StringArray::from(vec!["retry"])), event_attrs],
            None,
        )
        .expect("event struct");
        let events_column: ArrayRef = Arc::new(
            ListArray::try_new(
                Arc::clone(event_element_field),
                OffsetBuffer::new(vec![0, 1, 1].into()),
                Arc::new(event_struct),
                None,
            )
            .expect("events list"),
        );

        RecordBatch::try_new(
            Arc::clone(source_schema),
            vec![
                attrs_column,
                stops_column,
                large_tags_column,
                pair_column,
                events_column,
            ],
        )
        .expect("source batch")
    }

    #[test]
    fn equal_schemas_pass_the_batch_through() {
        let batch = id_batch(&[1, 2]);
        let mut transition = SchemaTransition::try_new(batch.schema(), schema(vec![id_field()])).expect("transition");

        let result = transition.apply(batch.clone()).expect("apply");

        assert!(Arc::ptr_eq(result.column(0), batch.column(0)));
        assert_eq!(result.schema(), batch.schema());
    }

    #[test]
    fn an_absent_optional_column_is_filled_with_null() {
        let mut transition =
            try_transition(vec![id_field()], vec![id_field(), name_field(), tags_field()]).expect("transition");
        let batch = id_batch(&[1, 2, 3]);

        let result = transition.apply(batch.clone()).expect("apply");

        assert_eq!(column_names(&result), vec!["id", "name", "tags"]);
        assert!(
            Arc::ptr_eq(result.column(0), batch.column(0)),
            "a source column is taken as is"
        );
        let names = result.column(1).as_any().downcast_ref::<StringArray>().expect("name is Utf8");
        assert_eq!(names.len(), 3);
        assert_eq!(names.null_count(), 3);
        let tags = result.column(2).as_any().downcast_ref::<ListArray>().expect("tags is List");
        assert_eq!(tags.len(), 3);
        assert_eq!(tags.null_count(), 3);
    }

    #[test]
    fn result_columns_follow_the_table_order() {
        let source = schema(vec![name_field(), id_field()]);
        let batch = RecordBatch::try_new(
            Arc::clone(&source),
            vec![
                Arc::new(StringArray::from(vec![Some("a")])),
                Arc::new(Int64Array::from(vec![7])),
            ],
        )
        .expect("source batch");
        let mut transition =
            SchemaTransition::try_new(source, schema(vec![id_field(), name_field()])).expect("transition");

        let result = transition.apply(batch).expect("apply");

        assert_eq!(column_names(&result), vec!["id", "name"]);
        let ids = result.column(0).as_any().downcast_ref::<Int64Array>().expect("id is Int64");
        assert_eq!(ids.values().to_vec(), vec![7]);
    }

    #[test]
    fn a_source_column_missing_from_the_table_is_refused() {
        let error = try_transition(vec![id_field(), name_field()], vec![id_field()]).err();
        assert_eq!(
            error,
            Some(SchemaTransitionError::ColumnNotInTable {
                column: "name".to_string()
            })
        );
    }

    #[test]
    fn a_missing_required_column_is_refused() {
        let error = try_transition(vec![name_field()], vec![id_field(), name_field()]).err();
        assert_eq!(
            error,
            Some(SchemaTransitionError::RequiredColumnMissing {
                column: "id".to_string()
            })
        );
    }

    #[test]
    fn a_column_of_another_type_or_nullability_is_refused() {
        let changed_type = try_transition(vec![Field::new("id", DataType::Int32, false)], vec![id_field()]).err();
        let changed_nullability = try_transition(vec![Field::new("id", DataType::Int64, true)], vec![id_field()]).err();
        let expected = Some(SchemaTransitionError::ColumnTypeChanged {
            column: "id".to_string(),
        });
        assert_eq!(changed_type, expected);
        assert_eq!(changed_nullability, expected);
    }

    /// The Shifter reads its table again only for an extra column, so that verdict must win when
    /// the same schemas also differ in a way that alone would end the task.
    #[test]
    fn an_extra_column_is_reported_ahead_of_any_other_difference() {
        let extra_field = || Field::new("extra", DataType::Utf8, true);
        let expected = Some(SchemaTransitionError::ColumnNotInTable {
            column: "extra".to_string(),
        });

        let with_a_retyped_column = try_transition(
            vec![Field::new("id", DataType::Int32, false), extra_field()],
            vec![id_field()],
        )
        .err();
        let with_a_missing_required_column = try_transition(vec![extra_field()], vec![id_field()]).err();

        assert_eq!(with_a_retyped_column, expected);
        assert_eq!(with_a_missing_required_column, expected);
    }

    #[test]
    fn the_null_array_serves_a_shorter_batch_after_a_longer_one_and_grows_for_a_longer_one() {
        let mut transition = try_transition(vec![id_field()], vec![id_field(), name_field()]).expect("transition");

        for ids in [&[1, 2, 3][..], &[4][..], &[5, 6, 7, 8, 9][..]] {
            let result = transition.apply(id_batch(ids)).expect("apply");
            assert_eq!(result.num_rows(), ids.len());
            assert_eq!(result.column(1).len(), ids.len());
            assert_eq!(result.column(1).null_count(), ids.len());
        }
    }

    fn assert_full_nested_retag_values_and_zero_copy(source: &RecordBatch, result: &RecordBatch) {
        let src_map = source
            .column_by_name("attrs")
            .expect("src attrs")
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("src Map");
        let dst_map = result
            .column_by_name("attrs")
            .expect("dst attrs")
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("dst Map");
        assert!(
            Arc::ptr_eq(src_map.keys(), dst_map.keys()),
            "map keys must be zero-copy"
        );
        assert!(
            Arc::ptr_eq(src_map.values(), dst_map.values()),
            "map values must be zero-copy"
        );
        assert!(
            src_map.offsets().inner().ptr_eq(dst_map.offsets().inner()),
            "map offsets must be zero-copy"
        );
        let keys = dst_map.keys().as_any().downcast_ref::<StringArray>().expect("keys");
        let values = dst_map.values().as_any().downcast_ref::<StringArray>().expect("values");
        assert_eq!((keys.value(0), values.value(0)), ("service", "checkout"));
        assert_eq!(keys.value(1), "env");
        assert!(values.is_null(1));

        let src_list = source
            .column_by_name("stops")
            .expect("src stops")
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("src List");
        let dst_list = result
            .column_by_name("stops")
            .expect("dst stops")
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("dst List");
        assert!(
            Arc::ptr_eq(src_list.values(), dst_list.values()),
            "list values must be zero-copy"
        );
        assert!(
            src_list.offsets().inner().ptr_eq(dst_list.offsets().inner()),
            "list offsets must be zero-copy"
        );
        assert!(
            src_list
                .nulls()
                .expect("src list nulls")
                .buffer()
                .ptr_eq(dst_list.nulls().expect("dst list nulls").buffer()),
            "list validity bitmap must be zero-copy"
        );
        assert!(!dst_list.is_null(0) && dst_list.is_null(1));
        assert_eq!(
            dst_list
                .value(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("list str")
                .value(0),
            "stop-a"
        );

        let src_large = source
            .column_by_name("large_tags")
            .expect("src large")
            .as_any()
            .downcast_ref::<LargeListArray>()
            .expect("src LargeList");
        let dst_large = result
            .column_by_name("large_tags")
            .expect("dst large")
            .as_any()
            .downcast_ref::<LargeListArray>()
            .expect("dst LargeList");
        assert!(
            Arc::ptr_eq(src_large.values(), dst_large.values()),
            "large list values must be zero-copy"
        );
        assert!(
            src_large.offsets().inner().ptr_eq(dst_large.offsets().inner()),
            "large list offsets must be zero-copy"
        );
        assert!(
            src_large
                .nulls()
                .expect("src large nulls")
                .buffer()
                .ptr_eq(dst_large.nulls().expect("dst large nulls").buffer()),
            "large list validity bitmap must be zero-copy"
        );
        assert!(!dst_large.is_null(0) && dst_large.is_null(1));
        assert_eq!(
            dst_large
                .value(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("large str")
                .value(0),
            "t1"
        );

        let src_fixed = source
            .column_by_name("pair")
            .expect("src pair")
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .expect("src FixedSizeList");
        let dst_fixed = result
            .column_by_name("pair")
            .expect("dst pair")
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .expect("dst FixedSizeList");
        assert!(
            Arc::ptr_eq(src_fixed.values(), dst_fixed.values()),
            "fixed list values must be zero-copy"
        );

        assert_nested_events_zero_copy(source, result);
    }

    fn assert_nested_events_zero_copy(source: &RecordBatch, result: &RecordBatch) {
        let src_events = source
            .column_by_name("events")
            .expect("src events")
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("src events");
        let dst_events = result
            .column_by_name("events")
            .expect("dst events")
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("dst events");
        assert!(
            src_events.offsets().inner().ptr_eq(dst_events.offsets().inner()),
            "events offsets must be zero-copy"
        );
        assert!(dst_events.is_valid(0) && dst_events.is_valid(1));
        assert_eq!(dst_events.value_length(0), 1);
        assert_eq!(dst_events.value_length(1), 0);
        let src_ev_struct = src_events.values().as_any().downcast_ref::<StructArray>().expect("src struct");
        let dst_ev_struct = dst_events.values().as_any().downcast_ref::<StructArray>().expect("dst struct");
        assert!(
            Arc::ptr_eq(src_ev_struct.column(0), dst_ev_struct.column(0)),
            "struct leaf column must be zero-copy"
        );
        let dst_ev_name = dst_ev_struct
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("event_name");
        assert_eq!(dst_ev_name.value(0), "retry");
        let src_ev_map = src_ev_struct
            .column(1)
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("src event_attrs");
        let dst_ev_map = dst_ev_struct
            .column(1)
            .as_any()
            .downcast_ref::<MapArray>()
            .expect("event_attrs");
        assert!(
            Arc::ptr_eq(src_ev_map.keys(), dst_ev_map.keys()),
            "nested event map keys must be zero-copy"
        );
        assert!(
            Arc::ptr_eq(src_ev_map.values(), dst_ev_map.values()),
            "nested event map values must be zero-copy"
        );
        assert!(
            src_ev_map.offsets().inner().ptr_eq(dst_ev_map.offsets().inner()),
            "nested event map offsets must be zero-copy"
        );
        assert_eq!(
            dst_ev_map.keys().as_any().downcast_ref::<StringArray>().expect("ev k").value(0),
            "code"
        );
        assert_eq!(
            dst_ev_map
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("ev v")
                .value(0),
            "200"
        );
    }

    /// Simulates nested `PARQUET:field_id` reassignment and `Map`/`List` wrapper
    /// name differences across all supported container types, asserting schema
    /// equivalence, zero-copy buffer sharing, values, null validity, and sliced
    /// and empty batch handling.
    #[test]
    fn nested_containers_with_reassigned_field_ids_are_retagged_to_target_schema() {
        let source_schema = build_nested_container_schema("key_value", "k", "v", "item", 10);
        let cases = [
            (
                "field IDs and wrapper names changed",
                build_nested_container_schema("entries", "key", "value", "element", 100),
            ),
            (
                "wrapper names only changed",
                build_nested_container_schema("entries", "key", "value", "element", 10),
            ),
            (
                "field IDs only changed",
                build_nested_container_schema("key_value", "k", "v", "item", 200),
            ),
        ];
        let batch = build_nested_container_batch(&source_schema);

        for (case, target_schema) in cases {
            assert_ne!(source_schema, target_schema, "{case}");
            let mut transition =
                SchemaTransition::try_new(Arc::clone(&source_schema), Arc::clone(&target_schema)).expect("transition");

            let full = transition.apply(batch.clone()).expect("apply full batch");
            assert_eq!(full.schema(), target_schema, "{case}");
            assert_eq!(full.num_rows(), 2, "{case}");
            assert_full_nested_retag_values_and_zero_copy(&batch, &full);

            let sliced = transition.apply(batch.slice(1, 1)).expect("apply sliced batch");
            assert_eq!(sliced.schema(), target_schema, "{case}");
            assert_eq!(sliced.num_rows(), 1, "{case}");
            let sliced_map = sliced
                .column_by_name("attrs")
                .expect("attrs")
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("Map");
            let row0_entries = sliced_map.value(0);
            let row0_keys = row0_entries.column(0).as_any().downcast_ref::<StringArray>().expect("k");
            assert_eq!(row0_keys.value(0), "env");
            assert!(row0_entries.column(1).is_null(0));
            assert!(sliced.column_by_name("stops").expect("stops").is_null(0));
            assert!(sliced.column_by_name("large_tags").expect("large_tags").is_null(0));
            let sliced_pair = sliced
                .column_by_name("pair")
                .expect("pair")
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .expect("Fixed");
            let pair_strings = sliced_pair.value(0);
            let pair_values = pair_strings.as_any().downcast_ref::<StringArray>().expect("pair strings");
            assert_eq!((pair_values.value(0), pair_values.value(1)), ("c", "d"));
            let sliced_events = sliced
                .column_by_name("events")
                .expect("events")
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("events");
            assert!(sliced_events.is_valid(0));
            assert_eq!(sliced_events.value_length(0), 0);

            let empty = transition
                .apply(RecordBatch::new_empty(Arc::clone(&source_schema)))
                .expect("apply empty");
            assert_eq!(empty.schema(), target_schema, "{case}");
            assert_eq!(empty.num_rows(), 0, "{case}");
        }
    }

    /// Rebuilding a zero-width `FixedSizeListArray` without a null bitmap must
    /// keep the source array's row count rather than collapsing to zero rows.
    #[test]
    fn zero_width_fixed_size_list_preserves_row_count_on_retag() {
        let source_element = Arc::new(Field::new("item", DataType::Utf8, false).with_metadata(field_id_meta("10")));
        let source_field = Field::new(
            "empty_tuple",
            DataType::FixedSizeList(Arc::clone(&source_element), 0),
            true,
        );
        let target_field = Field::new(
            "empty_tuple",
            DataType::FixedSizeList(
                Arc::new(Field::new("element", DataType::Utf8, false).with_metadata(field_id_meta("20"))),
                0,
            ),
            true,
        );
        let source_schema = schema(vec![source_field]);
        let target_schema = schema(vec![target_field]);

        let source_array: ArrayRef = Arc::new(
            FixedSizeListArray::try_new_with_length(
                source_element,
                0,
                Arc::new(StringArray::from(Vec::<&str>::new())),
                None,
                3,
            )
            .expect("zero-width source array"),
        );
        assert_eq!(source_array.len(), 3);
        assert_eq!(source_array.null_count(), 0);

        let batch = RecordBatch::try_new(Arc::clone(&source_schema), vec![source_array]).expect("batch");
        let mut transition = SchemaTransition::try_new(source_schema, Arc::clone(&target_schema)).expect("transition");

        let full = transition.apply(batch.clone()).expect("apply non-null zero-width batch");
        assert_eq!(full.schema(), target_schema);
        assert_eq!(full.num_rows(), 3);
        assert_eq!(full.column(0).len(), 3);
        assert_eq!(full.column(0).null_count(), 0);

        let sliced = transition.apply(batch.slice(1, 2)).expect("apply sliced zero-width batch");
        assert_eq!(sliced.schema(), target_schema);
        assert_eq!(sliced.num_rows(), 2);
        assert_eq!(sliced.column(0).len(), 2);
    }

    #[test]
    fn nested_type_nullability_name_or_metadata_changes_are_refused() {
        let list_field = |element_type: DataType, element_nullable: bool, extra_meta: Option<(&str, &str)>| {
            let mut metadata = field_id_meta("10");
            if let Some((key, value)) = extra_meta {
                metadata.insert(key.to_string(), value.to_string());
            }
            Field::new(
                "col",
                DataType::List(Arc::new(
                    Field::new("item", element_type, element_nullable).with_metadata(metadata),
                )),
                true,
            )
        };
        let fixed_field = |size: i32| {
            Field::new(
                "col",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Utf8, false).with_metadata(field_id_meta("10"))),
                    size,
                ),
                true,
            )
        };
        let struct_field = |children: Vec<Field>| Field::new("col", DataType::Struct(Fields::from(children)), true);

        let cases = [
            (
                "list element type changed",
                list_field(DataType::Utf8, false, None),
                list_field(DataType::Int64, false, None),
            ),
            (
                "list element nullability changed",
                list_field(DataType::Utf8, false, None),
                list_field(DataType::Utf8, true, None),
            ),
            (
                "non-field-id metadata changed on nested element",
                list_field(DataType::Utf8, false, Some(("ARROW:extension:name", "custom.ext"))),
                list_field(DataType::Utf8, false, None),
            ),
            ("fixed-size list length changed", fixed_field(2), fixed_field(3)),
            (
                "map keys_sorted flag changed",
                map_field("col", "entries", "key", "value", "10", "11", false),
                map_field("col", "entries", "key", "value", "20", "21", true),
            ),
            (
                "map value nullability changed",
                map_field("col", "entries", "key", "value", "10", "11", false),
                Field::new(
                    "col",
                    DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(Fields::from(vec![
                                Field::new("key", DataType::Utf8, false).with_metadata(field_id_meta("20")),
                                Field::new("value", DataType::Utf8, false).with_metadata(field_id_meta("21")),
                            ])),
                            false,
                        )),
                        false,
                    ),
                    false,
                ),
            ),
            (
                "struct child name changed",
                struct_field(vec![
                    Field::new("alpha", DataType::Int64, false).with_metadata(field_id_meta("10")),
                ]),
                struct_field(vec![
                    Field::new("beta", DataType::Int64, false).with_metadata(field_id_meta("20")),
                ]),
            ),
            (
                "struct child count changed",
                struct_field(vec![
                    Field::new("alpha", DataType::Int64, false).with_metadata(field_id_meta("10")),
                ]),
                struct_field(vec![
                    Field::new("alpha", DataType::Int64, false).with_metadata(field_id_meta("20")),
                    Field::new("beta", DataType::Utf8, true).with_metadata(field_id_meta("21")),
                ]),
            ),
            (
                "struct child nullability changed",
                struct_field(vec![
                    Field::new("alpha", DataType::Int64, false).with_metadata(field_id_meta("10")),
                ]),
                struct_field(vec![
                    Field::new("alpha", DataType::Int64, true).with_metadata(field_id_meta("20")),
                ]),
            ),
        ];

        for (case, source, target) in cases {
            assert_eq!(
                try_transition(vec![source], vec![target]).err(),
                Some(SchemaTransitionError::ColumnTypeChanged {
                    column: "col".to_string(),
                }),
                "{case}"
            );
        }
    }

    /// Every canonical IceGate table schema must transition cleanly when field
    /// IDs are reassigned sibling-first relative to the static pre-order IDs.
    #[test]
    fn canonical_table_schemas_transition_after_sibling_first_field_id_reassignment() {
        let schemas = [
            ("logs", logs_schema().expect("logs schema")),
            ("spans", spans_schema().expect("spans schema")),
            ("events", events_schema().expect("events schema")),
            ("metrics", metrics_schema().expect("metrics schema")),
            ("operations", operations_schema().expect("operations schema")),
        ];

        for (table_name, static_iceberg) in schemas {
            let catalog_iceberg = reassign_iceberg_ids_siblings_first(&static_iceberg);
            let source_arrow =
                Arc::new(iceberg::arrow::schema_to_arrow_schema(&static_iceberg).expect("static arrow schema"));
            let target_arrow =
                Arc::new(iceberg::arrow::schema_to_arrow_schema(&catalog_iceberg).expect("catalog arrow schema"));
            assert_ne!(
                source_arrow, target_arrow,
                "{table_name}: breadth-first reassignment must differ from static schema"
            );

            let mut transition = SchemaTransition::try_new(Arc::clone(&source_arrow), Arc::clone(&target_arrow))
                .unwrap_or_else(|err| panic!("{table_name}: transition failed: {err}"));
            let empty_batch = RecordBatch::new_empty(source_arrow);
            let output = transition
                .apply(empty_batch)
                .unwrap_or_else(|err| panic!("{table_name}: apply failed: {err}"));
            assert_eq!(output.schema(), target_arrow, "{table_name}: output schema mismatch");
        }
    }
}
