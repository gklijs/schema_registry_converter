//! Common structures and functions of the crate

use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::schema::{Name, ResolvedSchema, Schema};
use apache_avro::types::{Record, Value};
use apache_avro::writer::datum::GenericDatumWriter;
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use serde::ser::Serialize;
use serde_json::{Map, value};
use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

use crate::error::SRCError;
use crate::schema_registry_common::{SchemaType, SuppliedSchema, get_payload};

/// Because we need both the resulting schema, as have a way of posting the schema as json, we use
/// this struct so we keep them both together.
///
/// `subject` and `version` are populated when the registry response includes them. See
/// [`crate::schema_registry_common::RegisteredSchema`] for the caveats — a schema id can be
/// registered against multiple subjects.
///
/// `properties` and `tags` carry the Confluent `metadata` block verbatim as returned by the
/// registry: `tags` is keyed by schema path (e.g. `io.confluent.field.<name>`) with the list of
/// tags on that path. Each is populated when the registry response includes it.
#[derive(Debug, PartialEq)]
#[non_exhaustive]
pub struct AvroSchema {
    pub id: u32,
    pub raw: String,
    pub parsed: Schema,
    pub subject: Option<String>,
    pub version: Option<u32>,
    pub properties: Option<HashMap<String, String>>,
    pub tags: Option<HashMap<String, Vec<String>>>,
    /// The schema's UUID, as returned by Confluent Schema Registry 8.0+. `None` against an older
    /// registry. Used by the `_with_header_id` encode methods to build a [`crate::schema_registry_common::SchemaIdHeader`].
    pub guid: Option<String>,
}

/// A schema's named types resolved once and reused for every subsequent encode/decode of that
/// schema id, instead of redone from scratch on every call the way the now-deprecated
/// `to_avro_datum`/`from_avro_datum` free functions do internally (each builds a fresh
/// `GenericDatumReader`/`GenericDatumWriter`, which resolves the full schema tree into a
/// `ResolvedSchema` every time). See <https://github.com/gklijs/schema_registry_converter/issues/190>.
///
/// `schema` is `Box::leak`'d to get the `'static` borrow `ResolvedSchema` needs. That never gets
/// freed, but neither does the `Arc<AvroSchema>` this is resolved from -- `AvroEncoder`'s and
/// `AvroDecoder`'s own schema caches never evict a successfully-fetched entry either, so this
/// doesn't change the crate's existing "schemas we've seen stay resident for the process's
/// lifetime" behavior, just adds one more (much cheaper to reproduce, being just a resolved
/// lookup table rather than a freshly parsed/validated schema) copy alongside it.
#[derive(Debug)]
pub(crate) struct ResolvedContext {
    schema: &'static Schema,
    resolved: ResolvedSchema<'static>,
}

/// Per-`AvroEncoder`/`AvroDecoder`-instance cache for [`ResolvedContext`], keyed by schema id.
///
/// Deliberately *not* a single process-wide cache: a schema id is only unique within the schema
/// registry it came from, and this crate explicitly supports encoders/decoders pointed at
/// different registries coexisting in the same process (and, more mundanely, different tests in
/// this crate's own suite reusing the same small mock ids for unrelated schemas). A shared
/// global keyed on the bare id would silently hand back the wrong resolution for id collisions
/// like that -- caught by the test suite failing under `cargo test`'s default parallelism, even
/// though every individual affected test passed in isolation.
pub(crate) type ResolvedSchemaCache = DashMap<u32, Arc<ResolvedContext>>;

fn resolved_context(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
) -> Result<Arc<ResolvedContext>, SRCError> {
    match cache.entry(avro_schema.id) {
        Entry::Occupied(entry) => Ok(entry.get().clone()),
        Entry::Vacant(entry) => {
            let schema: &'static Schema = Box::leak(Box::new(avro_schema.parsed.clone()));
            let resolved = ResolvedSchema::try_from(schema).map_err(|e| {
                SRCError::non_retryable_with_cause(e, "Could not resolve Avro schema")
            })?;
            let context = Arc::new(ResolvedContext { schema, resolved });
            entry.insert(context.clone());
            Ok(context)
        }
    }
}

/// Decodes bytes into an apache_avro `Value` using the writer schema in `avro_schema`, reusing
/// its cached schema resolution (see [`resolved_context`]) rather than rebuilding it per call.
pub(crate) fn decode_bytes(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
    bytes: &[u8],
) -> Result<Value, SRCError> {
    let context = resolved_context(cache, avro_schema)?;
    let mut reader = Cursor::new(bytes);
    GenericDatumReader::builder(context.schema)
        .resolved_writer_schemata(context.resolved.clone())
        .build()
        .and_then(|r| r.read_value(&mut reader))
        .map_err(|e| {
            SRCError::non_retryable_with_cause(e, "Could not transform bytes using schema")
        })
}

#[derive(Debug, PartialEq)]
#[non_exhaustive]
pub struct DecodeResult {
    pub name: Option<Name>,
    pub value: Value,
}

#[derive(Debug, PartialEq)]
#[non_exhaustive]
pub struct DecodeResultWithSchema {
    pub name: Option<Name>,
    pub value: Value,
    pub schema: Arc<AvroSchema>,
}

/// The namespace of the named type `name`, defined by `schema`. In a name with dots everything
/// before the last one is the namespace, and the `namespace` attribute is ignored.
fn get_namespace<'a>(
    name: &'a str,
    schema: &'a Map<String, value::Value>,
    enclosing: Option<&'a str>,
) -> Option<&'a str> {
    match (name.rsplit_once('.'), schema.get("namespace")) {
        (Some((namespace, _)), _) => Some(namespace),
        (None, Some(namespace)) => namespace.as_str(),
        (None, None) => enclosing,
    }
    .filter(|n| !n.is_empty())
}

/// Puts the definition of a referenced schema at the first place that uses it. Avro allows a name
/// to be defined only once, so everything after that refers to it by its full name.
struct ReferenceReplacer {
    child: value::Value,
    full_name: String,
    defined: bool,
}

impl ReferenceReplacer {
    fn is_child(&self, name: &str, namespace: Option<&str>) -> bool {
        // Avro doesn't have names with a leading dot, but this crate has always accepted them.
        name.strip_prefix('.').unwrap_or(name) == self.full_name
            || namespace.is_some_and(|n| format!("{n}.{name}") == self.full_name)
    }

    fn replace(&mut self, schema: &mut value::Value, namespace: Option<&str>) {
        match schema {
            value::Value::String(name) if self.is_child(name, namespace) => {
                *schema = if self.defined {
                    value::Value::String(self.full_name.clone())
                } else {
                    self.child.clone()
                };
                self.defined = true;
            }
            value::Value::Array(schemas) => {
                for s in schemas {
                    self.replace(s, namespace);
                }
            }
            value::Value::Object(map) => {
                let mut namespace = namespace.map(String::from);
                // A field has a name too, but that isn't the name of a type.
                let is_named_type = matches!(
                    map.get("type").and_then(value::Value::as_str),
                    Some("record" | "error" | "enum" | "fixed")
                );
                if let (true, Some(name)) = (
                    is_named_type,
                    map.get("name").and_then(value::Value::as_str),
                ) {
                    namespace = get_namespace(name, map, namespace.as_deref()).map(String::from);
                    if self.is_child(name, namespace.as_deref()) {
                        if self.defined {
                            *schema = value::Value::String(self.full_name.clone());
                        }
                        self.defined = true;
                        return;
                    }
                }
                for key in ["type", "items", "values", "fields"] {
                    if let Some(s) = map.get_mut(key) {
                        self.replace(s, namespace.as_deref());
                    }
                }
            }
            _ => (),
        }
    }
}

pub(crate) fn replace_reference(mut parent: value::Value, child: value::Value) -> value::Value {
    let full_name = match child.get("name").and_then(value::Value::as_str) {
        Some(name) if name.contains('.') => name.to_string(),
        Some(name) => match child.get("namespace").and_then(value::Value::as_str) {
            Some(namespace) if !namespace.is_empty() => format!("{namespace}.{name}"),
            _ => name.to_string(),
        },
        None => return parent,
    };
    let mut replacer = ReferenceReplacer {
        child,
        full_name,
        defined: false,
    };
    replacer.replace(&mut parent, None);
    parent
}

/// Encodes `record` using the (cached, resolved) writer schema, without the confluent wire-format
/// prefix -- shared by both [`to_bytes`] (prefixed, the default wire format) and the raw variants
/// used by the `_with_header_id` encode methods, where the id/guid instead goes in a Kafka header.
/// See <https://github.com/gklijs/schema_registry_converter/issues/139>.
fn encode_value(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
    record: Value,
) -> Result<Vec<u8>, SRCError> {
    let context = resolved_context(cache, avro_schema)?;
    GenericDatumWriter::builder(context.schema)
        .resolved_schemata(context.resolved.clone())
        .build()
        .and_then(|writer| writer.write_value_to_vec(record))
        .map_err(|e| SRCError::non_retryable_with_cause(e, "Could not get Avro bytes"))
}

fn to_bytes(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
    record: Value,
) -> Result<Vec<u8>, SRCError> {
    encode_value(cache, avro_schema, record).map(|v| get_payload(avro_schema.id, v))
}

/// Using the schema with a vector of values the values will be correctly deserialized according to
/// the avro specification.
pub(crate) fn values_to_bytes(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
    values: Vec<(&str, Value)>,
) -> Result<Vec<u8>, SRCError> {
    to_bytes(
        cache,
        avro_schema,
        Value::from(build_record(avro_schema, values)?),
    )
}

/// Like [`values_to_bytes`], but without the confluent wire-format prefix -- used when the
/// schema id/guid is carried in a Kafka header instead. See
/// <https://github.com/gklijs/schema_registry_converter/issues/139>.
pub(crate) fn values_to_bytes_raw(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
    values: Vec<(&str, Value)>,
) -> Result<Vec<u8>, SRCError> {
    encode_value(
        cache,
        avro_schema,
        Value::from(build_record(avro_schema, values)?),
    )
}

fn build_record<'a>(
    avro_schema: &'a AvroSchema,
    values: Vec<(&str, Value)>,
) -> Result<Record<'a>, SRCError> {
    let mut record = match Record::new(&avro_schema.parsed) {
        Some(v) => v,
        None => {
            return Err(SRCError::new(
                "Could not create record from schema",
                None,
                false,
            ));
        }
    };
    for value in values {
        record.put(value.0, value.1)
    }
    Ok(record)
}

/// Serializes `item` directly against the (cached, resolved) writer schema using apache_avro's
/// schema-aware serde serializer (`write_ser_to_vec`), rather than the two-step path this used
/// to take: `to_value(item)` into an untyped intermediate `Value`, then a separate
/// `Value::resolve(&avro_schema.parsed)` pass to make it match the schema (picking union
/// variants, looking up named-type back-references, etc). For a schema with several fields
/// sharing the same named type, that `.resolve()` step alone dominates encode time -- measured
/// ~16x slower on a schema with 8 such fields than one with none, see
/// `benches/avro_bench.rs`'s `avro_encode_struct_cached_named_refs` vs
/// `avro_encode_struct_cached`. Writing directly still validates against the schema as it goes
/// (an unresolvable union variant or missing named type is still an error), it just never
/// allocates the untyped intermediate tree or makes a second pass over it. See
/// <https://github.com/gklijs/schema_registry_converter/issues/117>.
fn encode_item(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
    item: impl Serialize,
) -> Result<Vec<u8>, SRCError> {
    let context = resolved_context(cache, avro_schema)?;
    GenericDatumWriter::builder(context.schema)
        .resolved_schemata(context.resolved.clone())
        .build()
        .and_then(|writer| writer.write_ser_to_vec(&item))
        .map_err(|e| SRCError::non_retryable_with_cause(e, "Could not get Avro bytes"))
}

/// Using the schema with an item implementing serialize the item will be correctly deserialized
/// according to the avro specification.
pub(crate) fn item_to_bytes(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
    item: impl Serialize,
) -> Result<Vec<u8>, SRCError> {
    encode_item(cache, avro_schema, item).map(|v| get_payload(avro_schema.id, v))
}

/// Like [`item_to_bytes`], but without the confluent wire-format prefix -- used when the schema
/// id/guid is carried in a Kafka header instead. See
/// <https://github.com/gklijs/schema_registry_converter/issues/139>.
pub(crate) fn item_to_bytes_raw(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
    item: impl Serialize,
) -> Result<Vec<u8>, SRCError> {
    encode_item(cache, avro_schema, item)
}

pub(crate) fn record_to_bytes(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
    item: Value,
) -> Result<Vec<u8>, SRCError> {
    to_bytes(cache, avro_schema, item)
}

/// Like [`record_to_bytes`], but without the confluent wire-format prefix -- used when the schema
/// id/guid is carried in a Kafka header instead. See
/// <https://github.com/gklijs/schema_registry_converter/issues/139>.
pub(crate) fn record_to_bytes_raw(
    cache: &ResolvedSchemaCache,
    avro_schema: &AvroSchema,
    item: Value,
) -> Result<Vec<u8>, SRCError> {
    encode_value(cache, avro_schema, item)
}

pub(crate) fn get_name(schema: &Schema) -> Option<Name> {
    match schema {
        Schema::Record(schema) => Some(schema.name.clone()),
        _ => None,
    }
}

pub fn get_supplied_schema(schema: &Schema) -> SuppliedSchema {
    let name = match get_name(schema) {
        None => None,
        Some(n) => match n.namespace() {
            None => Some(n.name().to_string()),
            Some(ns) => Some(format!("{}.{}", ns, n.name())),
        },
    };
    SuppliedSchema {
        name,
        schema_type: SchemaType::Avro,
        schema: serde_json::to_string(schema).unwrap(),
        references: vec![],
        properties: None,
        tags: None,
    }
}

/// Like [`get_supplied_schema`], but for a type implementing `apache_avro`'s own
/// [`AvroSchema` trait](apache_avro::AvroSchema) -- most commonly via `#[derive(apache_avro::AvroSchema)]`
/// (needs apache_avro's `derive` feature) -- instead of an already-built [`Schema`]. Saves
/// hand-writing and maintaining the schema as a separate JSON string: the registered schema
/// always matches the exact shape apache_avro's own serializer will produce for `T`, so there's
/// nothing to drift out of sync with the struct.
///
/// Combine it with any of the `*WithSchema`
/// [`SubjectNameStrategy`](crate::schema_registry_common::SubjectNameStrategy) variants, which
/// already register the schema with the registry if it isn't there yet:
/// ```
/// use apache_avro::AvroSchema;
/// use serde::Serialize;
/// use schema_registry_converter::avro_common::get_supplied_schema_for;
/// use schema_registry_converter::schema_registry_common::SubjectNameStrategy;
///
/// #[derive(Serialize, AvroSchema)]
/// struct Heartbeat {
///     beat: i64,
/// }
///
/// let strategy = SubjectNameStrategy::RecordNameStrategyWithSchema(get_supplied_schema_for::<Heartbeat>());
/// ```
///
/// See <https://github.com/gklijs/schema_registry_converter/issues/111>.
pub fn get_supplied_schema_for<T: apache_avro::AvroSchema>() -> SuppliedSchema {
    get_supplied_schema(&T::get_schema())
}

#[cfg(test)]
mod tests {
    use apache_avro::Schema;
    use apache_avro::schema::ResolvedSchema;
    use apache_avro::types::Value;
    use dashmap::DashMap;
    use serde_json::json;

    use test_utils::{Atype, ConfirmAccountCreation, Heartbeat};

    use crate::avro_common::{
        AvroSchema, get_name, get_supplied_schema_for, replace_reference, values_to_bytes,
    };
    use crate::error::SRCError;
    use crate::schema_registry_common::SchemaType;

    /// Checks the result is a schema that can be used to encode and decode, which needs every name
    /// to be known, and defined only once.
    fn assert_replaced(
        parent: serde_json::Value,
        child: serde_json::Value,
        expected: serde_json::Value,
    ) {
        let replaced = replace_reference(parent, child);
        assert_eq!(expected, replaced);
        let schema = Schema::parse_str(&replaced.to_string()).unwrap();
        ResolvedSchema::try_from(&schema).unwrap();
    }

    fn inner() -> serde_json::Value {
        json!({"type": "record", "name": "Inner", "namespace": "a", "fields": [{"name": "x", "type": "int"}]})
    }

    fn outer(namespace: &str, fields: serde_json::Value) -> serde_json::Value {
        json!({"type": "record", "name": "Outer", "namespace": namespace, "fields": fields})
    }

    #[test]
    fn replace_reference_by_every_kind_of_name() {
        for (namespace, name) in [
            ("a", "Inner"),
            ("a", "a.Inner"),
            ("b", "a.Inner"),
            ("a", ".a.Inner"),
            ("b", ".a.Inner"),
        ] {
            assert_replaced(
                outer(namespace, json!([{"name": "i", "type": name}])),
                inner(),
                outer(namespace, json!([{"name": "i", "type": inner()}])),
            );
        }
    }

    #[test]
    fn replace_reference_keeps_the_same_name_in_another_namespace() {
        let parent = outer("b", json!([{"name": "i", "type": "Inner"}]));
        assert_eq!(parent, replace_reference(parent.clone(), inner()));
    }

    #[test]
    fn replace_reference_uses_the_closest_namespace() {
        let middle = |inner| json!({"type": "record", "name": "Middle", "namespace": "a", "fields": [{"name": "i", "type": inner}]});
        assert_replaced(
            outer("b", json!([{"name": "m", "type": middle(json!("Inner"))}])),
            inner(),
            outer("b", json!([{"name": "m", "type": middle(inner())}])),
        );
    }

    #[test]
    fn replace_reference_defines_a_type_once() {
        assert_replaced(
            outer(
                "a",
                json!([
                    {"name": "i", "type": "Inner"},
                    {"name": "j", "type": ["null", ".a.Inner"]},
                    {"name": "k", "type": {"type": "array", "items": "a.Inner"}},
                    {"name": "l", "type": {"type": "map", "values": "Inner"}},
                ]),
            ),
            inner(),
            outer(
                "a",
                json!([
                    {"name": "i", "type": inner()},
                    {"name": "j", "type": ["null", "a.Inner"]},
                    {"name": "k", "type": {"type": "array", "items": "a.Inner"}},
                    {"name": "l", "type": {"type": "map", "values": "a.Inner"}},
                ]),
            ),
        );
    }

    #[test]
    fn replace_reference_moves_a_definition_to_the_first_use() {
        assert_replaced(
            outer(
                "a",
                json!([{"name": "i", "type": "Inner"}, {"name": "j", "type": inner()}]),
            ),
            inner(),
            outer(
                "a",
                json!([{"name": "i", "type": inner()}, {"name": "j", "type": "a.Inner"}]),
            ),
        );
        let replaced = outer("a", json!([{"name": "i", "type": inner()}]));
        assert_replaced(replaced.clone(), inner(), replaced);
    }

    #[test]
    fn replace_reference_without_a_namespace_attribute() {
        let fields = json!([{"name": "x", "type": "int"}]);
        let short = json!({"type": "record", "name": "Inner", "fields": fields});
        let full = json!({"type": "record", "name": "a.Inner", "fields": fields});
        for (child, name) in [(short, "Inner"), (full, "a.Inner")] {
            assert_replaced(
                json!({"type": "record", "name": "Outer", "fields": [{"name": "i", "type": name}, {"name": "j", "type": name}]}),
                child.clone(),
                json!({"type": "record", "name": "Outer", "fields": [{"name": "i", "type": child}, {"name": "j", "type": name}]}),
            );
        }
    }

    #[test]
    fn replace_reference_only_replaces_types() {
        assert_replaced(
            outer(
                "a",
                json!([{"name": "Inner", "type": "Inner"}, {"name": "s", "type": "string", "doc": "a.Inner", "default": "Inner"}]),
            ),
            inner(),
            outer(
                "a",
                json!([{"name": "Inner", "type": inner()}, {"name": "s", "type": "string", "doc": "a.Inner", "default": "Inner"}]),
            ),
        );
    }

    #[test]
    fn get_supplied_schema_for_matches_derived_schema() {
        // See https://github.com/gklijs/schema_registry_converter/issues/111.
        #[derive(serde::Serialize, apache_avro::AvroSchema)]
        struct SimpleRecord {
            #[allow(dead_code)]
            count: i64,
        }

        let supplied = get_supplied_schema_for::<SimpleRecord>();
        assert_eq!(supplied.schema_type, SchemaType::Avro);
        assert!(supplied.references.is_empty());
        assert!(supplied.properties.is_none());
        assert!(supplied.tags.is_none());

        // The registered JSON must round-trip into a schema apache_avro itself considers the
        // same record `SimpleRecord::get_schema()` produces -- otherwise the registered schema
        // and the data this crate would actually send could disagree.
        let parsed = Schema::parse_str(&supplied.schema)
            .expect("get_supplied_schema_for's output must be valid Avro schema JSON");
        let derived = <SimpleRecord as apache_avro::AvroSchema>::get_schema();
        assert_eq!(get_name(&parsed), get_name(&derived));
        assert_eq!(supplied.name, get_name(&derived).map(|n| n.fullname(None)));
    }

    #[test]
    fn to_bytes_no_record() {
        let schema = AvroSchema {
            id: 5,
            raw: "".to_string(),
            parsed: Schema::Boolean,
            subject: None,
            version: None,
            properties: None,
            tags: None,
            guid: None,
        };
        let result = values_to_bytes(&DashMap::new(), &schema, vec![("beat", Value::Long(3))]);
        assert_eq!(
            result,
            Err(SRCError::new(
                "Could not create record from schema",
                None,
                false,
            ))
        )
    }

    #[test]
    fn to_bytes_no_transfer_wrong() {
        let schema = AvroSchema {
            id: 5,
            raw: String::from(r#"{"type":"record","name":"Name","namespace":"nl.openweb.data","fields":[{"name":"name","type":"string","avro.java.string":"String"}]}"#),
            parsed: Schema::parse_str(r#"{"type":"record","name":"Name","namespace":"nl.openweb.data","fields":[{"name":"name","type":"string","avro.java.string":"String"}]}"#).unwrap(),
            subject: None,
            version: None,
            properties: None,
            tags: None,
            guid: None,
        };
        let err =
            values_to_bytes(&DashMap::new(), &schema, vec![("beat", Value::Long(3))]).unwrap_err();
        assert_eq!(err.error, "Could not get Avro bytes")
    }

    #[test]
    fn item_to_bytes_no_tranfer_wrong() {
        let schema = AvroSchema {
            id: 5,
            raw: String::from(
                r#"{"type":"record","name":"Name","namespace":"nl.openweb.data","fields":[{"name":"name","type":"string","avro.java.string":"String"}]}"#,
            ),
            parsed: Schema::parse_str(
                r#"{"type":"record","name":"Name","namespace":"nl.openweb.data","fields":[{"name":"name","type":"string","avro.java.string":"String"}]}"#,
            ).unwrap(),
            subject: None,
            version: None,
            properties: None,
            tags: None,
            guid: None,
        };
        let err =
            crate::avro_common::item_to_bytes(&DashMap::new(), &schema, Heartbeat { beat: 3 })
                .unwrap_err();
        assert_eq!(err.error, "Could not get Avro bytes")
    }

    #[test]
    fn item_to_bytes_still_broken() {
        let schema = AvroSchema {
            id: 6,
            raw: String::from(
                r#"{"type":"record","name":"ConfirmAccountCreation","namespace":"nl.openweb.data","fields":[{"name":"id","type":{"type":"fixed","name":"Uuid","size":16}},{"name":"a_type","type":{"type":"enum","name":"Atype","symbols":["AUTO","MANUAL"]}}]}"#,
            ),
            parsed: Schema::parse_str(
                r#"{"type":"record","name":"ConfirmAccountCreation","namespace":"nl.openweb.data","fields":[{"name":"id","type":{"type":"fixed","name":"Uuid","size":16}},{"name":"a_type","type":{"type":"enum","name":"Atype","symbols":["AUTO","MANUAL"]}}]}"#,
            ).unwrap(),
            subject: None,
            version: None,
            properties: None,
            tags: None,
            guid: None,
        };
        let item = ConfirmAccountCreation {
            id: [
                204, 240, 237, 74, 227, 188, 75, 46, 183, 163, 122, 214, 178, 72, 118, 162,
            ],
            a_type: Atype::Manual,
        };
        let err = crate::avro_common::item_to_bytes(&DashMap::new(), &schema, item).unwrap_err();
        assert_eq!(err.error, "Could not get Avro bytes")
    }
}
