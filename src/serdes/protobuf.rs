use crate::DESCRIPTOR_POOL;
use crate::rest::models::{Kind, Mode, Phase};
use crate::rest::models::{Schema, SchemaReference};
use crate::rest::schema_registry_client::Client;
use crate::serdes::config::{DeserializerConfig, SerializerConfig};
use crate::serdes::rule_registry::RuleRegistry;
use crate::serdes::serde::SerdeError::Serialization;
use crate::serdes::serde::{
    BaseDeserializer, BaseSerializer, FALLBACK_TYPE_CONFIG, FieldTransformer, FieldType,
    KAFKA_CLUSTER_ID_CONFIG, RuleContext, SchemaId, Serde, SerdeError, SerdeFormat, SerdeSchema,
    SerdeType, SerdeValue, SerializationContext, SubjectCacheKey, SubjectNameStrategyType,
    VARIANT_TYPE_NAME, get_executor, get_executors, load_associated_subject,
    parse_subject_name_strategy_type, topic_name_strategy,
};
use crate::serdes::validation_rule::{
    ValidationRule, ValidationRuleError, ValidationRuleExecutor, ValidationRulesExecution,
    append_validation_path, evaluate_validation_rule, raise_validation_violations,
};
use async_recursion::async_recursion;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use dashmap::DashMap;
use futures::future::FutureExt;
use prost::{Message, bytes};
use prost_reflect::prost_types::{DescriptorProto, FileDescriptorProto};
use prost_reflect::{
    DescriptorPool, DynamicMessage, FieldDescriptor, FileDescriptor, MapKey, MessageDescriptor,
    ReflectMessage, SerializeOptions, Value,
};
use prost_types::FileDescriptorSet;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufReader, Cursor};
use std::sync::{Arc, LazyLock, RwLock};

pub mod confluent {
    include!("../codegen/confluent.rs");
    pub mod r#type {
        include!("../codegen/confluent.r#type.rs");
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ProtobufSerde {
    parsed_schemas: DashMap<Schema, (FileDescriptor, DescriptorPool)>,
    subject_cache: DashMap<SubjectCacheKey, Option<String>>,
}

#[derive(Clone)]
pub struct ProtobufSerializer<'a, T: Client> {
    reference_subject_name_strategy: ReferenceSubjectNameStrategy,
    base: BaseSerializer<'a, T>,
    serde: ProtobufSerde,
    subject_name_strategy_type: SubjectNameStrategyType,
}

impl<'a, T: Client> std::fmt::Debug for ProtobufSerializer<'a, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProtobufSerializer")
            .field("reference_subject_name_strategy", &"<function>")
            .field("serde", &self.serde)
            .field(
                "subject_name_strategy_type",
                &self.subject_name_strategy_type,
            )
            .finish_non_exhaustive()
    }
}

pub type ReferenceSubjectNameStrategy = fn(ref_name: &str, serde_type: &SerdeType) -> String;

pub fn default_reference_subject_name_strategy(ref_name: &str, serde_type: &SerdeType) -> String {
    ref_name.to_string()
}

impl<'a, T: Client + Sync> ProtobufSerializer<'a, T> {
    pub fn new(
        client: &'a T,
        rule_registry: Option<RuleRegistry>,
        serializer_config: SerializerConfig,
    ) -> Result<ProtobufSerializer<'a, T>, SerdeError> {
        Self::with_reference_subject_name_strategy(
            client,
            default_reference_subject_name_strategy,
            rule_registry,
            serializer_config,
        )
    }

    pub fn with_reference_subject_name_strategy(
        client: &'a T,
        reference_subject_name_strategy: ReferenceSubjectNameStrategy,
        rule_registry: Option<RuleRegistry>,
        serializer_config: SerializerConfig,
    ) -> Result<ProtobufSerializer<'a, T>, SerdeError> {
        for executor in get_executors(rule_registry.as_ref()) {
            executor.configure(client.config(), &serializer_config.rule_config)?;
        }
        Ok(ProtobufSerializer {
            reference_subject_name_strategy,
            base: BaseSerializer::new(Serde::new(client, rule_registry), serializer_config.clone()),
            serde: ProtobufSerde {
                parsed_schemas: DashMap::new(),
                subject_cache: DashMap::new(),
            },
            subject_name_strategy_type: serializer_config.subject_name_strategy_type,
        })
    }

    pub async fn serialize_with_file_desc_set<M: Message>(
        &self,
        ctx: &SerializationContext,
        value: &M,
        message_type_name: &str,
        fds: FileDescriptorSet,
    ) -> Result<Vec<u8>, SerdeError> {
        let pool = DescriptorPool::from_file_descriptor_set(fds)?;
        let md = pool
            .get_message_by_name(message_type_name)
            .ok_or(Serialization(format!(
                "message descriptor {message_type_name} not found"
            )))?;
        self.serialize_with_message_desc(ctx, value, &md).await
    }

    pub async fn serialize<M: ReflectMessage>(
        &self,
        ctx: &SerializationContext,
        value: &M,
    ) -> Result<Vec<u8>, SerdeError> {
        self.serialize_with_message_desc(ctx, value, &value.descriptor())
            .await
    }

    pub async fn serialize_with_message_desc<M: Message>(
        &self,
        ctx: &SerializationContext,
        value: &M,
        md: &MessageDescriptor,
    ) -> Result<Vec<u8>, SerdeError> {
        // TODO pass schema (instead of None) to strategy later for Record/TopicRecord strategies
        let subject = self.get_subject(&ctx.topic, &ctx.serde_type, None).await?;
        let latest_schema = if let Some(ref subj) = subject {
            self.base
                .serde
                .get_reader_schema(subj, Some("serialized"), &self.base.config.use_schema)
                .await?
        } else {
            None
        };
        let subject = subject.ok_or_else(|| {
            Serialization("Could not determine subject for serialization".to_string())
        })?;

        let mut schema_id;
        if let Some(ref schema) = latest_schema {
            schema_id = SchemaId::new(SerdeFormat::Protobuf, schema.id, schema.guid.clone(), None)?;
        } else {
            let references = self.resolve_dependencies(ctx, &md.parent_file()).await?;
            let schema = Schema {
                schema_type: Some("PROTOBUF".to_string()),
                references: Some(references),
                metadata: None,
                rule_set: None,
                schema: schema_to_str(&md.parent_file())?,
            };
            if self.base.config.auto_register_schemas {
                let rs = self
                    .base
                    .serde
                    .client
                    .register_schema(&subject, &schema, self.base.config.normalize_schemas)
                    .await?;
                schema_id = SchemaId::new(SerdeFormat::Protobuf, rs.id, rs.guid.clone(), None)?;
            } else {
                let rs = self
                    .base
                    .serde
                    .client
                    .get_by_schema(&subject, &schema, self.base.config.normalize_schemas, false)
                    .await?;
                schema_id = SchemaId::new(SerdeFormat::Protobuf, rs.id, rs.guid.clone(), None)?;
            }
        }

        let fd;
        let pool;
        let mut encoded_bytes = Vec::new();
        if let Some(ref latest_schema) = latest_schema {
            let schema = latest_schema.to_schema();
            (fd, pool) = self.get_parsed_schema(&schema).await?;
            let field_transformer: FieldTransformer =
                Box::new(|ctx, value| transform_fields(ctx, value).boxed());
            let mut msg = DynamicMessage::new(md.clone());
            msg.transcode_from(value)?;
            if self
                .base
                .validation_enabled(Some(ValidationRulesExecution::BeforeDomainRules))
            {
                self.validate_inline_rules(Some(&fd), md, &msg)?;
            }
            let serde_value = self
                .base
                .serde
                .execute_rules(
                    ctx,
                    &subject,
                    Mode::Write,
                    None,
                    Some(&schema),
                    Some(&SerdeSchema::Protobuf(fd.clone())),
                    &SerdeValue::Protobuf(Value::Message(msg)),
                    Some(Arc::new(field_transformer)),
                )
                .await?;
            msg = match serde_value {
                SerdeValue::Protobuf(Value::Message(msg)) => msg,
                _ => return Err(Serialization("unexpected serde value".to_string())),
            };
            if self
                .base
                .validation_enabled(Some(ValidationRulesExecution::AfterDomainRules))
            {
                self.validate_inline_rules(Some(&fd), md, &msg)?;
            }
            msg.encode(&mut encoded_bytes)?;
            if let Some(ref rule_set) = schema.rule_set
                && rule_set.encoding_rules.is_some()
            {
                encoded_bytes = self
                    .base
                    .serde
                    .execute_rules_with_phase(
                        ctx,
                        &subject,
                        Phase::Encoding,
                        Mode::Write,
                        None,
                        Some(&schema),
                        None,
                        &SerdeValue::new_bytes(SerdeFormat::Protobuf, &encoded_bytes),
                        None,
                    )
                    .await?
                    .as_bytes();
            }
        } else {
            // No domain rules run on this path, so there is a single validation point
            // regardless of the configured phase.
            if self.base.validation_enabled(None) {
                let mut msg = DynamicMessage::new(md.clone());
                msg.transcode_from(value)?;
                // No registry schema on this path, so the local descriptor is all there is.
                self.validate_inline_rules(None, md, &msg)?;
            }
            value.encode(&mut encoded_bytes)?;
        }

        schema_id.message_indexes = Some(self.to_index_array(md)?);
        let id_ser = self.base.config.schema_id_serializer;
        id_ser(&encoded_bytes, ctx, &schema_id)
    }

    /// Evaluates the message's inline validation rules, returning a single error listing
    /// every violation found.
    ///
    /// When a schema was selected from the registry, its descriptor is the one carrying the
    /// rules — the producer's locally generated descriptor may predate them — so resolve
    /// the message there and validate against it. Mirrors what the field transformer does
    /// for domain rules.
    fn validate_inline_rules(
        &self,
        fd: Option<&FileDescriptor>,
        md: &MessageDescriptor,
        msg: &DynamicMessage,
    ) -> Result<(), SerdeError> {
        let executor = self.base.validation_executor()?;
        let mut schema_msg = None;
        let mut schema_md = None;
        if let Some(fd) = fd
            && let Some(desc) = fd.parent_pool().get_message_by_name(md.full_name())
        {
            // The walk is driven by the caller's message throughout: it decides which fields
            // exist, which are absent, and what the values are. A rule that binds `this` to a
            // message needs one more thing - a view of that message in the schema's terms,
            // since a rule's CEL environment is built from the schema and `this.renamed`
            // cannot read a field the caller's type calls something else. Protobuf pairs
            // fields by number on the wire, so re-reading the message through the registered
            // descriptor produces exactly that view.
            //
            // Whether that is needed is decided once per descriptor pair (see
            // needs_schema_view) rather than per record. A type describing the same fields as
            // the registered schema skips it entirely, even though the two descriptors are
            // distinct. A type that has fallen behind the schema does not: under
            // use.latest.version the schema may declare a field the type has never heard of,
            // and a rule that binds `this` can read the schema's default for it, so those
            // producers re-read every record. That cost is the price of evaluating rules in
            // the schema's terms, not an accident.
            if needs_schema_view(&desc, md) {
                let mut transcoded = DynamicMessage::new(desc.clone());
                transcoded.transcode_from(msg)?;
                schema_msg = Some(transcoded);
            }
            schema_md = Some(desc);
        }
        raise_validation_violations(validate_message(
            executor.as_ref(),
            schema_md.as_ref().unwrap_or(md),
            msg,
            schema_msg.as_ref(),
            self.base.config.validation_rules_fail_fast,
        ))
    }

    #[async_recursion]
    async fn resolve_dependencies(
        &self,
        ctx: &SerializationContext,
        file_desc: &FileDescriptor,
    ) -> Result<Vec<SchemaReference>, SerdeError> {
        let mut references = Vec::new();
        for dep in file_desc.dependencies() {
            if is_builtin(dep.name()) {
                continue;
            }
            let dep_refs = self.resolve_dependencies(ctx, &dep).await?;
            let strategy = self.reference_subject_name_strategy;
            let subject = strategy(dep.name(), &ctx.serde_type);
            let schema = Schema {
                schema_type: Some("PROTOBUF".to_string()),
                references: Some(dep_refs),
                metadata: None,
                rule_set: None,
                schema: schema_to_str(&dep)?,
            };
            if self.base.config.auto_register_schemas {
                self.base
                    .serde
                    .client
                    .register_schema(&subject, &schema, self.base.config.normalize_schemas)
                    .await?;
            }

            let reference = self
                .base
                .serde
                .client
                .get_by_schema(&subject, &schema, self.base.config.normalize_schemas, false)
                .await?;
            references.push(SchemaReference {
                name: Some(dep.name().to_string()),
                subject: Some(subject),
                version: reference.version,
            });
        }
        Ok(references)
    }

    fn to_index_array(&self, desc: &MessageDescriptor) -> Result<Vec<i32>, SerdeError> {
        let mut msg_idx = VecDeque::new();

        // Walk the nested MessageDescriptor tree up to the root.
        let mut previous = desc.clone();
        let mut current = previous;
        let mut found = false;
        while current.parent_message().is_some() {
            previous = current;
            current = previous
                .parent_message()
                .ok_or(Serialization("parent message not found".to_string()))?;
            for (idx, node) in current.child_messages().enumerate() {
                if node == previous {
                    msg_idx.push_front(idx as i32);
                    found = true;
                    break;
                }
            }
            if !found {
                return Err(Serialization(
                    "nested MessageDescriptor not found".to_string(),
                ));
            }
        }

        // Add the index of the root MessageDescriptor in the FileDescriptor.
        found = false;
        for (idx, node) in current.parent_file().messages().enumerate() {
            if node == current {
                msg_idx.push_front(idx as i32);
                found = true;
                break;
            }
        }
        if !found {
            return Err(Serialization(
                "MessageDescriptor not found in file".to_string(),
            ));
        }
        Ok(msg_idx.into_iter().collect())
    }

    async fn get_parsed_schema(
        &self,
        schema: &Schema,
    ) -> Result<(FileDescriptor, DescriptorPool), SerdeError> {
        let result = self.serde.parsed_schemas.get(schema);
        if let Some((parsed_schema, pool)) = result.as_deref() {
            return Ok((parsed_schema.clone(), pool.clone()));
        }
        // Get a copy of the global descriptor pool with the Google well-known types.
        let mut pool = DESCRIPTOR_POOL.clone();
        resolve_named_schema(
            schema,
            self.base.serde.client,
            &mut pool,
            &mut HashSet::new(),
        )
        .await?;
        let fd_proto = str_to_proto(&mut pool, "default", &schema.schema)?;
        self.serde
            .parsed_schemas
            .insert(schema.clone(), (fd_proto.clone(), pool.clone()));
        Ok((fd_proto, pool))
    }

    pub async fn get_record_name(&self, schema: &Schema) -> Result<String, SerdeError> {
        let (file_descriptor, _) = self.get_parsed_schema(schema).await?;
        file_descriptor
            .messages()
            .next()
            .map(|m| m.full_name().to_string())
            .ok_or_else(|| {
                Serialization("Could not find message name in protobuf schema".to_string())
            })
    }

    async fn get_subject(
        &self,
        topic: &str,
        serde_type: &SerdeType,
        schema: Option<&Schema>,
    ) -> Result<Option<String>, SerdeError> {
        self.get_subject_for_type(self.subject_name_strategy_type, topic, serde_type, schema)
            .await
    }

    #[async_recursion]
    async fn get_subject_for_type(
        &self,
        strategy_type: SubjectNameStrategyType,
        topic: &str,
        serde_type: &SerdeType,
        schema: Option<&Schema>,
    ) -> Result<Option<String>, SerdeError> {
        match strategy_type {
            SubjectNameStrategyType::Record => {
                if let Some(schema) = schema {
                    Ok(Some(self.get_record_name(schema).await?))
                } else {
                    Ok(None)
                }
            }
            SubjectNameStrategyType::TopicRecord => {
                if let Some(schema) = schema {
                    let name = self.get_record_name(schema).await?;
                    Ok(Some(format!("{topic}-{name}")))
                } else {
                    Ok(None)
                }
            }
            SubjectNameStrategyType::Associated => {
                match load_associated_subject(
                    self.base.serde.client,
                    &self.serde.subject_cache,
                    &self.base.config.strategy_config,
                    topic,
                    serde_type,
                    schema,
                )
                .await?
                {
                    Some(s) => Ok(Some(s)),
                    None => {
                        let fallback_type = self
                            .base
                            .config
                            .strategy_config
                            .get(FALLBACK_TYPE_CONFIG)
                            .map(|s| parse_subject_name_strategy_type(s))
                            .transpose()?
                            .unwrap_or(SubjectNameStrategyType::Topic);
                        match fallback_type {
                            SubjectNameStrategyType::None | SubjectNameStrategyType::Associated => {
                                Ok(None)
                            }
                            other => {
                                self.get_subject_for_type(other, topic, serde_type, schema)
                                    .await
                            }
                        }
                    }
                }
            }
            _ => Ok(Some(
                topic_name_strategy(topic, serde_type, schema).unwrap(),
            )),
        }
    }

    fn close(&mut self) {}
}

fn schema_to_str(fd: &FileDescriptor) -> Result<String, SerdeError> {
    let mut buf = Vec::new();
    fd.encode(&mut buf)?;
    Ok(BASE64_STANDARD.encode(&buf))
}

fn str_to_proto(
    pool: &mut DescriptorPool,
    name: &str,
    s: &str,
) -> Result<FileDescriptor, SerdeError> {
    let result = BASE64_STANDARD.decode(s).map_err(|e| {
        Serialization(format!(
            "failed to decode base64 schema string for {name}: {e}"
        ))
    });
    decode_file_descriptor_proto_with_name(pool, name, result.unwrap())?;
    pool.get_file_by_name(name)
        .ok_or(Serialization("file descriptor not found".to_string()))
}

// See https://github.com/andrewhickman/prost-reflect/issues/152 and
// https://github.com/protocolbuffers/protobuf/issues/9257
fn decode_file_descriptor_proto_with_name(
    pool: &mut DescriptorPool,
    name: &str,
    mut bytes: Vec<u8>,
) -> Result<(), SerdeError> {
    FileDescriptorProto {
        name: Some(name.to_owned()),
        ..Default::default()
    }
    .encode(&mut bytes)?;
    pool.decode_file_descriptor_proto(bytes.as_slice())?;
    Ok(())
}

async fn transform_fields(
    ctx: &mut RuleContext,
    value: &SerdeValue,
) -> Result<SerdeValue, SerdeError> {
    if let Some(SerdeSchema::Protobuf(s)) = ctx.parsed_target.clone()
        && let SerdeValue::Protobuf(v) = value
        && let Value::Message(message) = v
    {
        let pool = s.parent_pool();
        let desc = pool
            .get_message_by_name(message.descriptor().full_name())
            .ok_or(Serialization(format!(
                "message descriptor {} not found",
                message.descriptor().full_name()
            )))?;
        let value = transform(ctx, &desc, v).await?;
        return Ok(SerdeValue::Protobuf(value));
    }
    Ok(value.clone())
}

#[derive(Clone)]
pub struct ProtobufDeserializer<'a, T: Client> {
    base: BaseDeserializer<'a, T>,
    serde: ProtobufSerde,
    subject_name_strategy_type: SubjectNameStrategyType,
}

impl<'a, T: Client> std::fmt::Debug for ProtobufDeserializer<'a, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProtobufDeserializer")
            .field("serde", &self.serde)
            .field(
                "subject_name_strategy_type",
                &self.subject_name_strategy_type,
            )
            .finish_non_exhaustive()
    }
}

impl<'a, T: Client + Sync> ProtobufDeserializer<'a, T> {
    pub fn new(
        client: &'a T,
        rule_registry: Option<RuleRegistry>,
        deserializer_config: DeserializerConfig,
    ) -> Result<ProtobufDeserializer<'a, T>, SerdeError> {
        for executor in get_executors(rule_registry.as_ref()) {
            executor.configure(client.config(), &deserializer_config.rule_config)?;
        }
        Ok(ProtobufDeserializer {
            base: BaseDeserializer::new(
                Serde::new(client, rule_registry),
                deserializer_config.clone(),
            ),
            serde: ProtobufSerde {
                parsed_schemas: DashMap::new(),
                subject_cache: DashMap::new(),
            },
            subject_name_strategy_type: deserializer_config.subject_name_strategy_type,
        })
    }

    pub async fn deserialize<M: Message + Default>(
        &self,
        ctx: &SerializationContext,
        data: &[u8],
    ) -> Result<M, SerdeError> {
        // Get initial subject using configured subject name strategy (without schema)
        let initial_subject = self
            .get_subject(&ctx.topic, &ctx.serde_type, None)
            .await
            .ok()
            .flatten();
        let mut latest_schema = None;

        // Try to get reader schema with initial subject
        if let Some(ref init_subj) = initial_subject {
            latest_schema = self
                .base
                .serde
                .get_reader_schema(init_subj, Some("serialized"), &self.base.config.use_schema)
                .await
                .ok()
                .flatten();
        }

        let mut schema_id = SchemaId::new(SerdeFormat::Protobuf, None, None, None)?;
        let id_deser = self.base.config.schema_id_deserializer;
        let bytes_read = id_deser(data, ctx, &mut schema_id)?;
        let msg_index = schema_id.message_indexes.clone().unwrap_or_default();
        let mut data = &data[bytes_read..];

        let writer_schema_raw = self
            .base
            .get_writer_schema(&schema_id, initial_subject.as_deref(), Some("serialized"))
            .await?;
        let (writer_schema, mut pool) = self.get_parsed_schema(&writer_schema_raw).await?;
        let writer_desc = self.get_message_desc(&pool, &writer_schema, &msg_index)?;

        // Recompute subject with writer schema (needed for Record/TopicRecord strategies)
        let subject = self
            .get_subject(&ctx.topic, &ctx.serde_type, Some(&writer_schema_raw))
            .await?;

        // If subject changed, try to get reader schema again
        if subject != initial_subject {
            if let Some(ref subj) = subject {
                if let Ok(Some(schema)) = self
                    .base
                    .serde
                    .get_reader_schema(subj, Some("serialized"), &self.base.config.use_schema)
                    .await
                {
                    latest_schema = Some(schema);
                }
            }
        }

        let subject = subject.ok_or_else(|| {
            Serialization("Could not determine subject for deserialization".to_string())
        })?;
        let serde_value;
        if let Some(ref rule_set) = writer_schema_raw.rule_set
            && rule_set.encoding_rules.is_some()
        {
            serde_value = self
                .base
                .serde
                .execute_rules_with_phase(
                    ctx,
                    &subject,
                    Phase::Encoding,
                    Mode::Read,
                    None,
                    Some(&writer_schema_raw),
                    None,
                    &SerdeValue::new_bytes(SerdeFormat::Protobuf, data),
                    None,
                )
                .await?
                .as_bytes();
            data = &serde_value;
        }

        let migrations;
        let reader_schema_raw;
        let reader_schema;
        if let Some(ref latest_schema) = latest_schema {
            migrations = self
                .base
                .serde
                .get_migrations(&subject, &writer_schema_raw, latest_schema, None)
                .await?;
            reader_schema_raw = latest_schema.to_schema();
            (reader_schema, pool) = self.get_parsed_schema(&reader_schema_raw).await?;
        } else {
            migrations = Vec::new();
            reader_schema_raw = writer_schema_raw.clone();
            reader_schema = writer_schema.clone();
        }

        // Initialize reader desc to first message in file
        let mut reader_desc = self.get_message_desc(&pool, &reader_schema, &[0i32])?;
        // Attempt to find a reader desc with the same name as the writer
        reader_desc = pool
            .get_message_by_name(writer_desc.full_name())
            .unwrap_or(reader_desc);

        let mut msg: DynamicMessage;
        if !migrations.is_empty() {
            let reader = Cursor::new(data);
            msg = DynamicMessage::decode(writer_desc, reader)?;
            let mut serializer = serde_json::Serializer::new(vec![]);
            let options = SerializeOptions::new().skip_default_fields(false);
            msg.serialize_with_options(&mut serializer, &options)?;
            let json: serde_json::Value = serde_json::from_slice(&serializer.into_inner())?;
            let mut serde_value = SerdeValue::Json(json);
            serde_value = self
                .base
                .serde
                .execute_migrations(ctx, &subject, &migrations, &serde_value)
                .await?;
            let json_str = match serde_value {
                SerdeValue::Json(v) => serde_json::to_string(&v)?,
                _ => return Err(Serialization("unexpected serde value".to_string())),
            };
            let mut deserializer = serde_json::de::Deserializer::from_str(&json_str);
            msg = DynamicMessage::deserialize(reader_desc, &mut deserializer)?;
            deserializer.end()?;
        } else {
            let mut reader = Cursor::new(&data);
            msg = DynamicMessage::decode(reader_desc, &mut reader)?;
        }

        let field_transformer: FieldTransformer =
            Box::new(|ctx, value| transform_fields(ctx, value).boxed());
        let serde_value = self
            .base
            .serde
            .execute_rules(
                ctx,
                &subject,
                Mode::Read,
                None,
                Some(&reader_schema_raw),
                Some(&SerdeSchema::Protobuf(reader_schema.clone())),
                &SerdeValue::Protobuf(Value::Message(msg)),
                Some(Arc::new(field_transformer)),
            )
            .await?;
        msg = match serde_value {
            SerdeValue::Protobuf(Value::Message(msg)) => msg,
            _ => return Err(Serialization("unexpected serde value".to_string())),
        };

        let result: M = msg.transcode_to()?;
        Ok(result)
    }

    fn get_message_desc(
        &self,
        pool: &DescriptorPool,
        fd: &FileDescriptor,
        msg_index: &[i32],
    ) -> Result<MessageDescriptor, SerdeError> {
        let file_desc_proto = fd.file_descriptor_proto();
        let (full_name, desc_proto) =
            self.get_message_desc_proto_file("", file_desc_proto, msg_index)?;
        let package = file_desc_proto.package.clone().unwrap_or_default();
        let qualified_name = if package.is_empty() {
            full_name
        } else {
            package + "." + &full_name
        };
        let msg = pool
            .get_message_by_name(&qualified_name)
            .ok_or(Serialization(format!(
                "message descriptor {qualified_name} not found"
            )))?;
        Ok(msg)
    }

    fn get_message_desc_proto_file(
        &self,
        path: &str,
        desc: &FileDescriptorProto,
        msg_index: &[i32],
    ) -> Result<(String, DescriptorProto), SerdeError> {
        let index = msg_index[0] as usize;
        let msg = desc.message_type.get(index).ok_or(Serialization(format!(
            "message descriptor not found at index {index}"
        )))?;
        let name = msg.name.clone().unwrap_or(String::new());
        let path = if !path.is_empty() && !name.is_empty() {
            path.to_string() + "." + &name
        } else {
            name
        };
        if msg_index.len() == 1 {
            Ok((path, msg.clone()))
        } else {
            self.get_message_desc_proto_nested(&path, msg, &msg_index[1..])
        }
    }

    fn get_message_desc_proto_nested(
        &self,
        path: &str,
        desc: &DescriptorProto,
        msg_index: &[i32],
    ) -> Result<(String, DescriptorProto), SerdeError> {
        let index = msg_index[0] as usize;
        let msg = desc.nested_type.get(index).ok_or(Serialization(format!(
            "message descriptor not found at index {index}"
        )))?;
        let name = msg.name.clone().unwrap_or(String::new());
        let path = if !path.is_empty() && !name.is_empty() {
            path.to_string() + "." + &name
        } else {
            name
        };
        if msg_index.len() == 1 {
            Ok((path, msg.clone()))
        } else {
            self.get_message_desc_proto_nested(&path, msg, &msg_index[1..])
        }
    }

    async fn get_parsed_schema(
        &self,
        schema: &Schema,
    ) -> Result<(FileDescriptor, DescriptorPool), SerdeError> {
        let result = self.serde.parsed_schemas.get(schema);
        if let Some((parsed_schema, pool)) = result.as_deref() {
            return Ok((parsed_schema.clone(), pool.clone()));
        }
        // Get a copy of the global descriptor pool with the Google well-known types.
        let mut pool = DESCRIPTOR_POOL.clone();
        resolve_named_schema(
            schema,
            self.base.serde.client,
            &mut pool,
            &mut HashSet::new(),
        )
        .await?;
        let fd_proto = str_to_proto(&mut pool, "default", &schema.schema)?;
        self.serde
            .parsed_schemas
            .insert(schema.clone(), (fd_proto.clone(), pool.clone()));
        Ok((fd_proto, pool))
    }

    pub async fn get_record_name(&self, schema: &Schema) -> Result<String, SerdeError> {
        let (file_descriptor, _) = self.get_parsed_schema(schema).await?;
        file_descriptor
            .messages()
            .next()
            .map(|m| m.full_name().to_string())
            .ok_or_else(|| {
                Serialization("Could not find message name in protobuf schema".to_string())
            })
    }

    async fn get_subject(
        &self,
        topic: &str,
        serde_type: &SerdeType,
        schema: Option<&Schema>,
    ) -> Result<Option<String>, SerdeError> {
        self.get_subject_for_type(self.subject_name_strategy_type, topic, serde_type, schema)
            .await
    }

    #[async_recursion]
    async fn get_subject_for_type(
        &self,
        strategy_type: SubjectNameStrategyType,
        topic: &str,
        serde_type: &SerdeType,
        schema: Option<&Schema>,
    ) -> Result<Option<String>, SerdeError> {
        match strategy_type {
            SubjectNameStrategyType::Record => {
                if let Some(schema) = schema {
                    Ok(Some(self.get_record_name(schema).await?))
                } else {
                    Ok(None)
                }
            }
            SubjectNameStrategyType::TopicRecord => {
                if let Some(schema) = schema {
                    let name = self.get_record_name(schema).await?;
                    Ok(Some(format!("{topic}-{name}")))
                } else {
                    Ok(None)
                }
            }
            SubjectNameStrategyType::Associated => {
                match load_associated_subject(
                    self.base.serde.client,
                    &self.serde.subject_cache,
                    &self.base.config.strategy_config,
                    topic,
                    serde_type,
                    schema,
                )
                .await?
                {
                    Some(s) => Ok(Some(s)),
                    None => {
                        let fallback_type = self
                            .base
                            .config
                            .strategy_config
                            .get(FALLBACK_TYPE_CONFIG)
                            .map(|s| parse_subject_name_strategy_type(s))
                            .transpose()?
                            .unwrap_or(SubjectNameStrategyType::Topic);
                        match fallback_type {
                            SubjectNameStrategyType::None | SubjectNameStrategyType::Associated => {
                                Ok(None)
                            }
                            other => {
                                self.get_subject_for_type(other, topic, serde_type, schema)
                                    .await
                            }
                        }
                    }
                }
            }
            _ => Ok(Some(
                topic_name_strategy(topic, serde_type, schema).unwrap(),
            )),
        }
    }
}

#[async_recursion]
async fn resolve_named_schema<'a, T>(
    schema: &Schema,
    client: &'a T,
    pool: &mut DescriptorPool,
    visited: &mut HashSet<String>,
) -> Result<(), SerdeError>
where
    T: Client + Sync,
{
    if let Some(refs) = schema.references.as_ref() {
        for r in refs {
            let name = r.name.clone().unwrap_or_default();
            if is_builtin(&name) || visited.contains(&name) {
                continue;
            }
            visited.insert(name.clone());
            let ref_schema = client
                .get_version(
                    &r.subject.clone().unwrap_or_default(),
                    r.version.unwrap_or(-1),
                    true,
                    Some("serialized"),
                )
                .await?;
            resolve_named_schema(&ref_schema.to_schema(), client, pool, visited).await?;
            str_to_proto(pool, &name, &ref_schema.schema.clone().unwrap_or_default())?;
        }
    }
    Ok(())
}

#[async_recursion]
async fn transform(
    ctx: &mut RuleContext,
    descriptor: &MessageDescriptor,
    message: &Value,
) -> Result<Value, SerdeError> {
    match message {
        Value::Message(message) => {
            let mut result = message.clone();
            for fd in descriptor.fields() {
                let field = transform_field_with_ctx(ctx, &fd, descriptor, message).await?;
                if let Some(field) = field {
                    result.set_field(&fd, field);
                }
            }
            return Ok(Value::Message(result));
        }
        _ => {
            if let Some(field_ctx) = ctx.current_field() {
                let rule_tags = ctx
                    .rule
                    .tags
                    .clone()
                    .map(|v| HashSet::from_iter(v.into_iter()));
                if rule_tags.is_none_or(|tags| !tags.is_disjoint(&field_ctx.tags)) {
                    let message_value = SerdeValue::Protobuf(message.clone());
                    let field_executor_type = ctx.rule.r#type.clone();
                    let executor = get_executor(ctx.rule_registry.as_ref(), &field_executor_type);
                    if let Some(executor) = executor {
                        let field_executor =
                            executor
                                .as_field_rule_executor()
                                .ok_or(SerdeError::Rule(format!(
                                    "executor {field_executor_type} is not a field rule executor"
                                )))?;
                        let new_value = field_executor.transform_field(ctx, &message_value).await?;
                        if let SerdeValue::Protobuf(v) = new_value {
                            return Ok(v);
                        }
                    }
                }
            }
        }
    }
    Ok(message.clone())
}

async fn transform_field_with_ctx(
    ctx: &mut RuleContext,
    fd: &FieldDescriptor,
    desc: &MessageDescriptor,
    message: &DynamicMessage,
) -> Result<Option<Value>, SerdeError> {
    let message_value = SerdeValue::Protobuf(Value::Message(message.clone()));
    ctx.enter_field(
        message_value,
        fd.full_name().to_string(),
        fd.name().to_string(),
        get_type(fd),
        get_inline_tags(fd),
        // Protobuf decimals/timestamps are already self-describing messages, so no field schema
        // is needed to scale the `value` binding.
        None,
    );
    // Skip-on-null, exactly as the validation walk does it: a field with explicit
    // presence that is unset has no value to transform, and writing one back would
    // materialize it - turning an absent message or unset optional scalar into a present
    // one carrying a transformed default. supports_presence covers oneof members too.
    if fd.supports_presence() && !message.has_field(fd) {
        ctx.exit_field();
        return Ok(None);
    }
    let value = message.get_field(fd);
    let new_value = transform_field_value(ctx, fd, &value).await;
    ctx.exit_field();
    let new_value = new_value?;
    if let Some(Kind::Condition) = ctx.rule.kind {
        if let Value::Bool(b) = new_value
            && !b
        {
            return Err(SerdeError::RuleCondition(Box::new(ctx.rule.clone())));
        }
        // A condition's result is a verdict on the value, not a replacement for it. Returning
        // it would have the caller write the bool onto the field - which panics for any field
        // that is not a bool. This never showed before because a protobuf CEL_FIELD condition
        // never actually fired: every value type was a message the walk descended past.
        return Ok(None);
    }
    Ok(Some(new_value))
}

/// Transforms one field's value, descending exactly the way the validation walk does: into a
/// message-valued field with that field's own descriptor, into every element of a repeated
/// field, and into every value of a message-valued map. Anything else is a leaf.
#[async_recursion]
async fn transform_field_value(
    ctx: &mut RuleContext,
    fd: &FieldDescriptor,
    value: &Value,
) -> Result<Value, SerdeError> {
    match value {
        Value::List(items) => {
            let nested = fd.kind().as_message().cloned();
            let mut result = Vec::with_capacity(items.len());
            for item in items {
                let item = match (&nested, item) {
                    // A repeated decimal or timestamp is a list of single *values*, not a list
                    // of records. This arm has to precede the descend-into-message one below,
                    // which is where a repeated value type used to go: the walk reached
                    // value/scale one at a time, so the rule's result was never written and the
                    // field came back unchanged with no error. Same #4538 reasoning as the
                    // Value::Message arm further down, which a list never reached.
                    (Some(nested), Value::Message(_)) if is_cel_leaf_message(nested) => {
                        let new_value = transform_leaf(ctx, item).await?;
                        if ctx.rule.kind == Some(Kind::Condition) {
                            // The reference evaluates the rule per element and then throws the
                            // verdict away - it collects the results into a list and tests
                            // `Boolean.FALSE.equals(list)`, which a list never satisfies - so a
                            // scalar condition over a repeated field always passes there. Keeping the element is what matches; the
                            // bool must not be written into the list either way.
                            item.clone()
                        } else {
                            rebuild_value_type(ctx, nested, item, new_value)?
                        }
                    }
                    (Some(nested), Value::Message(_)) if is_whole_variant(ctx, nested) => {
                        transform_variant(ctx, item).await?
                    }
                    (Some(nested), Value::Message(_)) => transform(ctx, nested, item).await?,
                    _ => transform_leaf(ctx, item).await?,
                };
                result.push(item);
            }
            Ok(Value::List(result))
        }
        Value::Map(entries) => {
            let value_kind = fd
                .kind()
                .as_message()
                .and_then(|entry| entry.map_entry_value_field().kind().as_message().cloned());
            let Some(value_kind) = value_kind else {
                // A map of scalars has nothing below it to descend into, which is also why
                // the validation walk does not descend into one.
                return Ok(value.clone());
            };
            let mut result = HashMap::new();
            for (key, entry) in entries {
                // Same leaf reasoning as the list arm: a map of decimals or timestamps holds
                // single values, so descending into value/scale would leave the rule's result
                // unwritten and the field unchanged with no error.
                let entry = if is_cel_leaf_message(&value_kind)
                    && matches!(entry, Value::Message(_))
                {
                    let new_value = transform_leaf(ctx, entry).await?;
                    if ctx.rule.kind == Some(Kind::Condition) {
                        entry.clone()
                    } else {
                        rebuild_value_type(ctx, &value_kind, entry, new_value)?
                    }
                } else if is_whole_variant(ctx, &value_kind) && matches!(entry, Value::Message(_)) {
                    transform_variant(ctx, entry).await?
                } else {
                    transform(ctx, &value_kind, entry).await?
                };
                result.insert(key.clone(), entry);
            }
            Ok(Value::Map(result))
        }
        Value::Message(_) => match fd.kind().as_message() {
            // A decimal or a timestamp is a single value to a rule, not a record to descend
            // into. Without this the walk reached value/scale and seconds/nanos one at a
            // time, so a rule tagged for the field never fired and the message came back
            // unchanged with no error. Ported from the JVM client's #4538.
            Some(nested) if is_cel_leaf_message(&nested) => {
                let new_value = transform_leaf(ctx, value).await?;
                if ctx.rule.kind == Some(Kind::Condition) {
                    // A verdict on the value, not a replacement for it.
                    return Ok(new_value);
                }
                rebuild_value_type(ctx, &nested, value, new_value)
            }
            // A condition's verdict is returned as is, so a false one fails the write.
            Some(nested) if is_whole_variant(ctx, &nested) => hand_over_variant(ctx, value).await,
            Some(nested) => transform(ctx, &nested, value).await,
            None => Ok(value.clone()),
        },
        value => transform_leaf(ctx, value).await,
    }
}

/// Whether a variant (singular, repeated element or map value) is one value to the rule rather
/// than a message to descend into: it is when the rule names its field's tag.
fn is_whole_variant(ctx: &RuleContext, desc: &MessageDescriptor) -> bool {
    desc.full_name() == VARIANT_TYPE_NAME && ctx.rule_tags_match_current_field()
}

/// Hands a variant to the field transform as one value, typed Record (a map field is typed Map).
async fn hand_over_variant(ctx: &mut RuleContext, value: &Value) -> Result<Value, SerdeError> {
    if let Some(field_ctx) = ctx.current_field() {
        field_ctx.set_field_type(FieldType::Record);
    }
    transform_leaf(ctx, value).await
}

/// Hands a variant element of a repeated or map field over; a condition's verdict is not
/// written into the list or map.
async fn transform_variant(ctx: &mut RuleContext, value: &Value) -> Result<Value, SerdeError> {
    let new_value = hand_over_variant(ctx, value).await?;
    if ctx.rule.kind == Some(Kind::Condition) {
        // A verdict on the value, not a replacement for it.
        return Ok(value.clone());
    }
    Ok(new_value)
}

/// Hands a leaf value to the field transform, when the rule's tags overlap the field's.
async fn transform_leaf(ctx: &mut RuleContext, value: &Value) -> Result<Value, SerdeError> {
    let Some(field_ctx) = ctx.current_field() else {
        return Ok(value.clone());
    };
    let rule_tags = ctx
        .rule
        .tags
        .clone()
        .map(|v| HashSet::from_iter(v.into_iter()));
    if let Some(tags) = rule_tags
        && tags.is_disjoint(&field_ctx.tags)
    {
        return Ok(value.clone());
    }
    let message_value = SerdeValue::Protobuf(value.clone());
    let field_executor_type = ctx.rule.r#type.clone();
    let executor = get_executor(ctx.rule_registry.as_ref(), &field_executor_type);
    let Some(executor) = executor else {
        return Ok(value.clone());
    };
    let field_executor = executor
        .as_field_rule_executor()
        .ok_or(SerdeError::Rule(format!(
            "executor {field_executor_type} is not a field rule executor"
        )))?;
    let new_value = field_executor.transform_field(ctx, &message_value).await?;
    match new_value {
        SerdeValue::Protobuf(v) => Ok(v),
        _ => Ok(value.clone()),
    }
}

/// Message types a CEL rule works with as a single value rather than as a record.
///
/// Avro carries the same concepts as logical types on a primitive, so the field is a leaf
/// there and a `CEL_FIELD` rule reaches it. Variant is deliberately absent: it is a record in
/// Avro too, so skipping it is the behaviour that matches, and a variant is reached with a
/// message-level `CEL` rule instead.
const CEL_DECIMAL_TYPE_NAME: &str = "confluent.type.Decimal";
const CEL_TIMESTAMP_TYPE_NAME: &str = "google.protobuf.Timestamp";

fn is_cel_leaf_message(desc: &MessageDescriptor) -> bool {
    let name = desc.full_name();
    name == CEL_DECIMAL_TYPE_NAME || name == CEL_TIMESTAMP_TYPE_NAME
}

/// Encodes what a `CEL_FIELD` rule returned back into the field's message.
///
/// An identity rule hands back the message it was given; a computed rule hands back the CEL
/// value the boundary produced. Anything else is a rule-authoring mistake and is named as one
/// rather than written back as a default.
fn rebuild_value_type(
    ctx: &RuleContext,
    desc: &MessageDescriptor,
    original: &Value,
    new_value: Value,
) -> Result<Value, SerdeError> {
    if let Value::Message(m) = &new_value
        && m.descriptor().full_name() == desc.full_name()
    {
        // Already the right message, which is what an identity rule produces.
        return Ok(new_value);
    }
    // The CEL layer hands decimals and timestamps back as their own messages here, so
    // anything else means the rule returned a shape this field cannot hold.
    if new_value == *original {
        return Ok(new_value);
    }
    Err(SerdeError::Rule(format!(
        "rule {} returned a value for a field which is a {}; expected a decimal or timestamp",
        ctx.rule.name,
        desc.full_name()
    )))
}

fn get_type(fd: &FieldDescriptor) -> FieldType {
    if fd.is_map() {
        return FieldType::Map;
    }
    match fd.kind() {
        // Report the same primitive type the Avro counterpart does, so that CEL_FIELD applies
        // to the field and a rule written against one format ports to the other.
        prost_reflect::Kind::Message(ref md) if is_cel_leaf_message(md) => {
            if md.full_name() == CEL_DECIMAL_TYPE_NAME {
                FieldType::Bytes
            } else {
                FieldType::Long
            }
        }
        prost_reflect::Kind::Message(_) => FieldType::Record,
        prost_reflect::Kind::Enum(_) => FieldType::Enum,
        prost_reflect::Kind::String => FieldType::String,
        prost_reflect::Kind::Bytes => FieldType::Bytes,
        prost_reflect::Kind::Int32 => FieldType::Int,
        prost_reflect::Kind::Sint32 => FieldType::Int,
        prost_reflect::Kind::Uint32 => FieldType::Int,
        prost_reflect::Kind::Fixed32 => FieldType::Int,
        prost_reflect::Kind::Sfixed32 => FieldType::Int,
        prost_reflect::Kind::Int64 => FieldType::Long,
        prost_reflect::Kind::Sint64 => FieldType::Long,
        prost_reflect::Kind::Uint64 => FieldType::Long,
        prost_reflect::Kind::Fixed64 => FieldType::Long,
        prost_reflect::Kind::Sfixed64 => FieldType::Long,
        prost_reflect::Kind::Float => FieldType::Float,
        prost_reflect::Kind::Double => FieldType::Double,
        prost_reflect::Kind::Bool => FieldType::Boolean,
    }
}

/// Walks `message` against `descriptor`, evaluating every inline validation rule
/// (confluent.Meta rules) encountered and collecting all failures. Read-only — the
/// message is not modified.
///
/// Two kinds of rules are evaluated:
///   - Message-level (rules on `confluent.message_meta`) — `this` is the message.
///   - Field-level (rules on `confluent.field_meta`) — `this` is the field value. A
///     repeated or map field binds the whole collection, once, so a rule about the
///     elements is written as a comprehension over them. Honors the skip-on-null
///     contract: a field with explicit presence that is unset does not have its rules
///     invoked.
///
/// Failures carry their dotted-path location (e.g. `addr.zip`, `tags[3]`,
/// `scores["foo"]`). The walk continues after each failure so callers see the full set
/// rather than only the first, unless `fail_fast` is set.
fn validate_message(
    executor: &dyn ValidationRuleExecutor,
    descriptor: &MessageDescriptor,
    message: &DynamicMessage,
    schema_message: Option<&DynamicMessage>,
    fail_fast: bool,
) -> Vec<ValidationRuleError> {
    let mut violations = Vec::new();
    validate(
        executor,
        descriptor,
        "",
        message,
        schema_message,
        fail_fast,
        &mut violations,
    );
    violations
}

/// Memoizes [`needs_schema_view`]. `MessageDescriptor` compares by pool pointer and index, so
/// a lookup is a handful of cheap comparisons; the set of pairs a process sees is bounded by
/// the message types it serializes. The answer is no only for a type that describes the same
/// fields as the registered schema; a type that has fallen behind it re-reads every record.
static SCHEMA_VIEW_NEEDED: LazyLock<RwLock<Vec<(MessageDescriptor, MessageDescriptor, bool)>>> =
    LazyLock::new(|| RwLock::new(Vec::new()));

/// Whether a message whose descriptor is `runtime_desc` has to be re-read through `descriptor`
/// before rules can bind `this` to it - true when the two disagree about any field a rule could
/// observe: its name, its kind, or its cardinality, at any depth.
///
/// Presence deliberately does not count. Whether an unset field is absent is decided by the
/// producer's field on the producer's message, which the walk reads directly, so a schema that
/// only moved a field into or out of a oneof needs no re-read.
///
/// A field the schema declares and the caller's type does not does count, which means a type
/// running behind the registered schema - the use.latest.version case - re-reads every record.
/// Only an exact match skips the re-read. Narrowing that to the rules that could actually
/// observe the added field is possible but not simple: a rule binding `this` at any ancestor
/// can traverse into the field, and a field-level rule on a message-valued field binds `this`
/// to a type that need not declare rules of its own, so a per-descriptor test for message-level
/// rules would be wrong in both directions.
fn needs_schema_view(descriptor: &MessageDescriptor, runtime_desc: &MessageDescriptor) -> bool {
    if descriptor == runtime_desc {
        return false;
    }
    if let Ok(cache) = SCHEMA_VIEW_NEEDED.read() {
        for (schema, runtime, needed) in cache.iter() {
            if schema == descriptor && runtime == runtime_desc {
                return *needed;
            }
        }
    }
    let needed = !presents_same_values(descriptor, runtime_desc, &mut HashSet::new());
    if let Ok(mut cache) = SCHEMA_VIEW_NEEDED.write() {
        cache.push((descriptor.clone(), runtime_desc.clone(), needed));
    }
    needed
}

/// Whether the two descriptors present every field they share - paired by number, which is how
/// protobuf identifies a field - under the same name, kind and cardinality, recursively through
/// message-valued fields. Fields only the caller declares are ignored: no rule can name them,
/// and the walk skips them.
///
/// `visited` holds the descriptor pairs already compared, so a self-referential message type
/// terminates.
fn presents_same_values(
    descriptor: &MessageDescriptor,
    runtime_desc: &MessageDescriptor,
    visited: &mut HashSet<(String, String)>,
) -> bool {
    let pair = (
        descriptor.full_name().to_string(),
        runtime_desc.full_name().to_string(),
    );
    if !visited.insert(pair) {
        // Already compared on another path, or cycling back to it. Either way this pair
        // contributes no new disagreement.
        return true;
    }
    for schema_fd in descriptor.fields() {
        if runtime_desc.get_field(schema_fd.number()).is_none() {
            return false;
        }
    }
    for runtime_fd in runtime_desc.fields() {
        let Some(schema_fd) = descriptor.get_field(runtime_fd.number()) else {
            continue;
        };
        if schema_fd.name() != runtime_fd.name()
            || schema_fd.is_list() != runtime_fd.is_list()
            || schema_fd.is_map() != runtime_fd.is_map()
        {
            return false;
        }
        match (schema_fd.kind(), runtime_fd.kind()) {
            (prost_reflect::Kind::Message(schema_nested), prost_reflect::Kind::Message(nested)) => {
                if !presents_same_values(&schema_nested, &nested, visited) {
                    return false;
                }
            }
            (schema_kind, runtime_kind) => {
                if schema_kind != runtime_kind {
                    return false;
                }
            }
        }
    }
    true
}

fn validate(
    executor: &dyn ValidationRuleExecutor,
    descriptor: &MessageDescriptor,
    path: &str,
    message: &DynamicMessage,
    schema_message: Option<&DynamicMessage>,
    fail_fast: bool,
    violations: &mut Vec<ValidationRuleError>,
) {
    if fail_fast && !violations.is_empty() {
        return;
    }

    // Message-level rules: `this` is the message itself, read as the schema names it.
    if evaluate_rules(
        executor,
        get_inline_validation_rules(descriptor.options(), "confluent.message_meta"),
        &Value::Message(schema_message.unwrap_or(message).clone()),
        path,
        fail_fast,
        violations,
    ) {
        return;
    }

    // The walk is driven by the caller's message: it decides which fields exist, which are
    // absent, and what the values are. Each field is paired to the registered schema by
    // number, and the schema's field supplies the rules and the name used in the reported
    // path. Fields the schema does not declare are skipped, so the walk visits the
    // intersection.
    for runtime_fd in message.descriptor().fields() {
        let Some(fd) = descriptor.get_field(runtime_fd.number()) else {
            continue;
        };
        // Skip-on-null: a field with explicit presence that is unset does not have its
        // rules invoked. Proto3 scalars without presence always report as set, matching
        // how the other clients treat a defaulted scalar.
        //
        // Both halves are read from the caller's message: whether an unset field counts as
        // absent is decided by the type that wrote it, not by the registered schema, and the
        // two can disagree - moving a field into or out of a oneof is a compatible change.
        if runtime_fd.supports_presence() && !message.has_field(&runtime_fd) {
            continue;
        }
        let rules = get_inline_validation_rules(fd.options(), "confluent.field_meta");
        let field_path = append_validation_path(path, fd.name());
        // Where a schema view exists, values come from it: the two descriptors can disagree
        // about representation as well as naming. bytes and string are interchangeable at the
        // same number - a compatible change - and a rule authored as `this == 'hello'` cannot
        // match a byte string.
        let value = match schema_message {
            Some(schema_message) => schema_message.get_field(&fd),
            None => message.get_field(&runtime_fd),
        };
        let runtime_value = message.get_field(&runtime_fd);

        // The structure walked is the caller's; only what a rule is handed comes from the
        // schema's view of it.
        match runtime_value.as_ref() {
            Value::List(items) => {
                // A repeated field's own rules see the whole list, matching the JVM
                // client: `this` is the list, so a rule about the elements is written as
                // a comprehension over them rather than being invoked once per element.
                if evaluate_rules(
                    executor,
                    rules.clone(),
                    value.as_ref(),
                    &field_path,
                    fail_fast,
                    violations,
                ) {
                    return;
                }
                let schema_items = value.as_ref().as_list();
                for (i, item) in items.iter().enumerate() {
                    let item_path = format!("{field_path}[{i}]");
                    if let (Value::Message(item), prost_reflect::Kind::Message(nested)) =
                        (item, fd.kind())
                    {
                        // Both lists came from the same bytes, so they line up; the lookup
                        // yields None only if they somehow do not.
                        let schema_item = schema_items
                            .and_then(|items| items.get(i))
                            .and_then(|item| item.as_message());
                        validate(
                            executor,
                            &nested,
                            &item_path,
                            item,
                            schema_item,
                            fail_fast,
                            violations,
                        );
                        if fail_fast && !violations.is_empty() {
                            return;
                        }
                    }
                }
            }
            Value::Map(entries) => {
                // As for a repeated field: the whole map is bound to `this`.
                if evaluate_rules(
                    executor,
                    rules.clone(),
                    value.as_ref(),
                    &field_path,
                    fail_fast,
                    violations,
                ) {
                    return;
                }
                let value_kind = fd
                    .kind()
                    .as_message()
                    .and_then(|entry| entry.map_entry_value_field().kind().as_message().cloned());
                let schema_entries = value.as_ref().as_map();
                for (key, entry) in entries {
                    let entry_path = format!("{field_path}[{}]", map_key_to_path(key));
                    if let (Value::Message(entry), Some(nested)) = (entry, value_kind.as_ref()) {
                        // Map values pair by key rather than position.
                        let schema_entry = schema_entries
                            .and_then(|entries| entries.get(key))
                            .and_then(|entry| entry.as_message());
                        validate(
                            executor,
                            nested,
                            &entry_path,
                            entry,
                            schema_entry,
                            fail_fast,
                            violations,
                        );
                        if fail_fast && !violations.is_empty() {
                            return;
                        }
                    }
                }
            }
            runtime_value => {
                if evaluate_rules(
                    executor,
                    rules,
                    value.as_ref(),
                    &field_path,
                    fail_fast,
                    violations,
                ) {
                    return;
                }
                if let (Value::Message(nested_msg), prost_reflect::Kind::Message(nested)) =
                    (runtime_value, fd.kind())
                {
                    validate(
                        executor,
                        &nested,
                        &field_path,
                        nested_msg,
                        value.as_ref().as_message(),
                        fail_fast,
                        violations,
                    );
                    if fail_fast && !violations.is_empty() {
                        return;
                    }
                }
            }
        }
    }
}

/// Reads the inline validation rules from the named `confluent.Meta` extension on the
/// given options message.
fn get_inline_validation_rules(
    options: prost_reflect::DynamicMessage,
    extension_name: &str,
) -> Vec<ValidationRule> {
    let Some(ext) = DESCRIPTOR_POOL.get_extension_by_name(extension_name) else {
        return Vec::new();
    };
    if !options.has_extension(&ext) {
        return Vec::new();
    }
    let Some(meta) = options.get_extension(&ext).as_message().cloned() else {
        return Vec::new();
    };
    let Some(rules) = meta.get_field_by_name("rules") else {
        return Vec::new();
    };
    let Some(rules) = rules.as_list() else {
        return Vec::new();
    };
    rules
        .iter()
        .filter_map(|rule| {
            let rule = rule.as_message()?;
            let string_field = |name: &str| {
                rule.get_field_by_name(name)
                    .and_then(|v| v.as_str().map(|s| s.to_string()))
                    .unwrap_or_default()
            };
            Some(ValidationRule {
                name: string_field("name"),
                doc: string_field("doc"),
                expr: string_field("expr"),
                sql: string_field("sql"),
            })
        })
        .collect()
}

/// Renders a map key the way the dotted path notation expects: string keys are quoted,
/// everything else is rendered bare.
fn map_key_to_path(key: &MapKey) -> String {
    match key {
        MapKey::String(v) => format!("\"{v}\""),
        MapKey::Bool(v) => v.to_string(),
        MapKey::I32(v) => v.to_string(),
        MapKey::I64(v) => v.to_string(),
        MapKey::U32(v) => v.to_string(),
        MapKey::U64(v) => v.to_string(),
    }
}

/// Evaluates the given rules against `value`. Returns whether the walk should stop.
fn evaluate_rules(
    executor: &dyn ValidationRuleExecutor,
    rules: Vec<ValidationRule>,
    value: &Value,
    path: &str,
    fail_fast: bool,
    violations: &mut Vec<ValidationRuleError>,
) -> bool {
    if rules.is_empty() {
        return false;
    }
    let serde_value = SerdeValue::Protobuf(value.clone());
    for rule in &rules {
        evaluate_validation_rule(executor, rule, None, &serde_value, path, violations);
        if fail_fast && !violations.is_empty() {
            return true;
        }
    }
    false
}

fn get_inline_tags(fd: &FieldDescriptor) -> HashSet<String> {
    let mut tag_set = HashSet::new();
    let field_ext = DESCRIPTOR_POOL
        .get_extension_by_name("confluent.field_meta")
        .unwrap();
    if fd.options().has_extension(&field_ext)
        && let Some(v) = fd.options().get_extension(&field_ext).as_message()
        && let Some(tags) = v.get_field_by_name("tags")
        && let Some(tags) = tags.as_list()
    {
        for tag in tags {
            if let Some(tag) = tag.as_str() {
                tag_set.insert(tag.to_string());
            }
        }
    }
    tag_set
}

fn is_builtin(name: &str) -> bool {
    name.starts_with("confluent/")
        || name.starts_with("google/protobuf/")
        || name.starts_with("google/type/")
}

#[cfg(test)]
#[cfg(feature = "rules")]
mod tests {
    use super::*;
    use crate::TEST_FILE_DESCRIPTOR_SET;
    use crate::rest::client_config::ClientConfig;
    use crate::rest::mock_dek_registry_client::MockDekRegistryClient;
    use crate::rest::mock_schema_registry_client::MockSchemaRegistryClient;
    use crate::rest::models::{Rule, RuleSet};
    use crate::rest::schema_registry_client::SchemaRegistryClient;
    use crate::rules::cel::cel_executor::CelExecutor;
    use crate::rules::cel::cel_field_executor::CelFieldExecutor;
    use crate::rules::cel::cel_validator::CelValidator;
    use crate::rules::encryption::encrypt_executor::{
        EncryptionExecutor, FakeClock, FieldEncryptionExecutor,
    };
    use crate::rules::encryption::localkms::local_driver::LocalKmsDriver;
    use crate::serdes::config::SchemaSelector;
    use crate::serdes::protobuf::tests::test::Author;
    use crate::serdes::protobuf::tests::test::DependencyMessage;
    use crate::serdes::protobuf::tests::test::TestMessage;
    use crate::serdes::protobuf::tests::test::author::PiiOneof;
    use crate::serdes::protobuf::tests::test::{ValidationAddress, ValidationOrder};
    use crate::serdes::serde::{
        FieldRuleExecutor, RuleBase, SerdeFormat, SerdeHeaders, header_schema_id_serializer,
    };
    use crate::serdes::validation_rule::ValidationRuleResult;
    use async_trait::async_trait;
    use std::collections::BTreeMap;

    pub(crate) mod test {
        include!("../codegen/test/test.rs");
    }

    #[tokio::test]
    async fn test_basic_serialization() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let ser_conf = SerializerConfig::default();
        let obj = Author {
            name: "Kafka".to_string(),
            id: 123,
            picture: vec![1u8, 2u8, 3u8],
            works: vec!["Metamorphosis".to_string(), "The Trial".to_string()],
            pii_oneof: Some(PiiOneof::OneofString("oneof".to_string())),
        };
        let rule_registry = RuleRegistry::new();
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();

        let deser = ProtobufDeserializer::new(
            &client,
            Some(rule_registry.clone()),
            DeserializerConfig::default(),
        )
        .unwrap();
        let obj2: Author = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert_eq!(obj2, obj);
    }

    #[tokio::test]
    async fn test_guid_in_header() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let mut ser_conf = SerializerConfig::default();
        ser_conf.schema_id_serializer = header_schema_id_serializer;
        let obj = Author {
            name: "Kafka".to_string(),
            id: 123,
            picture: vec![1u8, 2u8, 3u8],
            works: vec!["Metamorphosis".to_string(), "The Trial".to_string()],
            pii_oneof: Some(PiiOneof::OneofString("oneof".to_string())),
        };
        let rule_registry = RuleRegistry::new();
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: Some(SerdeHeaders::default()),
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();

        let deser = ProtobufDeserializer::new(
            &client,
            Some(rule_registry.clone()),
            DeserializerConfig::default(),
        )
        .unwrap();
        let obj2: Author = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert_eq!(obj2, obj);
    }

    #[tokio::test]
    async fn test_basic_serialization_with_file_desc_set() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let ser_conf = SerializerConfig::default();
        let obj = Author {
            name: "Kafka".to_string(),
            id: 123,
            picture: vec![1u8, 2u8, 3u8],
            works: vec!["Metamorphosis".to_string(), "The Trial".to_string()],
            pii_oneof: Some(PiiOneof::OneofString("oneof".to_string())),
        };
        let rule_registry = RuleRegistry::new();
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let fds: FileDescriptorSet = FileDescriptorSet::decode(TEST_FILE_DESCRIPTOR_SET).unwrap();
        let bytes = ser
            .serialize_with_file_desc_set(&ser_ctx, &obj, "test.Author", fds)
            .await
            .unwrap();

        let deser = ProtobufDeserializer::new(
            &client,
            Some(rule_registry.clone()),
            DeserializerConfig::default(),
        )
        .unwrap();
        let obj2: Author = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert_eq!(obj2, obj);
    }

    #[tokio::test]
    async fn test_serialize_reference() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let ser_conf = SerializerConfig::default();
        let msg = TestMessage {
            test_string: "hi".to_string(),
            test_bool: true,
            test_bytes: vec![1u8, 2u8, 3u8],
            test_double: 1.23,
            test_float: 3.45,
            test_fixed32: 67,
            test_fixed64: 89,
            test_int32: 100,
            test_int64: 200,
            test_sfixed32: 300,
            test_sfixed64: 400,
            test_sint32: 500,
            test_sint64: 600,
            test_uint32: 700,
            test_uint64: 800,
        };
        let obj = DependencyMessage {
            is_active: true,
            test_message: Some(msg),
        };
        let rule_registry = RuleRegistry::new();
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();

        let deser = ProtobufDeserializer::new(
            &client,
            Some(rule_registry.clone()),
            DeserializerConfig::default(),
        )
        .unwrap();
        let obj2: DependencyMessage = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert_eq!(obj2, obj);
    }

    #[tokio::test]
    async fn test_cel_field() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            true,
            false,
            HashMap::new(),
        );
        let mut obj = Author {
            name: "Kafka".to_string(),
            id: 123,
            picture: vec![1u8, 2u8, 3u8],
            works: vec!["Metamorphosis".to_string(), "The Trial".to_string()],
            pii_oneof: Some(PiiOneof::OneofString("oneof".to_string())),
        };
        let rule = Rule {
            name: "test-cel".to_string(),
            doc: None,
            kind: Some(Kind::Transform),
            mode: Some(Mode::Write),
            r#type: "CEL_FIELD".to_string(),
            tags: None,
            params: None,
            expr: Some("typeName == 'STRING' ; value + '-suffix'".to_string()),
            on_success: None,
            on_failure: None,
            disabled: None,
        };
        let rule_set = RuleSet {
            migration_rules: None,
            domain_rules: Some(vec![rule]),
            encoding_rules: None,
            enable_at: None,
        };
        let schema = Schema {
            schema_type: Some("PROTOBUF".to_string()),
            references: None,
            metadata: None,
            rule_set: Some(Box::new(rule_set)),
            schema: schema_to_str(&obj.descriptor().parent_file()).unwrap(),
        };
        client
            .register_schema("test-value", &schema, false)
            .await
            .unwrap();
        let rule_registry = RuleRegistry::new();
        rule_registry.register_executor(CelFieldExecutor::new());
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();

        let deser = ProtobufDeserializer::new(
            &client,
            Some(rule_registry.clone()),
            DeserializerConfig::default(),
        )
        .unwrap();

        obj = Author {
            name: "Kafka-suffix".to_string(),
            id: 123,
            picture: vec![1u8, 2u8, 3u8],
            works: vec![
                "Metamorphosis-suffix".to_string(),
                "The Trial-suffix".to_string(),
            ],
            pii_oneof: Some(PiiOneof::OneofString("oneof-suffix".to_string())),
        };
        let obj2: Author = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert_eq!(obj2, obj);
    }

    #[tokio::test]
    async fn test_encryption() {
        LocalKmsDriver::register();

        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let rule_conf = HashMap::from([("secret".to_string(), "mysecret".to_string())]);
        let ser_conf = SerializerConfig::new(false, None, true, false, rule_conf.clone());
        let deser_conf = DeserializerConfig::new(None, false, rule_conf);
        let mut obj = Author {
            name: "Kafka".to_string(),
            id: 123,
            picture: vec![1u8, 2u8, 3u8],
            works: vec!["Metamorphosis".to_string(), "The Trial".to_string()],
            pii_oneof: Some(PiiOneof::OneofString("oneof".to_string())),
        };
        let rule = Rule {
            name: "test-encrypt".to_string(),
            doc: None,
            kind: Some(Kind::Transform),
            mode: Some(Mode::WriteRead),
            r#type: "ENCRYPT".to_string(),
            tags: Some(vec!["PII".to_string()]),
            params: Some(BTreeMap::from([
                ("encrypt.kek.name".to_string(), "kek1".to_string()),
                ("encrypt.kms.type".to_string(), "local-kms".to_string()),
                ("encrypt.kms.key.id".to_string(), "mykey".to_string()),
            ])),
            expr: None,
            on_success: None,
            on_failure: Some("ERROR,NONE".to_string()),
            disabled: None,
        };
        let rule_set = RuleSet {
            migration_rules: None,
            domain_rules: Some(vec![rule]),
            encoding_rules: None,
            enable_at: None,
        };
        let schema = Schema {
            schema_type: Some("PROTOBUF".to_string()),
            references: None,
            metadata: None,
            rule_set: Some(Box::new(rule_set)),
            schema: schema_to_str(&obj.descriptor().parent_file()).unwrap(),
        };
        client
            .register_schema("test-value", &schema, false)
            .await
            .unwrap();
        let rule_registry = RuleRegistry::new();
        rule_registry.register_executor(FieldEncryptionExecutor::<MockDekRegistryClient>::new(
            FakeClock::new(0),
        ));
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();

        let deser =
            ProtobufDeserializer::new(&client, Some(rule_registry.clone()), deser_conf).unwrap();

        obj = Author {
            name: "Kafka".to_string(),
            id: 123,
            picture: vec![1u8, 2u8, 3u8],
            works: vec!["Metamorphosis".to_string(), "The Trial".to_string()],
            pii_oneof: Some(PiiOneof::OneofString("oneof".to_string())),
        };
        let obj2: Author = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert_eq!(obj2, obj);
    }

    /// parity.ParityPlain read back with only its variant field.
    #[derive(Clone, PartialEq, prost::Message)]
    struct VariantHolder {
        #[prost(message, optional, tag = "3")]
        data: Option<confluent::r#type::Variant>,
    }

    /// parity.VariantContainers read back.
    #[derive(Clone, PartialEq, prost::Message)]
    struct VariantContainersHolder {
        #[prost(message, repeated, tag = "1")]
        items: Vec<confluent::r#type::Variant>,
        #[prost(map = "string, message", tag = "2")]
        by_key: HashMap<String, confluent::r#type::Variant>,
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }

    /// The variant `parity_variant` holds: its metadata holds "name" and its value "alice".
    fn expected_variant() -> confluent::r#type::Variant {
        let v = crate::serdes::variant::Variant::parse_json(r#"{"name":"alice"}"#).unwrap();
        confluent::r#type::Variant {
            metadata: v.metadata_bytes().to_vec(),
            value: v.value_bytes().to_vec(),
        }
    }

    /// Registers `obj`'s schema with an ENCRYPT rule on DATA, serializes `obj`, checks no
    /// variant plaintext is written, and reads it back.
    async fn variant_encryption_round_trip<M: prost::Message + Default>(obj: DynamicMessage) -> M {
        LocalKmsDriver::register();

        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let rule_conf = HashMap::from([("secret".to_string(), "mysecret".to_string())]);
        let ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            false,
            false,
            rule_conf.clone(),
        );
        let deser_conf = DeserializerConfig::new(None, false, rule_conf);
        let rule = Rule {
            name: "test-encrypt".to_string(),
            doc: None,
            kind: Some(Kind::Transform),
            mode: Some(Mode::WriteRead),
            r#type: "ENCRYPT".to_string(),
            tags: Some(vec!["DATA".to_string()]),
            params: Some(BTreeMap::from([
                ("encrypt.kek.name".to_string(), "kek1".to_string()),
                ("encrypt.kms.type".to_string(), "local-kms".to_string()),
                ("encrypt.kms.key.id".to_string(), "mykey".to_string()),
            ])),
            expr: None,
            on_success: None,
            on_failure: Some("ERROR,NONE".to_string()),
            disabled: None,
        };
        let rule_set = RuleSet {
            migration_rules: None,
            domain_rules: Some(vec![rule]),
            encoding_rules: None,
            enable_at: None,
        };
        let schema = Schema {
            schema_type: Some("PROTOBUF".to_string()),
            references: None,
            metadata: None,
            rule_set: Some(Box::new(rule_set)),
            schema: schema_to_str(&obj.descriptor().parent_file()).unwrap(),
        };
        client
            .register_schema("test-value", &schema, false)
            .await
            .unwrap();
        let rule_registry = RuleRegistry::new();
        rule_registry.register_executor(FieldEncryptionExecutor::<MockDekRegistryClient>::new(
            FakeClock::new(0),
        ));
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();
        assert!(!contains(&bytes, b"name"), "metadata written in plaintext");
        assert!(!contains(&bytes, b"alice"), "value written in plaintext");

        let deser =
            ProtobufDeserializer::new(&client, Some(rule_registry.clone()), deser_conf).unwrap();
        deser.deserialize(&ser_ctx, &bytes).await.unwrap()
    }

    /// A tagged variant's metadata and value are each encrypted as bytes.
    #[tokio::test]
    async fn test_encryption_variant() {
        let mut obj = parity_pool_msg("parity.ParityPlain");
        obj.set_field_by_name("data", parity_variant());
        let obj2: VariantHolder = variant_encryption_round_trip(obj).await;
        assert_eq!(obj2.data, Some(expected_variant()));
    }

    #[tokio::test]
    async fn test_encryption_repeated_variant() {
        let mut obj = parity_pool_msg("parity.VariantContainers");
        obj.set_field_by_name(
            "items",
            prost_reflect::Value::List(vec![parity_variant(), parity_variant()]),
        );
        let obj2: VariantContainersHolder = variant_encryption_round_trip(obj).await;
        assert_eq!(obj2.items, vec![expected_variant(), expected_variant()]);
    }

    #[tokio::test]
    async fn test_encryption_map_variant() {
        let mut obj = parity_pool_msg("parity.VariantContainers");
        obj.set_field_by_name(
            "by_key",
            prost_reflect::Value::Map(HashMap::from([(
                prost_reflect::MapKey::String("k".to_string()),
                parity_variant(),
            )])),
        );
        let obj2: VariantContainersHolder = variant_encryption_round_trip(obj).await;
        assert_eq!(
            obj2.by_key,
            HashMap::from([("k".to_string(), expected_variant())])
        );
    }

    /// A field condition that always fails.
    struct FalseFieldExecutor;

    impl RuleBase for FalseFieldExecutor {
        fn get_type(&self) -> &'static str {
            "FALSE_FIELD"
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    #[async_trait]
    impl FieldRuleExecutor for FalseFieldExecutor {
        async fn transform_field(
            &self,
            _ctx: &mut RuleContext,
            _field_value: &SerdeValue,
        ) -> Result<SerdeValue, SerdeError> {
            Ok(SerdeValue::Protobuf(prost_reflect::Value::Bool(false)))
        }
    }

    /// A false verdict on a tagged variant fails the write, as it does for a string field.
    #[tokio::test]
    async fn test_condition_on_variant_fails() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            false,
            false,
            HashMap::new(),
        );
        let mut obj = parity_pool_msg("parity.ParityPlain");
        obj.set_field_by_name("data", parity_variant());
        let rule = Rule {
            name: "test-condition".to_string(),
            doc: None,
            kind: Some(Kind::Condition),
            mode: Some(Mode::Write),
            r#type: "FALSE_FIELD".to_string(),
            tags: Some(vec!["DATA".to_string()]),
            params: None,
            expr: None,
            on_success: None,
            on_failure: None,
            disabled: None,
        };
        let rule_set = RuleSet {
            migration_rules: None,
            domain_rules: Some(vec![rule]),
            encoding_rules: None,
            enable_at: None,
        };
        let schema = Schema {
            schema_type: Some("PROTOBUF".to_string()),
            references: None,
            metadata: None,
            rule_set: Some(Box::new(rule_set)),
            schema: schema_to_str(&obj.descriptor().parent_file()).unwrap(),
        };
        client
            .register_schema("test-value", &schema, false)
            .await
            .unwrap();
        let rule_registry = RuleRegistry::new();
        rule_registry.register_executor(FalseFieldExecutor);
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let err = ser
            .serialize(&ser_ctx, &obj)
            .await
            .expect_err("a false condition must fail the write");
        assert!(
            err.to_string().contains("rule condition failed"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn test_payload_encryption() {
        LocalKmsDriver::register();

        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let rule_conf = HashMap::from([("secret".to_string(), "mysecret".to_string())]);
        let ser_conf = SerializerConfig::new(false, None, true, false, rule_conf.clone());
        let deser_conf = DeserializerConfig::new(None, false, rule_conf);
        let mut obj = Author {
            name: "Kafka".to_string(),
            id: 123,
            picture: vec![1u8, 2u8, 3u8],
            works: vec!["Metamorphosis".to_string(), "The Trial".to_string()],
            pii_oneof: Some(PiiOneof::OneofString("oneof".to_string())),
        };
        let rule = Rule {
            name: "test-encrypt".to_string(),
            doc: None,
            kind: Some(Kind::Transform),
            mode: Some(Mode::WriteRead),
            r#type: "ENCRYPT_PAYLOAD".to_string(),
            tags: None,
            params: Some(BTreeMap::from([
                ("encrypt.kek.name".to_string(), "kek1".to_string()),
                ("encrypt.kms.type".to_string(), "local-kms".to_string()),
                ("encrypt.kms.key.id".to_string(), "mykey".to_string()),
            ])),
            expr: None,
            on_success: None,
            on_failure: Some("ERROR,NONE".to_string()),
            disabled: None,
        };
        let rule_set = RuleSet {
            migration_rules: None,
            domain_rules: None,
            encoding_rules: Some(vec![rule]),
            enable_at: None,
        };
        let schema = Schema {
            schema_type: Some("PROTOBUF".to_string()),
            references: None,
            metadata: None,
            rule_set: Some(Box::new(rule_set)),
            schema: schema_to_str(&obj.descriptor().parent_file()).unwrap(),
        };
        client
            .register_schema("test-value", &schema, false)
            .await
            .unwrap();
        let rule_registry = RuleRegistry::new();
        rule_registry.register_executor(EncryptionExecutor::<MockDekRegistryClient>::new(
            FakeClock::new(0),
        ));
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();

        let deser =
            ProtobufDeserializer::new(&client, Some(rule_registry.clone()), deser_conf).unwrap();

        obj = Author {
            name: "Kafka".to_string(),
            id: 123,
            picture: vec![1u8, 2u8, 3u8],
            works: vec!["Metamorphosis".to_string(), "The Trial".to_string()],
            pii_oneof: Some(PiiOneof::OneofString("oneof".to_string())),
        };
        let obj2: Author = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert_eq!(obj2, obj);
    }

    fn proto_demo_obj() -> Author {
        Author {
            name: "Kafka".to_string(),
            id: 123,
            picture: vec![1u8, 2u8],
            works: vec!["Metamorphosis".to_string()],
            pii_oneof: None,
        }
    }

    fn proto_demo_schema(obj: &Author) -> Schema {
        Schema {
            schema_type: Some("PROTOBUF".to_string()),
            references: None,
            metadata: None,
            rule_set: None,
            schema: schema_to_str(&obj.descriptor().parent_file()).unwrap(),
        }
    }

    fn proto_make_association(
        resource_id: &str,
        subject: &str,
        association_type: &str,
    ) -> crate::rest::models::AssociationCreateOrUpdateRequest {
        use crate::rest::models::{
            AssociationCreateOrUpdateInfo, AssociationCreateOrUpdateRequest,
        };
        AssociationCreateOrUpdateRequest {
            resource_name: Some("topic1".to_string()),
            resource_namespace: Some("-".to_string()),
            resource_id: Some(resource_id.to_string()),
            resource_type: Some("topic".to_string()),
            associations: Some(vec![AssociationCreateOrUpdateInfo {
                subject: Some(subject.to_string()),
                association_type: Some(association_type.to_string()),
                lifecycle: None,
                frozen: None,
                schema: None,
                normalize: None,
            }]),
        }
    }

    #[tokio::test]
    async fn test_protobuf_serde_with_associated_name_strategy() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);

        let obj = proto_demo_obj();
        let schema = proto_demo_schema(&obj);
        client
            .register_schema("my-custom-subject", &schema, false)
            .await
            .unwrap();
        client
            .create_association(&proto_make_association(
                "lkc-123:topic1",
                "my-custom-subject",
                "value",
            ))
            .await
            .unwrap();

        let rule_registry = RuleRegistry::new();
        let mut ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            false,
            false,
            HashMap::new(),
        );
        ser_conf.subject_name_strategy_type = SubjectNameStrategyType::Associated;
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "topic1".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();

        let mut deser_conf = DeserializerConfig::default();
        deser_conf.subject_name_strategy_type = SubjectNameStrategyType::Associated;
        let deser =
            ProtobufDeserializer::new(&client, Some(rule_registry.clone()), deser_conf).unwrap();
        let obj2: Author = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert_eq!(obj2, obj);
    }

    #[tokio::test]
    async fn test_protobuf_serde_with_associated_name_strategy_fallback_to_topic() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);

        let obj = proto_demo_obj();
        let schema = proto_demo_schema(&obj);
        // Register under topic name strategy subject (no association)
        client
            .register_schema("topic1-value", &schema, false)
            .await
            .unwrap();

        let rule_registry = RuleRegistry::new();
        let mut ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            false,
            false,
            HashMap::new(),
        );
        ser_conf.subject_name_strategy_type = SubjectNameStrategyType::Associated;
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "topic1".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();

        let deser = ProtobufDeserializer::new(
            &client,
            Some(rule_registry.clone()),
            DeserializerConfig::default(),
        )
        .unwrap();
        let obj2: Author = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert_eq!(obj2, obj);
    }

    #[tokio::test]
    async fn test_protobuf_serde_with_associated_name_strategy_fallback_none() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);

        let rule_registry = RuleRegistry::new();
        let mut ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            false,
            false,
            HashMap::new(),
        );
        ser_conf.subject_name_strategy_type = SubjectNameStrategyType::Associated;
        ser_conf.strategy_config =
            HashMap::from([(FALLBACK_TYPE_CONFIG.to_string(), "NONE".to_string())]);
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "topic1".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let result = ser.serialize(&ser_ctx, &proto_demo_obj()).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Could not determine subject")
        );
    }

    #[tokio::test]
    async fn test_protobuf_serde_with_associated_name_strategy_multiple_associations() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);

        let obj = proto_demo_obj();
        let schema = proto_demo_schema(&obj);
        client
            .register_schema("subject1", &schema, false)
            .await
            .unwrap();
        client
            .register_schema("subject2", &schema, false)
            .await
            .unwrap();
        client
            .create_association(&proto_make_association(
                "lkc-123:topic1",
                "subject1",
                "value",
            ))
            .await
            .unwrap();
        client
            .create_association(&proto_make_association(
                "lkc-456:topic1",
                "subject2",
                "value",
            ))
            .await
            .unwrap();

        let rule_registry = RuleRegistry::new();
        let mut ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            false,
            false,
            HashMap::new(),
        );
        ser_conf.subject_name_strategy_type = SubjectNameStrategyType::Associated;
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "topic1".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let result = ser.serialize(&ser_ctx, &proto_demo_obj()).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("multiple associated subjects found")
        );
    }

    #[tokio::test]
    async fn test_protobuf_serde_with_associated_name_strategy_with_kafka_cluster_id() {
        use crate::rest::models::{
            AssociationCreateOrUpdateInfo, AssociationCreateOrUpdateRequest,
        };

        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);

        let obj = proto_demo_obj();
        let schema = proto_demo_schema(&obj);
        client
            .register_schema("my-custom-subject", &schema, false)
            .await
            .unwrap();

        let request = AssociationCreateOrUpdateRequest {
            resource_name: Some("topic1".to_string()),
            resource_namespace: Some("lkc-my-cluster".to_string()),
            resource_id: Some("lkc-my-cluster:topic1".to_string()),
            resource_type: Some("topic".to_string()),
            associations: Some(vec![AssociationCreateOrUpdateInfo {
                subject: Some("my-custom-subject".to_string()),
                association_type: Some("value".to_string()),
                lifecycle: None,
                frozen: None,
                schema: None,
                normalize: None,
            }]),
        };
        client.create_association(&request).await.unwrap();

        let rule_registry = RuleRegistry::new();
        let mut ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            false,
            false,
            HashMap::new(),
        );
        ser_conf.subject_name_strategy_type = SubjectNameStrategyType::Associated;
        ser_conf.strategy_config = HashMap::from([(
            KAFKA_CLUSTER_ID_CONFIG.to_string(),
            "lkc-my-cluster".to_string(),
        )]);
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "topic1".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();

        let mut deser_conf = DeserializerConfig::default();
        deser_conf.subject_name_strategy_type = SubjectNameStrategyType::Associated;
        deser_conf.strategy_config = HashMap::from([(
            KAFKA_CLUSTER_ID_CONFIG.to_string(),
            "lkc-my-cluster".to_string(),
        )]);
        let deser =
            ProtobufDeserializer::new(&client, Some(rule_registry.clone()), deser_conf).unwrap();
        let obj2: Author = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert_eq!(obj2, obj);
    }

    #[tokio::test]
    async fn test_protobuf_serde_with_associated_name_strategy_caching() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);

        let obj = proto_demo_obj();
        let schema = proto_demo_schema(&obj);
        client
            .register_schema("my-cached-subject", &schema, false)
            .await
            .unwrap();
        client
            .create_association(&proto_make_association(
                "lkc-123:topic1",
                "my-cached-subject",
                "value",
            ))
            .await
            .unwrap();

        let rule_registry = RuleRegistry::new();
        let mut ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            false,
            false,
            HashMap::new(),
        );
        ser_conf.subject_name_strategy_type = SubjectNameStrategyType::Associated;
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(rule_registry.clone()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "topic1".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };

        let mut deser_conf = DeserializerConfig::default();
        deser_conf.subject_name_strategy_type = SubjectNameStrategyType::Associated;
        let deser =
            ProtobufDeserializer::new(&client, Some(rule_registry.clone()), deser_conf).unwrap();

        for _ in 0..5 {
            let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();
            let obj2: Author = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
            assert_eq!(obj2, obj);
        }
    }

    fn proto_order(id: &str, quantity: i32, items: &[&str], zip: Option<&str>) -> ValidationOrder {
        ValidationOrder {
            id: id.to_string(),
            quantity,
            items: items.iter().map(|i| i.to_string()).collect(),
            address: zip.map(|zip| ValidationAddress {
                zip: zip.to_string(),
            }),
            scores: HashMap::new(),
            serial: 1,
        }
    }

    /// A field with explicit presence that is unset has nothing to transform, and writing
    /// a value back would materialize it: an absent message or unset optional scalar would
    /// become present, carrying a transformed default. The validation walk already skips
    /// those, and the transform walk has to skip them the same way.
    #[tokio::test]
    async fn test_cel_field_leaves_absent_fields_absent() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            true,
            false,
            HashMap::new(),
        );
        // address is absent, and `maybe`-style optional presence is what is at stake.
        let obj = proto_order("ord-1234", 2, &["a", "b"], None);
        let rule = Rule {
            name: "test-cel".to_string(),
            doc: None,
            kind: Some(Kind::Transform),
            mode: Some(Mode::Write),
            r#type: "CEL_FIELD".to_string(),
            tags: None,
            params: None,
            expr: Some("typeName == 'STRING' ; value + '-suffix'".to_string()),
            on_success: None,
            on_failure: None,
            disabled: None,
        };
        let rule_set = RuleSet {
            migration_rules: None,
            domain_rules: Some(vec![rule]),
            encoding_rules: None,
            enable_at: None,
        };
        let schema = Schema {
            schema_type: Some("PROTOBUF".to_string()),
            references: None,
            metadata: None,
            rule_set: Some(Box::new(rule_set)),
            schema: schema_to_str(&obj.descriptor().parent_file()).unwrap(),
        };
        client
            .register_schema("test-value", &schema, false)
            .await
            .unwrap();
        let rule_registry = RuleRegistry::new();
        rule_registry.register_executor(CelFieldExecutor::new());
        let ser = ProtobufSerializer::new(&client, Some(rule_registry.clone()), ser_conf).unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();
        let deser = ProtobufDeserializer::new(
            &client,
            Some(rule_registry.clone()),
            DeserializerConfig::default(),
        )
        .unwrap();
        let result: ValidationOrder = deser.deserialize(&ser_ctx, &bytes).await.unwrap();
        assert!(
            result.address.is_none(),
            "the absent message was materialized: {:?}",
            result.address
        );
        // The fields that are present are still transformed.
        assert_eq!(result.id, "ord-1234-suffix");
    }

    /// The transform walk drives field-level rules such as CSFLE, and has to descend the
    /// same way the validation walk does - into a nested message with that message's own
    /// descriptor, and into every element of a repeated field. Walking a nested message
    /// against the containing descriptor reads the parent's fields off the child.
    #[tokio::test]
    async fn test_cel_field_descends_into_nested_messages() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            true,
            false,
            HashMap::new(),
        );
        let obj = proto_order("ord-1234", 2, &["a", "b"], Some("12345"));
        let rule = Rule {
            name: "test-cel".to_string(),
            doc: None,
            kind: Some(Kind::Transform),
            mode: Some(Mode::Write),
            r#type: "CEL_FIELD".to_string(),
            tags: None,
            params: None,
            expr: Some("typeName == 'STRING' ; value + '-suffix'".to_string()),
            on_success: None,
            on_failure: None,
            disabled: None,
        };
        let rule_set = RuleSet {
            migration_rules: None,
            domain_rules: Some(vec![rule]),
            encoding_rules: None,
            enable_at: None,
        };
        let schema = Schema {
            schema_type: Some("PROTOBUF".to_string()),
            references: None,
            metadata: None,
            rule_set: Some(Box::new(rule_set)),
            schema: schema_to_str(&obj.descriptor().parent_file()).unwrap(),
        };
        client
            .register_schema("test-value", &schema, false)
            .await
            .unwrap();
        let rule_registry = RuleRegistry::new();
        rule_registry.register_executor(CelFieldExecutor::new());
        let ser = ProtobufSerializer::new(&client, Some(rule_registry.clone()), ser_conf).unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };
        let bytes = ser.serialize(&ser_ctx, &obj).await.unwrap();

        // The rule is write-only, so deserializing shows what was written.
        let deser = ProtobufDeserializer::new(
            &client,
            Some(rule_registry.clone()),
            DeserializerConfig::default(),
        )
        .unwrap();
        let result: ValidationOrder = deser.deserialize(&ser_ctx, &bytes).await.unwrap();

        assert_eq!(result.id, "ord-1234-suffix");
        assert_eq!(result.items, vec!["a-suffix", "b-suffix"]);
        // Reached only by descending with the nested message's own descriptor.
        assert_eq!(result.address.unwrap().zip, "12345-suffix");
    }

    /// A well-known type stands for what it wraps: a StringValue is a string, an
    /// Int64Value is an int. Without unwrapping, every rule here fails - `size(this)` has no
    /// overload for a message - and a rule would have to be written against `this.value` in
    /// this client alone.
    #[test]
    fn well_known_types_bind_as_the_value_they_wrap() {
        let message = test::ValidationWellKnown {
            name: Some("widget".to_string()),
            count: Some(7),
            active: Some(true),
            big: Some(9_000_000_000_000_000_000),
        };
        let md = message.descriptor();
        let mut msg = DynamicMessage::new(md.clone());
        msg.transcode_from(&message).unwrap();
        let violations = validate_message(&CelValidator::new(), &md, &msg, None, false);
        assert!(
            violations.is_empty(),
            "expected no violations, got {violations:?}"
        );
    }

    /// And the rules still fire when the wrapped value fails them, so the test above is not
    /// passing merely because nothing was evaluated.
    #[test]
    fn well_known_type_rules_still_fire() {
        let message = test::ValidationWellKnown {
            name: Some(String::new()),
            count: Some(-1),
            active: Some(false),
            big: Some(0),
        };
        let md = message.descriptor();
        let mut msg = DynamicMessage::new(md.clone());
        msg.transcode_from(&message).unwrap();
        let violations = validate_message(&CelValidator::new(), &md, &msg, None, false);
        let mut names: Vec<&str> = violations.iter().map(|v| v.rule.name.as_str()).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            vec![
                "big_positive",
                "count_positive",
                "must_be_active",
                "name_not_empty"
            ]
        );
    }

    /// Timestamp and Duration cannot appear in a generated type here - prost maps them to
    /// prost_types, which does not implement the serde derives applied to generated code - so
    /// the conversion is exercised directly on a dynamic message.
    #[test]
    fn timestamp_and_duration_bind_as_cel_values() {
        use crate::rules::cel::cel_executor::from_protobuf_value_for_test;

        let pool = &crate::TEST_DESCRIPTOR_POOL;
        let ts_desc = pool
            .get_message_by_name("google.protobuf.Timestamp")
            .expect("timestamp.proto is imported by validation.proto");
        let mut ts = DynamicMessage::new(ts_desc);
        ts.set_field_by_name("seconds", prost_reflect::Value::I64(1_600_000_000));
        ts.set_field_by_name("nanos", prost_reflect::Value::I32(0));
        match from_protobuf_value_for_test(&prost_reflect::Value::Message(ts)) {
            cel::Value::Timestamp(t) => assert_eq!(t.timestamp(), 1_600_000_000),
            other => panic!("expected a CEL timestamp, got {other:?}"),
        }

        let dur_desc = pool
            .get_message_by_name("google.protobuf.Duration")
            .expect("duration.proto is imported by validation.proto");
        let mut dur = DynamicMessage::new(dur_desc);
        dur.set_field_by_name("seconds", prost_reflect::Value::I64(30));
        dur.set_field_by_name("nanos", prost_reflect::Value::I32(0));
        match from_protobuf_value_for_test(&prost_reflect::Value::Message(dur)) {
            cel::Value::Duration(d) => assert_eq!(d.num_seconds(), 30),
            other => panic!("expected a CEL duration, got {other:?}"),
        }
    }

    /// A `confluent.type.Decimal` message binds as a CEL Decimal, with the scale from its own
    /// field applied to the unscaled bytes (unscaled 1234, scale 2 == 12.34).
    #[test]
    fn decimal_message_binds_as_cel_decimal() {
        use crate::rules::cel::cel_executor::from_protobuf_value_for_test;
        use crate::rules::cel::decimal_funcs::to_decimal;
        use bigdecimal::BigDecimal;
        use std::str::FromStr;

        let pool = &crate::DESCRIPTOR_POOL;
        let dec_desc = pool
            .get_message_by_name("confluent.type.Decimal")
            .expect("decimal.proto is compiled into the descriptor pool");
        let mut dec = DynamicMessage::new(dec_desc);
        dec.set_field_by_name(
            "value",
            prost_reflect::Value::Bytes(vec![0x04u8, 0xd2].into()),
        );
        dec.set_field_by_name("scale", prost_reflect::Value::I32(2));
        let value = from_protobuf_value_for_test(&prost_reflect::Value::Message(dec));
        assert_eq!(
            to_decimal(&value).expect("binds as a Decimal"),
            BigDecimal::from_str("12.34").unwrap()
        );
    }

    /// Evaluates `expr` as a CEL rule - the kind that binds the message to `message` rather
    /// than to `this` - through the executor a serializer would use.
    fn eval_cel_rule<M: ReflectMessage>(message: &M, expr: &str) -> SerdeValue {
        let md = message.descriptor();
        let mut msg = DynamicMessage::new(md.clone());
        msg.transcode_from(message).unwrap();

        let rule = Rule {
            name: "r".to_string(),
            doc: None,
            kind: Some(Kind::Transform),
            mode: Some(Mode::Write),
            r#type: "CEL".to_string(),
            tags: None,
            params: None,
            expr: Some(expr.to_string()),
            on_success: None,
            on_failure: None,
            disabled: None,
        };
        let mut ctx = RuleContext::new(
            None,
            SerializationContext {
                topic: "test".to_string(),
                serde_type: SerdeType::Value,
                serde_format: SerdeFormat::Protobuf,
                headers: None,
            },
            None,
            None,
            None,
            "test-value".to_string(),
            Mode::Write,
            rule.clone(),
            0,
            vec![rule],
            None,
            None,
        );
        let executor = CelExecutor::new();
        let mut args = HashMap::new();
        args.insert(
            "message".to_string(),
            executor.message_binding(
                &ctx,
                &SerdeValue::Protobuf(prost_reflect::Value::Message(msg.clone())),
            ),
        );
        executor
            .execute(
                &mut ctx,
                &SerdeValue::Protobuf(prost_reflect::Value::Message(msg)),
                &args,
            )
            .unwrap()
    }

    /// True when a CEL rule answered with that boolean, rather than returning the message
    /// untouched - which is what a rule whose guard did not hold does.
    fn answered(result: &SerdeValue, expected: bool) -> bool {
        matches!(result, SerdeValue::Protobuf(prost_reflect::Value::Bool(b)) if *b == expected)
    }

    /// A CEL rule reads `has(message.field)` the same way a validation rule reads
    /// `has(this.field)`, and the same way the JVM client does - it hands the message to its
    /// engine, which answers from protobuf presence. Binding the message as a map with every
    /// key present would answer true for a field the producer never wrote.
    #[test]
    fn has_on_the_message_binding_reports_protobuf_presence() {
        let unset = test::ValidationOrder::default();
        let written = proto_order("ord-1234", 2, &["a"], Some("12345"));
        for expr in [
            "has(message.quantity)", // implicit-presence scalar
            "has(message.address)",  // message: explicit presence
            "has(message.items)",    // repeated: empty
        ] {
            assert!(
                answered(&eval_cel_rule(&unset, expr), false),
                "{expr} on an unset field"
            );
            assert!(
                answered(&eval_cel_rule(&written, expr), true),
                "{expr} on a written field"
            );
        }

        // A guarded rule is a `guard ; body` pair, which is not itself a CEL expression, so
        // both halves have to be scanned: a has() in the guard is answered from the same
        // bindings the body sees. A guard that does not hold leaves the message untouched.
        assert!(matches!(
            eval_cel_rule(&unset, "has(message.address) ; true"),
            SerdeValue::Protobuf(prost_reflect::Value::Message(_))
        ));
        assert!(answered(
            &eval_cel_rule(&written, "has(message.address) ; true"),
            true
        ));

        // A field the rule does not test is still readable at its default.
        assert!(answered(
            &eval_cel_rule(&unset, "message.quantity == 0"),
            true
        ));
    }

    /// Evaluates `expr` against `message` as a message-level rule.
    fn eval_rule<M: ReflectMessage>(
        message: &M,
        expr: &str,
    ) -> Result<ValidationRuleResult, SerdeError> {
        let md = message.descriptor();
        let mut msg = DynamicMessage::new(md.clone());
        msg.transcode_from(message).unwrap();
        let rule = crate::serdes::validation_rule::ValidationRule {
            name: "r".to_string(),
            doc: String::new(),
            expr: expr.to_string(),
            sql: String::new(),
        };
        CelValidator::new().execute(
            &rule,
            None,
            &crate::serdes::serde::SerdeValue::Protobuf(prost_reflect::Value::Message(msg)),
        )
    }

    /// `has()` reports protobuf presence. A message is bound to CEL as a map and `has()` on a
    /// map is a key-presence check, so the key of a field the rule tests has to be dropped
    /// when the field is unset - which is what the has()-path prescan decides.
    ///
    /// Every shape protobuf tracks presence for is covered: an implicit-presence scalar is
    /// unset at its default, a message when never written, a repeated field when empty.
    #[test]
    fn has_reports_protobuf_presence() {
        let unset = test::ValidationOrder::default();
        for expr in [
            "has(this.quantity)", // implicit-presence scalar
            "has(this.id)",       // implicit-presence string
            "has(this.address)",  // message: explicit presence
            "has(this.items)",    // repeated: empty
        ] {
            assert_eq!(
                eval_rule(&unset, expr).unwrap(),
                ValidationRuleResult::Bool(false),
                "{expr} on an unset field"
            );
        }

        let written = proto_order("ord-1234", 2, &["a"], Some("12345"));
        for expr in [
            "has(this.quantity)",
            "has(this.id)",
            "has(this.address)",
            "has(this.items)",
        ] {
            assert_eq!(
                eval_rule(&written, expr).unwrap(),
                ValidationRuleResult::Bool(true),
                "{expr} on a written field"
            );
        }
    }

    /// A field is still readable at its default when the rule does not test it, which is why
    /// the key cannot simply be dropped for every unset field. A nested read works too: an
    /// absent message reads as an empty one rather than a missing key.
    #[test]
    fn unset_fields_are_still_readable() {
        let unset = test::ValidationOrder::default();
        for expr in [
            "this.quantity == 0",
            "this.id == ''",
            "this.address.zip == ''",
            "size(this.items) == 0",
        ] {
            assert_eq!(
                eval_rule(&unset, expr).unwrap(),
                ValidationRuleResult::Bool(true),
                "{expr}"
            );
        }
    }

    /// Guarding a read with `has()` - the idiom the macro exists for - works, because CEL
    /// only evaluates the guarded branch when `has()` held, and the key is present then.
    #[test]
    fn has_guards_a_read_of_the_same_field() {
        let unset = test::ValidationOrder::default();
        assert_eq!(
            eval_rule(&unset, "has(this.quantity) ? this.quantity > 0 : true").unwrap(),
            ValidationRuleResult::Bool(true)
        );
        let written = proto_order("ord-1234", 2, &["a"], Some("12345"));
        assert_eq!(
            eval_rule(&written, "has(this.quantity) ? this.quantity > 0 : true").unwrap(),
            ValidationRuleResult::Bool(true)
        );
    }

    /// The limit of binding a message as a map: one key cannot be both absent, so `has()`
    /// answers false, and present, so a direct read resolves. The key is dropped, so a rule
    /// that reads the field on the branch where `has()` was false fails rather than answering
    /// - loudly, and only for an expression that contradicts itself.
    #[test]
    fn reading_a_field_tested_by_has_fails_when_it_is_unset() {
        let unset = test::ValidationOrder::default();
        let err = eval_rule(&unset, "has(this.quantity) || this.quantity == 0").unwrap_err();
        assert!(
            format!("{err:?}").contains("No such key"),
            "expected a missing-key error, got {err:?}"
        );
    }

    /// A `has()` inside a comprehension is rooted at the comprehension's variable, so the
    /// prescan has to follow that variable back to the collection it iterates. Without
    /// that, no path is recorded for the element's field, its key is always present, and
    /// `has()` answers true for every element whether or not the field was written.
    #[test]
    fn has_inside_a_comprehension_reports_presence() {
        let unset = test::ValidationParent {
            children: vec![test::ValidationChild::default(); 2],
            ..Default::default()
        };
        for expr in [
            "this.children.all(c, !has(c.nickname))", // explicit presence
            "this.children.all(c, !has(c.count))",    // implicit presence
            "!this.children.exists(c, has(c.nickname))",
        ] {
            assert_eq!(
                eval_rule(&unset, expr).unwrap(),
                ValidationRuleResult::Bool(true),
                "{expr} over unwritten children"
            );
        }

        let written = test::ValidationParent {
            children: vec![
                test::ValidationChild {
                    nickname: Some("a".to_string()),
                    count: 1,
                },
                test::ValidationChild::default(),
            ],
            ..Default::default()
        };
        assert_eq!(
            eval_rule(&written, "this.children.exists(c, has(c.nickname))").unwrap(),
            ValidationRuleResult::Bool(true),
            "the written child is found"
        );
        assert_eq!(
            eval_rule(&written, "this.children.all(c, has(c.count))").unwrap(),
            ValidationRuleResult::Bool(false),
            "the child left at the default is not"
        );
    }

    /// The element's fields are still readable at their defaults inside a comprehension, the
    /// same as anywhere else: only the path a rule tests with `has()` loses its key.
    #[test]
    fn comprehension_elements_are_still_readable() {
        let unset = test::ValidationParent {
            children: vec![test::ValidationChild::default(); 2],
            ..Default::default()
        };
        assert_eq!(
            eval_rule(&unset, "this.children.all(c, c.count == 0)").unwrap(),
            ValidationRuleResult::Bool(true)
        );
    }

    /// A message that refers to itself is bound without the expansion of absent fields
    /// running away: `child` is unset, so it is expanded from its default, which has a
    /// `child` of its own. Every rule on such a message used to abort the process with a
    /// stack overflow - including one that never mentions the recursive field.
    #[test]
    fn recursive_message_binds_without_unbounded_expansion() {
        let leaf = test::ValidationNode {
            name: "root".to_string(),
            child: None,
        };
        assert_eq!(
            eval_rule(&leaf, "size(this.name) > 0").unwrap(),
            ValidationRuleResult::Bool(true)
        );

        // The written part of the chain is still walked in full; only the absent tail stops.
        let nested = test::ValidationNode {
            name: "root".to_string(),
            child: Some(Box::new(test::ValidationNode {
                name: "middle".to_string(),
                child: Some(Box::new(test::ValidationNode {
                    name: "leaf".to_string(),
                    child: None,
                })),
            })),
        };
        assert_eq!(
            eval_rule(&nested, "this.child.child.name == 'leaf'").unwrap(),
            ValidationRuleResult::Bool(true)
        );

        // And presence still reports what protobuf reports.
        assert_eq!(
            eval_rule(&leaf, "has(this.child)").unwrap(),
            ValidationRuleResult::Bool(false)
        );
        assert_eq!(
            eval_rule(&nested, "has(this.child)").unwrap(),
            ValidationRuleResult::Bool(true)
        );
    }

    /// `has()` reaches an element through an index as readily as through a comprehension
    /// variable, and the element is reached by the path of the collection holding it, so
    /// both forms name the same field.
    #[test]
    fn has_through_an_index_reports_protobuf_presence() {
        // The indexed element must be present for `has()` to reach through it: indexing an
        // absent map key is a no-such-key error, so `by_name` carries a present-but-unwritten
        // child under 'a', mirroring the present `children[0]`.
        let unset = test::ValidationParent {
            children: vec![test::ValidationChild::default()],
            by_name: [("a".to_string(), test::ValidationChild::default())]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        for expr in [
            "!has(this.children[0].nickname)",
            "!has(this.children[0].count)",
            "!has(this.by_name['a'].nickname)",
        ] {
            assert_eq!(
                eval_rule(&unset, expr).unwrap(),
                ValidationRuleResult::Bool(true),
                "{expr} over an unwritten field"
            );
        }

        let written = test::ValidationParent {
            children: vec![test::ValidationChild {
                nickname: Some("a".to_string()),
                count: 1,
            }],
            by_name: [(
                "a".to_string(),
                test::ValidationChild {
                    nickname: Some("a".to_string()),
                    count: 1,
                },
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        for expr in [
            "has(this.children[0].nickname)",
            "has(this.children[0].count)",
            "has(this.by_name['a'].nickname)",
        ] {
            assert_eq!(
                eval_rule(&written, expr).unwrap(),
                ValidationRuleResult::Bool(true),
                "{expr} over a written field"
            );
        }
    }

    /// A wrapper field carries null-or-value: unset is how a producer says "no value", as
    /// distinct from the empty string or zero that an ordinary message's default would give.
    /// cel-go returns null for one that is unset, and protovalidate-cc asks cel-cpp for the
    /// same, so a rule reads the distinction the field was declared for.
    #[test]
    fn unset_wrapper_fields_read_as_null() {
        let unset = test::ValidationWellKnown::default();
        for expr in [
            "this.name == null",
            "this.count == null",
            "this.active == null",
            "this.big == null",
        ] {
            assert_eq!(
                eval_rule(&unset, expr).unwrap(),
                ValidationRuleResult::Bool(true),
                "{expr} on an unset wrapper"
            );
        }
        // Not the zero value the message's default would have unwrapped to.
        assert_eq!(
            eval_rule(&unset, "this.name == ''").unwrap(),
            ValidationRuleResult::Bool(false)
        );

        // A written wrapper is still the value it wraps, not a message and not null.
        let written = test::ValidationWellKnown {
            name: Some("a".to_string()),
            count: Some(7),
            active: Some(true),
            big: Some(u64::MAX),
        };
        for expr in [
            "this.name == 'a'",
            "this.count == 7",
            "this.active",
            "this.big == 18446744073709551615u",
        ] {
            assert_eq!(
                eval_rule(&written, expr).unwrap(),
                ValidationRuleResult::Bool(true),
                "{expr} on a written wrapper"
            );
        }

        // Presence is unchanged: an unset wrapper is absent either way.
        assert_eq!(
            eval_rule(&unset, "has(this.name)").unwrap(),
            ValidationRuleResult::Bool(false)
        );
        assert_eq!(
            eval_rule(&written, "has(this.name)").unwrap(),
            ValidationRuleResult::Bool(true)
        );
    }

    /// The paths a rule tests, as the prescan reads them off the AST. A comprehension
    /// variable resolves to the path of its range, nested comprehensions compose, and a
    /// variable standing for something outside the message - a map key, the accumulator, a
    /// range that is not itself a field - shadows the binding rather than borrowing its path.
    #[test]
    fn presence_paths_follow_comprehension_variables() {
        use crate::rules::cel::cel_executor::collect_has_paths;
        let paths = |expr: &str| collect_has_paths(expr, "this");
        let path = |parts: [&str; 2]| vec![parts[0].to_string(), parts[1].to_string()];

        assert!(
            paths("this.children.all(c, has(c.nickname))")
                .contains(&path(["children", "nickname"]))
        );
        assert!(
            paths("this.children.all(c, has(c.only.nickname))").contains(&vec![
                "children".to_string(),
                "only".to_string(),
                "nickname".to_string()
            ])
        );
        // A comprehension inside a comprehension: the inner range is reached through the
        // outer variable.
        assert!(
            paths("this.children.all(c, c.children.all(d, has(d.nickname)))").contains(&vec![
                "children".to_string(),
                "children".to_string(),
                "nickname".to_string()
            ])
        );
        // Both roots in one expression.
        let both = paths("has(this.only.nickname) && this.children.all(c, has(c.count))");
        assert!(both.contains(&path(["only", "nickname"])));
        assert!(both.contains(&path(["children", "count"])));
        // A range that names nothing under the binding leaves its variable standing for
        // nothing, even when the name is the binding's own.
        assert!(paths("[1, 2].all(this, has(this.count))").is_empty());
    }

    fn validate_proto(message: &ValidationOrder, fail_fast: bool) -> Vec<ValidationRuleError> {
        let md = message.descriptor();
        let mut msg = DynamicMessage::new(md.clone());
        msg.transcode_from(message).unwrap();
        let validator = CelValidator::new();
        // The message is already in the schema's terms here, so there is no separate view.
        validate_message(&validator, &md, &msg, None, fail_fast)
    }

    /// Rebuilds the test descriptor set with `mutate` applied to validation.proto, so a test
    /// can pair a registered schema against the generated types the way use.latest.version
    /// does. The result is a pool distinct from the generated one.
    fn rebuilt_validation_pool(mutate: impl FnOnce(&mut FileDescriptorProto)) -> DescriptorPool {
        let mut set = FileDescriptorSet::decode(TEST_FILE_DESCRIPTOR_SET).unwrap();
        let file = set
            .file
            .iter_mut()
            .find(|f| f.name().ends_with("validation.proto"))
            .unwrap();
        mutate(file);
        let mut pool = DescriptorPool::global();
        pool.add_file_descriptor_set(set).unwrap();
        pool
    }

    fn message_of<'a>(file: &'a mut FileDescriptorProto, name: &str) -> &'a mut DescriptorProto {
        file.message_type
            .iter_mut()
            .find(|m| m.name() == name)
            .unwrap()
    }

    /// A message read through the registered schema, as validate_inline_rules produces it.
    fn schema_view(schema_md: &MessageDescriptor, msg: &DynamicMessage) -> DynamicMessage {
        let mut view = DynamicMessage::new(schema_md.clone());
        view.transcode_from(msg).unwrap();
        view
    }

    #[test]
    fn test_needs_schema_view_only_when_the_descriptors_differ() {
        let order = proto_order("ord-1234", 1, &["a"], Some("12345"));
        let runtime_md = order.descriptor();

        // Structurally identical, but a distinct descriptor object: nothing to gain from a
        // re-read, so it is skipped even though the identity check does not match.
        let same = rebuilt_validation_pool(|_| {})
            .get_message_by_name(runtime_md.full_name())
            .unwrap();
        assert_ne!(same, runtime_md);
        assert!(!needs_schema_view(&same, &runtime_md));

        // A renamed field: the values are the same, but a rule cannot read them by the
        // schema's name without a re-read.
        let renamed = rebuilt_validation_pool(|file| {
            let message = message_of(file, "ValidationOrder");
            let field = message.field.iter_mut().find(|f| f.number() == 1).unwrap();
            field.name = Some("renamed_id".to_string());
            field.json_name = Some("renamedId".to_string());
        })
        .get_message_by_name(runtime_md.full_name())
        .unwrap();
        assert!(needs_schema_view(&renamed, &runtime_md));

        // A field only the schema declares: adding a field is a compatible change, and a rule
        // may reference the added field expecting the schema's default for it.
        let added = rebuilt_validation_pool(|file| {
            let message = message_of(file, "ValidationOrder");
            let mut field = message.field[0].clone();
            field.name = Some("added".to_string());
            field.json_name = Some("added".to_string());
            field.number = Some(99);
            field.options = None;
            message.field.push(field);
        })
        .get_message_by_name(runtime_md.full_name())
        .unwrap();
        assert!(needs_schema_view(&added, &runtime_md));

        // A field only the caller declares is ignored: no rule can name it, and the walk
        // skips it.
        let dropped = rebuilt_validation_pool(|file| {
            let message = message_of(file, "ValidationOrder");
            message.field.retain(|f| f.number() != 5);
        })
        .get_message_by_name(runtime_md.full_name())
        .unwrap();
        assert!(!needs_schema_view(&dropped, &runtime_md));
    }

    #[test]
    fn test_validation_nested_message_rule_sees_schema_names_under_a_rename() {
        // A rule that binds `this` to a nested message needs that message in the schema's
        // terms, not just the top-level one. The registered schema here is the real one, rules
        // and all; it is the producer's type that has the field under a different name, which
        // is what a compatible rename looks like from the serializer's side.
        //
        // (The rules have to live on the schema side: a descriptor set round-tripped through
        // prost_types loses the confluent.Meta extensions, since prost keeps no unknown
        // fields, so a rebuilt pool carries no rules at all.)
        let order = proto_order("ord-1234", 1, &["a"], Some("12345"));
        let schema_md = order.descriptor();
        let runtime_md = rebuilt_validation_pool(|file| {
            let message = message_of(file, "ValidationAddress");
            let field = message.field.iter_mut().find(|f| f.number() == 1).unwrap();
            field.name = Some("renamed_zip".to_string());
            field.json_name = Some("renamedZip".to_string());
        })
        .get_message_by_name(schema_md.full_name())
        .unwrap();
        assert!(needs_schema_view(&schema_md, &runtime_md));

        // Build the message the producer would: its address names the field renamed_zip.
        let mut msg = DynamicMessage::new(runtime_md.clone());
        msg.transcode_from(&order).unwrap();
        let view = schema_view(&schema_md, &msg);

        let violations =
            validate_message(&CelValidator::new(), &schema_md, &msg, Some(&view), false);

        // zip_present is declared on ValidationAddress and reads `this.zip`, which only
        // resolves if the nested message was handed over in the schema's terms.
        assert!(violations.is_empty(), "{violations:?}");
    }

    fn validating_registry() -> RuleRegistry {
        let rule_registry = RuleRegistry::new();
        rule_registry.register_executor(CelExecutor::new());
        rule_registry.register_validation_executor(CelValidator::new());
        rule_registry
    }

    #[test]
    fn test_validation_valid_message_has_no_violations() {
        let message = proto_order("ord-1234", 2, &["a", "b"], Some("12345"));
        assert_eq!(validate_proto(&message, false), vec![]);
    }

    #[test]
    fn test_validation_collects_every_violation() {
        let message = proto_order("x", -1, &["a", ""], Some("abc"));
        let violations = validate_proto(&message, false);

        // Fields are walked in declaration order: id, quantity, items, address.
        assert_eq!(violations.len(), 6, "{violations:?}");
        assert_eq!(violations[0].rule.name, "quantity_matches_items");
        assert_eq!(violations[0].field_path, "");
        assert_eq!(violations[1].rule.name, "id_prefix");
        assert_eq!(violations[1].field_path, "id");
        assert_eq!(violations[2].rule.name, "id_length");
        assert_eq!(violations[2].message, "id is too short");
        assert_eq!(violations[3].rule.name, "positive_quantity");
        assert_eq!(violations[3].field_path, "quantity");
        // A repeated field's own rules see the whole list, so the violation is reported
        // against the field rather than an element.
        assert_eq!(violations[4].rule.name, "item_not_empty");
        assert_eq!(violations[4].field_path, "items");
        assert_eq!(violations[5].rule.name, "zip_digits");
        assert_eq!(violations[5].field_path, "address.zip");
    }

    #[test]
    fn test_validation_validates_nested_messages_and_map_values() {
        let mut message = proto_order("ord-1234", 1, &["a"], Some("abc"));
        message.scores.insert("good".to_string(), 1);
        message.scores.insert("bad".to_string(), -1);
        let violations = validate_proto(&message, false);

        assert_eq!(violations.len(), 2, "{violations:?}");
        assert_eq!(violations[0].rule.name, "zip_digits");
        assert_eq!(violations[0].field_path, "address.zip");
        // As for a repeated field, a map field's own rules see the whole map.
        assert_eq!(violations[1].rule.name, "score_not_negative");
        assert_eq!(violations[1].field_path, "scores");
    }

    /// A field-level rule on a repeated or map field is evaluated once, with the whole
    /// collection bound to `this` - matching the JVM client - rather than once per element.
    /// A rule about the elements is therefore written as a comprehension over them.
    #[test]
    fn test_validation_collection_rules_see_the_whole_collection() {
        let mut message = proto_order("ord-1234", 2, &["a", "b"], Some("12345"));
        message.scores.insert("ok".to_string(), 1);
        assert!(validate_proto(&message, false).is_empty());

        // One empty element fails the comprehension, and the violation is reported
        // against the field, once.
        let with_empty = proto_order("ord-1234", 2, &["a", ""], Some("12345"));
        let violations = validate_proto(&with_empty, false);
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert_eq!(violations[0].rule.name, "item_not_empty");
        assert_eq!(violations[0].field_path, "items");
        assert!(violations[0].cause.is_empty(), "{violations:?}");

        // An empty map is bound as an empty map, not skipped and not an error.
        let no_scores = proto_order("ord-1234", 2, &["a", "b"], Some("12345"));
        assert!(validate_proto(&no_scores, false).is_empty());

        // A negative entry fails the comprehension over the map's keys.
        let mut negative = proto_order("ord-1234", 2, &["a", "b"], Some("12345"));
        negative.scores.insert("bad".to_string(), -1);
        let map_violations = validate_proto(&negative, false);
        assert_eq!(map_violations.len(), 1, "{map_violations:?}");
        assert_eq!(map_violations[0].rule.name, "score_not_negative");
        assert_eq!(map_violations[0].field_path, "scores");
        assert!(map_violations[0].cause.is_empty(), "{map_violations:?}");
    }

    #[test]
    fn test_validation_preserves_unsigned_values() {
        // u64::MAX narrowed to i64 would be negative, so `this > 0` would wrongly fail.
        let mut message = proto_order("ord-1234", 1, &["a"], Some("12345"));
        message.serial = u64::MAX;
        assert_eq!(validate_proto(&message, false), vec![]);

        // and zero still fails the rule, so the check is really running
        message.serial = 0;
        let violations = validate_proto(&message, false);
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert_eq!(violations[0].rule.name, "serial_positive");
    }

    #[test]
    fn test_validation_fail_fast_stops_at_first_violation() {
        let message = proto_order("x", -1, &["a", ""], Some("abc"));
        assert_eq!(validate_proto(&message, true).len(), 1);
    }

    #[test]
    fn test_validation_skips_rules_on_unset_message_fields() {
        // address is unset, so the nested zip rule must not be invoked.
        let message = proto_order("ord-1234", 1, &["a"], None);
        assert_eq!(validate_proto(&message, false), vec![]);
    }

    #[tokio::test]
    async fn test_validation_serializer_rejects_invalid_message() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let mut ser_conf = SerializerConfig::default();
        ser_conf.validation_rules_execution = ValidationRulesExecution::AfterDomainRules;
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(validating_registry()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };

        let valid = proto_order("ord-1234", 2, &["a", "b"], Some("12345"));
        assert!(ser.serialize(&ser_ctx, &valid).await.is_ok());

        let invalid = proto_order("bad", 2, &["a", "b"], Some("12345"));
        let err = ser.serialize(&ser_ctx, &invalid).await.unwrap_err();
        assert!(
            matches!(err, SerdeError::ValidationRules(_)),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_validation_allows_defaulted_proto3_scalars() {
        // quantity and items are both at their proto3 defaults, so
        // `this.quantity == size(this.items)` holds; the message-level rule must be able to
        // see them rather than failing with "no such key".
        let message = ValidationOrder {
            id: "ord-1234".to_string(),
            quantity: 0,
            items: vec![],
            address: None,
            scores: HashMap::new(),
            serial: 1,
        };
        let violations = validate_proto(&message, false);

        assert!(
            violations.iter().all(|v| v.cause.is_empty()),
            "no rule should fail to evaluate: {violations:?}"
        );
        assert!(
            !violations
                .iter()
                .any(|v| v.rule.name == "quantity_matches_items"),
            "{violations:?}"
        );
        // quantity = 0 still legitimately fails `this > 0`.
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert_eq!(violations[0].rule.name, "positive_quantity");
    }

    #[tokio::test]
    async fn test_validation_uses_the_selected_schemas_descriptor() {
        let client_conf = ClientConfig::new(vec!["mock://".to_string()]);
        let client = MockSchemaRegistryClient::new(client_conf);
        let invalid = proto_order("bad", 2, &["a", "b"], Some("12345"));
        let schema = Schema {
            schema_type: Some("PROTOBUF".to_string()),
            references: None,
            metadata: None,
            rule_set: None,
            schema: schema_to_str(&invalid.descriptor().parent_file()).unwrap(),
        };
        client
            .register_schema("test-value", &schema, false)
            .await
            .unwrap();

        let mut ser_conf = SerializerConfig::new(
            false,
            Some(SchemaSelector::LatestVersion),
            true,
            false,
            HashMap::new(),
        );
        ser_conf.validation_rules_execution = ValidationRulesExecution::AfterDomainRules;
        let ser = ProtobufSerializer::with_reference_subject_name_strategy(
            &client,
            default_reference_subject_name_strategy,
            Some(validating_registry()),
            ser_conf,
        )
        .unwrap();
        let ser_ctx = SerializationContext {
            topic: "test".to_string(),
            serde_type: SerdeType::Value,
            serde_format: SerdeFormat::Protobuf,
            headers: None,
        };

        // Rules are read from the descriptor parsed out of the selected registry schema,
        // not from the producer's locally generated one.
        let err = ser.serialize(&ser_ctx, &invalid).await.unwrap_err();
        assert!(
            matches!(err, SerdeError::ValidationRules(_)),
            "unexpected error: {err}"
        );

        let valid = proto_order("ord-1234", 2, &["a", "b"], Some("12345"));
        assert!(ser.serialize(&ser_ctx, &valid).await.is_ok());
    }

    // ---- Shared protobuf value-type fixture (parity.proto) ----
    //
    // Originally built for a cross-client C1-C7 sweep; the sweep is recorded in
    // ~/Documents/cel-rules-parity.md and gone, but the fixture stayed because the value-type
    // tests below are built on it.

    // Built straight from the descriptor pool rather than from prost structs: the test
    // codegen derives serde on every generated type, and prost maps google.protobuf.Timestamp
    // to prost_types::Timestamp, which implements neither. The file already notes this
    // limitation for ValidationWellKnown. DynamicMessage sidesteps it entirely.
    fn parity_pool_msg(name: &str) -> DynamicMessage {
        let md = crate::TEST_DESCRIPTOR_POOL
            .get_message_by_name(name)
            .unwrap_or_else(|| panic!("{name} is compiled into the test descriptor pool"));
        DynamicMessage::new(md)
    }

    fn parity_decimal() -> prost_reflect::Value {
        let mut d = parity_pool_msg("confluent.type.Decimal");
        d.set_field_by_name(
            "value",
            prost_reflect::Value::Bytes(vec![0x04u8, 0xd2].into()),
        );
        d.set_field_by_name("precision", prost_reflect::Value::U32(8));
        d.set_field_by_name("scale", prost_reflect::Value::I32(2));
        prost_reflect::Value::Message(d)
    }

    fn parity_variant() -> prost_reflect::Value {
        let v = crate::serdes::variant::Variant::parse_json(r#"{"name":"alice"}"#).unwrap();
        let mut d = parity_pool_msg("confluent.type.Variant");
        d.set_field_by_name(
            "metadata",
            prost_reflect::Value::Bytes(v.metadata_bytes().to_vec().into()),
        );
        d.set_field_by_name(
            "value",
            prost_reflect::Value::Bytes(v.value_bytes().to_vec().into()),
        );
        prost_reflect::Value::Message(d)
    }

    fn parity_ts() -> prost_reflect::Value {
        let mut d = parity_pool_msg("google.protobuf.Timestamp");
        d.set_field_by_name("seconds", prost_reflect::Value::I64(1_700_000_000));
        d.set_field_by_name("nanos", prost_reflect::Value::I32(123_000_000));
        prost_reflect::Value::Message(d)
    }

    fn parity_record(name: &str) -> DynamicMessage {
        let mut m = parity_pool_msg(name);
        m.set_field_by_name("amount", parity_decimal());
        m.set_field_by_name("ts", parity_ts());
        m.set_field_by_name("data", parity_variant());
        m.set_field_by_name("plain", prost_reflect::Value::String("hi".to_string()));
        m
    }

    fn parity_plain() -> DynamicMessage {
        parity_record("parity.ParityPlain")
    }

    fn parity_field_ctx(expr: &str, kind: Kind, tags: Option<Vec<String>>) -> RuleContext {
        let rule = Rule {
            name: "r".to_string(),
            doc: None,
            kind: Some(kind),
            mode: Some(Mode::Write),
            r#type: "CEL_FIELD".to_string(),
            tags,
            params: None,
            expr: Some(expr.to_string()),
            on_success: None,
            on_failure: None,
            disabled: None,
        };
        RuleContext::new(
            None,
            SerializationContext {
                topic: "test".to_string(),
                serde_type: SerdeType::Value,
                serde_format: SerdeFormat::Protobuf,
                headers: None,
            },
            None,
            None,
            None,
            "test-value".to_string(),
            Mode::Write,
            rule.clone(),
            0,
            vec![rule],
            None,
            None,
        )
    }

    /// A *repeated* value-type field is a list of single values, not a list of records.
    ///
    /// The list arm of the walk descended into each element as a message, so the walk reached
    /// value/scale one at a time, the rule tagged for the field never fired, and the field came
    /// back **unchanged with no error** - a silent no-op. #4538 gave the scalar case its leaf
    /// handling; a list never reached it. The reference answers
    /// `[2.11, 3.22]`.
    fn c9_containers(first: i64, inner: i64) -> DynamicMessage {
        // Two's-complement, not magnitude: a leading byte with the high bit set reads back
        // NEGATIVE, so 222 (0xDE) would go in as -34 and every assertion below would be
        // measuring the wrong input - `decimals.add(-0.34, 1.00)` is 0.66, which looks
        // indistinguishable from a client dropping a byte.
        let dec = |unscaled: i64| {
            let dd = crate::TEST_DESCRIPTOR_POOL
                .get_message_by_name("confluent.type.Decimal")
                .unwrap();
            let mut d = DynamicMessage::new(dd);
            let mut raw: Vec<u8> = unscaled
                .to_be_bytes()
                .iter()
                .skip_while(|b| **b == 0)
                .copied()
                .collect();
            if raw.first().is_some_and(|b| b & 0x80 != 0) {
                raw.insert(0, 0);
            }
            d.set_field_by_name("value", prost_reflect::Value::Bytes(raw.into()));
            d.set_field_by_name("precision", prost_reflect::Value::U32(8));
            d.set_field_by_name("scale", prost_reflect::Value::I32(2));
            d
        };
        let md = crate::TEST_DESCRIPTOR_POOL
            .get_message_by_name("parity.ValueTypeContainers")
            .unwrap();
        let mut m = DynamicMessage::new(md);
        m.set_field_by_name("label", prost_reflect::Value::String("hi".to_string()));
        m.set_field_by_name(
            "amounts",
            prost_reflect::Value::List(vec![
                prost_reflect::Value::Message(dec(first)),
                prost_reflect::Value::Message(dec(222)),
            ]),
        );
        let nd = crate::TEST_DESCRIPTOR_POOL
            .get_message_by_name("parity.ValueTypeNested")
            .unwrap();
        let mut n = DynamicMessage::new(nd);
        n.set_field_by_name("inner", prost_reflect::Value::Message(dec(inner)));
        m.set_field_by_name("nested", prost_reflect::Value::Message(n));
        m
    }

    async fn c9_run(expr: &str, kind: Kind) -> Result<Vec<String>, SerdeError> {
        let mut ctx = parity_field_ctx(expr, kind, Some(vec!["AMOUNTS".to_string()]));
        ctx.rule_registry = Some(RuleRegistry::new());
        if let Some(r) = &ctx.rule_registry {
            r.register_executor(CelFieldExecutor::new());
        }
        let msg = c9_containers(111, 444);
        let desc = msg.descriptor();
        let out = transform(&mut ctx, &desc, &prost_reflect::Value::Message(msg)).await?;
        let prost_reflect::Value::Message(m) = out else {
            panic!("expected a message")
        };
        Ok(m.get_field_by_name("amounts")
            .and_then(|l| {
                l.as_list().map(|xs| {
                    xs.iter()
                        .map(|v| {
                            let prost_reflect::Value::Message(d) = v else {
                                return "?".to_string();
                            };
                            let bytes = d
                                .get_field_by_name("value")
                                .and_then(|b| b.as_bytes().map(|x| x.to_vec()))
                                .unwrap_or_default();
                            let mut n: i128 = 0;
                            for b in &bytes {
                                n = (n << 8) | (*b as i128);
                            }
                            if bytes.first().is_some_and(|b| b & 0x80 != 0) {
                                n -= 1i128 << (8 * bytes.len());
                            }
                            n.to_string()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .unwrap_or_default())
    }

    #[tokio::test]
    async fn repeated_decimal_transform_rebuilds_every_element() {
        let got = c9_run(
            r#"decimals.add(decimal(value), decimal("1.00"))"#,
            Kind::Transform,
        )
        .await
        .unwrap();
        assert_eq!(got, vec!["211", "322"], "2.11 and 3.22 at scale 2");
    }

    /// The must-pass twin: an identity rule hands back the message it was given, and the
    /// per-element path has to accept that as readily as a computed decimal.
    #[tokio::test]
    async fn repeated_decimal_identity_transform_round_trips() {
        let got = c9_run("value", Kind::Transform).await.unwrap();
        assert_eq!(got, vec!["111", "222"]);
    }

    /// A scalar condition over a repeated field passes even when it is false for every element:
    /// the reference collects the per-element verdicts into a list and tests
    /// `Boolean.FALSE.equals(list)`, which a list never satisfies.
    /// The verdict must not be written into the list either.
    #[tokio::test]
    async fn repeated_decimal_condition_verdict_is_discarded() {
        let got = c9_run(
            r#"decimals.gt(decimal(value), decimal("100.00"))"#,
            Kind::Condition,
        )
        .await
        .expect("a false condition over a repeated field must not fail");
        assert_eq!(
            got,
            vec!["111", "222"],
            "a condition must not touch the elements"
        );
    }

    fn amount_map_decimal(unscaled: i64, scale: i32) -> DynamicMessage {
        let dd = crate::TEST_DESCRIPTOR_POOL
            .get_message_by_name("confluent.type.Decimal")
            .unwrap();
        let mut d = DynamicMessage::new(dd);
        let mut raw: Vec<u8> = unscaled
            .to_be_bytes()
            .iter()
            .skip_while(|b| **b == 0)
            .copied()
            .collect();
        if raw.first().is_some_and(|b| b & 0x80 != 0) {
            raw.insert(0, 0);
        }
        d.set_field_by_name("value", prost_reflect::Value::Bytes(raw.into()));
        d.set_field_by_name("precision", prost_reflect::Value::U32(8));
        d.set_field_by_name("scale", prost_reflect::Value::I32(scale));
        d
    }

    async fn amount_map_run(expr: &str, kind: Kind) -> Result<Vec<(String, String)>, SerdeError> {
        amount_map_run_tags(expr, kind, Some(vec!["AMOUNTMAP".to_string()])).await
    }

    async fn amount_map_run_tags(
        expr: &str,
        kind: Kind,
        tags: Option<Vec<String>>,
    ) -> Result<Vec<(String, String)>, SerdeError> {
        let mut ctx = parity_field_ctx(expr, kind, tags);
        ctx.rule_registry = Some(RuleRegistry::new());
        if let Some(r) = &ctx.rule_registry {
            r.register_executor(CelFieldExecutor::new());
        }
        let md = crate::TEST_DESCRIPTOR_POOL
            .get_message_by_name("parity.ValueTypeContainers")
            .unwrap();
        let mut m = DynamicMessage::new(md);
        let mut map = HashMap::new();
        map.insert(
            prost_reflect::MapKey::String("a".to_string()),
            prost_reflect::Value::Message(amount_map_decimal(210, 2)),
        );
        m.set_field_by_name("amount_map", prost_reflect::Value::Map(map));
        let desc = m.descriptor();
        let out = transform(&mut ctx, &desc, &prost_reflect::Value::Message(m)).await?;
        let prost_reflect::Value::Message(m) = out else {
            panic!("expected a message")
        };
        let mut got: Vec<(String, String)> = m
            .get_field_by_name("amount_map")
            .and_then(|v| {
                v.as_map().map(|entries| {
                    entries
                        .iter()
                        .map(|(k, v)| {
                            let key = match k {
                                prost_reflect::MapKey::String(s) => s.clone(),
                                other => format!("{other:?}"),
                            };
                            let prost_reflect::Value::Message(d) = v else {
                                return (key, "?".to_string());
                            };
                            let bytes = d
                                .get_field_by_name("value")
                                .and_then(|b| b.as_bytes().map(|x| x.to_vec()))
                                .unwrap_or_default();
                            let mut n: i128 = 0;
                            for b in &bytes {
                                n = (n << 8) | (*b as i128);
                            }
                            if bytes.first().is_some_and(|b| b & 0x80 != 0) {
                                n -= 1i128 << (8 * bytes.len());
                            }
                            (key, n.to_string())
                        })
                        .collect::<Vec<_>>()
                })
            })
            .unwrap_or_default();
        got.sort();
        Ok(got)
    }

    /// A `map<_, confluent.type.Decimal>` holds single values, exactly like a repeated decimal,
    /// so the tagged rule ought to run on the value rather than descending into value/scale.
    /// The transform walk now handles that, but the rule still never reaches the field:
    /// `get_type` reports a map field as `FieldType::Map`, which `CelFieldExecutor` skips as
    /// non-primitive. The Java reference does exactly the same (`Type.MAP(false)`), so making
    /// this fire is a cross-client contract change, not a local fix.
    #[ignore = "blocked on a cross-client decision: a map field reports FieldType::Map, which \
                the field executor skips - the Java reference behaves identically"]
    #[tokio::test]
    async fn map_decimal_transform_rebuilds_every_entry() {
        let got = amount_map_run(
            r#"decimals.add(decimal(value), decimal("1.00"))"#,
            Kind::Transform,
        )
        .await
        .unwrap();
        assert_eq!(got, vec![("a".to_string(), "310".to_string())]);
    }

    #[tokio::test]
    async fn map_decimal_identity_transform_round_trips() {
        let got = amount_map_run("value", Kind::Transform).await.unwrap();
        assert_eq!(got, vec![("a".to_string(), "210".to_string())]);
    }

    // ---- Message-level CEL transforms over protobuf (C6/C7) ----------------------------
    //
    // The rule returns a map and the message is rebuilt from it. Before this the result fell
    // through `to_serde_value`, whose protobuf arm turns a CEL map into a prost_reflect Map
    // and whose catch-all turns an unrecognised value into empty bytes - so a decimal and a
    // timestamp were not merely unwritten, they were replaced with b"".
    //
    // The transform has replace semantics: the map is the new message, so a field the rule
    // does not name is dropped and a null clears its field.

    fn parity_msg_transform(expr: &str, msg: DynamicMessage) -> DynamicMessage {
        let rule = Rule {
            name: "r".to_string(),
            doc: None,
            kind: Some(Kind::Transform),
            mode: Some(Mode::Write),
            r#type: "CEL".to_string(),
            tags: None,
            params: None,
            expr: Some(expr.to_string()),
            on_success: None,
            on_failure: None,
            disabled: None,
        };
        let mut ctx = RuleContext::new(
            None,
            SerializationContext {
                topic: "test".to_string(),
                serde_type: SerdeType::Value,
                serde_format: SerdeFormat::Protobuf,
                headers: None,
            },
            None,
            None,
            None,
            "test-value".to_string(),
            Mode::Write,
            rule.clone(),
            0,
            vec![rule],
            None,
            None,
        );
        let input = SerdeValue::Protobuf(prost_reflect::Value::Message(msg));
        let executor = CelExecutor::new();
        let mut args = HashMap::new();
        args.insert(
            "message".to_string(),
            executor.message_binding(&ctx, &input),
        );
        match executor.execute(&mut ctx, &input, &args).unwrap() {
            SerdeValue::Protobuf(prost_reflect::Value::Message(m)) => m,
            other => panic!("expected the message to be rebuilt, got {other:?}"),
        }
    }

    fn parity_field_bytes(m: &DynamicMessage, field: &str, inner: &str) -> Vec<u8> {
        let outer = m.get_field_by_name(field).expect("field present");
        let msg = outer.as_message().expect("a message");
        msg.get_field_by_name(inner)
            .expect("inner field")
            .as_bytes()
            .expect("bytes")
            .to_vec()
    }

    const ALL_FIELDS: &str = r#""amount": message.amount, "ts": message.ts, "data": message.data, "plain": message.plain"#;

    /// An identity transform is the cheapest regression test for a write-back path: it fails
    /// for any breakage in the plumbing, without depending on the computation.
    #[test]
    fn message_transform_pass_through() {
        let out = parity_msg_transform(&format!("{{{ALL_FIELDS}}}"), parity_plain());

        // 0x04D2 = 1234 unscaled, i.e. 12.34 at scale 2.
        assert_eq!(
            parity_field_bytes(&out, "amount", "value"),
            vec![0x04, 0xd2]
        );
        let ts = out.get_field_by_name("ts").unwrap();
        let ts = ts.as_message().unwrap();
        assert_eq!(
            ts.get_field_by_name("seconds").unwrap().as_i64(),
            Some(1_700_000_000)
        );
        assert_eq!(
            ts.get_field_by_name("nanos").unwrap().as_i32(),
            Some(123_000_000)
        );
        assert_eq!(out.get_field_by_name("plain").unwrap().as_str(), Some("hi"));
    }

    #[test]
    fn message_transform_computed_decimal() {
        let out = parity_msg_transform(
            r#"{"amount": decimals.add(decimal(message.amount), decimal("1.00")), "ts": message.ts, "data": message.data, "plain": message.plain}"#,
            parity_plain(),
        );

        // 0x0536 = 1334, i.e. 13.34 at scale 2.
        assert_eq!(
            parity_field_bytes(&out, "amount", "value"),
            vec![0x05, 0x36]
        );
    }

    #[test]
    fn message_transform_computed_timestamp() {
        let out = parity_msg_transform(
            r#"{"amount": message.amount, "ts": message.ts + duration("60s"), "data": message.data, "plain": message.plain}"#,
            parity_plain(),
        );

        let ts = out.get_field_by_name("ts").unwrap();
        let ts = ts.as_message().unwrap();
        assert_eq!(
            ts.get_field_by_name("seconds").unwrap().as_i64(),
            Some(1_700_000_060)
        );
        assert_eq!(
            ts.get_field_by_name("nanos").unwrap().as_i32(),
            Some(123_000_000)
        );
    }

    /// Asserted through the decoded JSON rather than the metadata bytes: metadata holds the
    /// field names, so the two documents share it and comparing metadata would prove nothing.
    #[test]
    fn message_transform_computed_variant() {
        let out = parity_msg_transform(
            r#"{"amount": message.amount, "ts": message.ts, "data": variants.parseJson("{\"name\":\"bob\"}"), "plain": message.plain}"#,
            parity_plain(),
        );

        let v = crate::serdes::variant::Variant::new(
            parity_field_bytes(&out, "data", "value"),
            parity_field_bytes(&out, "data", "metadata"),
        );
        assert_eq!(v.to_json().unwrap(), r#"{"name":"bob"}"#);
    }

    /// Replace semantics, and the consequence most likely to surprise: a rule naming only the
    /// field it changes discards everything else. Intended, but silent on protobuf - proto3
    /// has no required fields, so nothing catches it.
    #[test]
    fn message_transform_drops_unnamed_fields() {
        let out = parity_msg_transform(r#"{"plain": "changed"}"#, parity_plain());

        assert_eq!(
            out.get_field_by_name("plain").unwrap().as_str(),
            Some("changed")
        );
        assert!(!out.has_field_by_name("amount"));
        assert!(!out.has_field_by_name("ts"));
        assert!(!out.has_field_by_name("data"));
    }

    /// The idiom for preserving absence across a transform that echoes a field is
    /// `has(x) ? x : null`; without a null arm there would be no way to express it.
    #[test]
    fn message_transform_null_clears_a_field() {
        let out = parity_msg_transform(
            r#"{"amount": null, "ts": message.ts, "data": message.data, "plain": message.plain}"#,
            parity_plain(),
        );

        assert!(!out.has_field_by_name("amount"));
        assert!(out.has_field_by_name("ts"));
    }

    /// A CONDITION answers with a bool, which must never reach the rebuild.
    #[test]
    fn message_transform_leaves_conditions_alone() {
        let result = eval_cel_rule(
            &parity_plain(),
            r#"decimals.gt(message.amount, decimal("10.00"))"#,
        );
        assert!(answered(&result, true));
    }

    // ---- CEL_FIELD over protobuf value types (C4/C5) -----------------------------------
    //
    // Avro carries decimal and timestamp as logical types on a primitive, so the field is a
    // leaf and a field rule reaches it. Protobuf carries them as messages, so the walk used to
    // descend *past* the field and transform value/scale or seconds/nanos one at a time -
    // meaning a rule tagged for the field never fired at all, and the message came back
    // unchanged with no error.
    //
    // Port of the JVM client's #4538. Variant is deliberately not a leaf.

    fn vt_message() -> DynamicMessage {
        let mut m = parity_pool_msg("parity.ParityPlain");
        m.set_field_by_name("amount", parity_decimal());
        m.set_field_by_name("ts", parity_ts());
        m.set_field_by_name("data", parity_variant());
        m.set_field_by_name("plain", prost_reflect::Value::String("hi".to_string()));
        m
    }

    async fn vt_run(expr: &str, kind: Kind, tag: &str) -> Result<DynamicMessage, SerdeError> {
        let rule = Rule {
            name: "r".to_string(),
            doc: None,
            kind: Some(kind),
            mode: Some(Mode::Write),
            r#type: "CEL_FIELD".to_string(),
            tags: Some(vec![tag.to_string()]),
            params: None,
            expr: Some(expr.to_string()),
            on_success: None,
            on_failure: None,
            disabled: None,
        };
        let mut ctx = RuleContext::new(
            None,
            SerializationContext {
                topic: "test".to_string(),
                serde_type: SerdeType::Value,
                serde_format: SerdeFormat::Protobuf,
                headers: None,
            },
            None,
            None,
            None,
            "test-value".to_string(),
            Mode::Write,
            rule.clone(),
            0,
            vec![rule],
            None,
            Some(RuleRegistry::new()),
        );
        if let Some(r) = &ctx.rule_registry {
            r.register_executor(CelFieldExecutor::new());
        }
        let msg = vt_message();
        let desc = msg.descriptor();
        match transform(&mut ctx, &desc, &prost_reflect::Value::Message(msg)).await? {
            prost_reflect::Value::Message(m) => Ok(m),
            other => panic!("expected the message back, got {other:?}"),
        }
    }

    fn vt_field_bytes(m: &DynamicMessage, field: &str, inner: &str) -> Vec<u8> {
        let outer = m.get_field_by_name(field).expect("field present");
        let msg = outer.as_message().expect("a message");
        msg.get_field_by_name(inner)
            .expect("inner field")
            .as_bytes()
            .expect("bytes")
            .to_vec()
    }

    /// The declared type is what makes CEL_FIELD apply at all: a Record is skipped outright.
    #[test]
    fn value_type_field_types_match_avro() {
        let desc = parity_pool_msg("parity.ParityPlain").descriptor();
        let ty = |name: &str| get_type(&desc.get_field_by_name(name).unwrap());

        assert_eq!(ty("amount"), FieldType::Bytes);
        assert_eq!(ty("ts"), FieldType::Long);
        // Variant stays a record, as in Avro - not a leaf.
        assert_eq!(ty("data"), FieldType::Record);
    }

    /// C4. Before the port this reported nothing because the rule never ran.
    #[tokio::test]
    async fn value_type_decimal_condition_fires() {
        vt_run(
            r#"decimals.gt(decimal(value), decimal("10.00"))"#,
            Kind::Condition,
            "AMOUNT",
        )
        .await
        .expect("the condition should pass");
    }

    /// The must-fail twin. Without it the test above would also pass if no rule ran at all -
    /// which is exactly how the defect hid.
    #[tokio::test]
    async fn value_type_decimal_condition_fails() {
        let result = vt_run(
            r#"decimals.gt(decimal(value), decimal("1000.00"))"#,
            Kind::Condition,
            "AMOUNT",
        )
        .await;
        assert!(
            result.is_err(),
            "expected a violation; the rule did not fire"
        );
    }

    #[tokio::test]
    async fn value_type_timestamp_condition_fires() {
        vt_run(
            r#"value > timestamp("2000-01-01T00:00:00Z")"#,
            Kind::Condition,
            "TS",
        )
        .await
        .expect("the condition should pass");
    }

    #[tokio::test]
    async fn value_type_timestamp_condition_fails() {
        let result = vt_run(
            r#"value > timestamp("2050-01-01T00:00:00Z")"#,
            Kind::Condition,
            "TS",
        )
        .await;
        assert!(
            result.is_err(),
            "expected a violation; the rule did not fire"
        );
    }

    /// C5.
    #[tokio::test]
    async fn value_type_decimal_transform() {
        let out = vt_run(
            r#"decimals.add(decimal(value), decimal("1.00"))"#,
            Kind::Transform,
            "AMOUNT",
        )
        .await
        .unwrap();

        // 0x0536 = 1334, i.e. 13.34 at scale 2.
        assert_eq!(vt_field_bytes(&out, "amount", "value"), vec![0x05, 0x36]);
    }

    #[tokio::test]
    async fn value_type_timestamp_transform() {
        let out = vt_run(r#"value + duration("60s")"#, Kind::Transform, "TS")
            .await
            .unwrap();

        let ts = out.get_field_by_name("ts").unwrap();
        let ts = ts.as_message().unwrap();
        assert_eq!(
            ts.get_field_by_name("seconds").unwrap().as_i64(),
            Some(1_700_000_060)
        );
        assert_eq!(
            ts.get_field_by_name("nanos").unwrap().as_i32(),
            Some(123_000_000)
        );
    }

    /// The pass-through: the encode must invert the decode exactly.
    #[tokio::test]
    async fn value_type_identity_transform() {
        let out = vt_run("value", Kind::Transform, "AMOUNT").await.unwrap();

        assert_eq!(vt_field_bytes(&out, "amount", "value"), vec![0x04, 0xd2]);
    }

    /// Variant is a record in both formats, so a field rule must not reach it. The rule below
    /// would raise if it ran, so a clean return means it was skipped.
    #[tokio::test]
    async fn value_type_variant_is_still_skipped() {
        let out = vt_run(
            r#"variants.type(value) == "not-a-type""#,
            Kind::Condition,
            "DATA",
        )
        .await
        .expect("a variant field must be skipped, not evaluated");

        assert!(!vt_field_bytes(&out, "data", "metadata").is_empty());
    }
}
