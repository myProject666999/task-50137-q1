//! Resolved Avro schema: an arena of [`Node`]s plus a fully-qualified-name
//! index.  Cycles (records referencing themselves by name) are represented by
//! `NodeId` indices, so recursive schemas need no boxes or Rc.

use std::collections::HashMap;

use crate::json::Jv;
use crate::reader::{Error, ErrorKind, Limits};

pub type NodeId = u32;

#[derive(Debug, Clone)]
pub struct FieldDef {
    pub name: String,
    pub ty: NodeId,
}

#[derive(Debug, Clone)]
pub struct RecordDef {
    pub fqn: String,
    /// Namespace inherited by nested named types (the record's own namespace
    /// as resolved by the Avro name rules).
    pub namespace: Option<String>,
    pub fields: Vec<FieldDef>,
}

#[derive(Debug, Clone)]
pub struct EnumDef {
    pub fqn: String,
    pub symbols: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct FixedDef {
    pub fqn: String,
    pub size: usize,
}

#[derive(Debug, Clone)]
pub enum Node {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Record(RecordDef),
    Enum(EnumDef),
    Array { items: NodeId },
    Map { values: NodeId },
    Fixed(FixedDef),
    Union(Vec<NodeId>),
    /// Forward reference slot whose real node is filled in later.
    Placeholder,
}

impl Node {
    pub fn type_name(&self) -> &'static str {
        match self {
            Node::Null => "null",
            Node::Boolean => "boolean",
            Node::Int => "int",
            Node::Long => "long",
            Node::Float => "float",
            Node::Double => "double",
            Node::Bytes => "bytes",
            Node::String => "string",
            Node::Record(_) => "record",
            Node::Enum(_) => "enum",
            Node::Array { .. } => "array",
            Node::Map { .. } => "map",
            Node::Fixed(_) => "fixed",
            Node::Union(_) => "union",
            Node::Placeholder => "placeholder",
        }
    }
}

#[derive(Debug)]
pub struct Schema {
    pub nodes: Vec<Node>,
    pub root: NodeId,
    pub names: HashMap<String, NodeId>,
}

impl Schema {
    #[inline]
    pub fn node(&self, id: NodeId) -> &Node {
        &self.nodes[id as usize]
    }

    /// Parse and resolve the schema JSON bytes stored in `avro.schema`.
    pub fn parse(bytes: &[u8], limits: &Limits) -> Result<Schema, Error> {
        if bytes.len() > limits.max_schema_bytes {
            return Err(Error::header(
                ErrorKind::SchemaTooLarge,
                0,
                format!(
                    "avro.schema is {} bytes, exceeds maximum of {} bytes",
                    bytes.len(),
                    limits.max_schema_bytes
                ),
            ));
        }
        let jv = crate::json::parse(bytes, limits.max_depth).map_err(|e| {
            Error::header(
                ErrorKind::SchemaInvalidJson,
                e.offset as u64,
                format!("invalid avro.schema JSON: {e}"),
            )
        })?;
        let mut b = Builder {
            nodes: Vec::new(),
            names: HashMap::new(),
            limits,
            depth: 0,
        };
        // Primitive node ids are fixed and shared.
        for p in [
            Node::Null,
            Node::Boolean,
            Node::Int,
            Node::Long,
            Node::Float,
            Node::Double,
            Node::Bytes,
            Node::String,
        ] {
            b.nodes.push(p);
        }
        let root = b.build(&jv, None)?;
        for (fqn, id) in &b.names {
            if matches!(b.nodes[*id as usize], Node::Placeholder) {
                return Err(Error::header(
                    ErrorKind::SchemaInvalid,
                    0,
                    format!("schema references undefined named type `{fqn}`"),
                ));
            }
        }
        Ok(Schema { nodes: b.nodes, root, names: b.names })
    }
}

struct Builder<'a> {
    nodes: Vec<Node>,
    names: HashMap<String, NodeId>,
    limits: &'a Limits,
    depth: usize,
}

fn primitive_id(name: &str) -> Option<NodeId> {
    match name {
        "null" => Some(0),
        "boolean" => Some(1),
        "int" => Some(2),
        "long" => Some(3),
        "float" => Some(4),
        "double" => Some(5),
        "bytes" => Some(6),
        "string" => Some(7),
        _ => None,
    }
}

/// Resolve a name reference against the enclosing namespace, per the Avro
/// name rules: dotted names are absolute; simple names inherit the enclosing
/// definition's namespace.
fn resolve_reference(name: &str, enclosing_ns: Option<&str>) -> String {
    if name.contains('.') {
        name.to_string()
    } else if let Some(ns) = enclosing_ns.filter(|s| !s.is_empty()) {
        format!("{ns}.{name}")
    } else {
        name.to_string()
    }
}

/// Determine `(fullname, namespace_for_children)` for a named definition.
fn define_name(
    name: &str,
    explicit_ns: Option<&str>,
    enclosing_ns: Option<&str>,
) -> (String, Option<String>) {
    if name.contains('.') {
        // A dotted name is a fullname; the namespace attribute is ignored,
        // but the namespace of the fullname qualifies nested definitions.
        let ns = name.rfind('.').map(|i| name[..i].to_string());
        (name.to_string(), ns)
    } else if let Some(ns) = explicit_ns.filter(|s| !s.is_empty()) {
        (format!("{ns}.{name}"), Some(ns.to_string()))
    } else if let Some(ns) = enclosing_ns.filter(|s| !s.is_empty()) {
        (format!("{ns}.{name}"), Some(ns.to_string()))
    } else {
        (name.to_string(), None)
    }
}

impl<'a> Builder<'a> {
    fn push(&mut self, node: Node) -> NodeId {
        let id = self.nodes.len() as NodeId;
        self.nodes.push(node);
        id
    }

    fn build(&mut self, jv: &Jv, enclosing_ns: Option<&str>) -> Result<NodeId, Error> {
        self.depth += 1;
        if self.depth > self.limits.max_depth {
            return Err(Error::header(
                ErrorKind::DepthExceeded,
                0,
                format!("schema nesting exceeds {} levels", self.limits.max_depth),
            ));
        }
        let result = self.build_inner(jv, enclosing_ns);
        self.depth -= 1;
        result
    }

    fn build_inner(&mut self, jv: &Jv, enclosing_ns: Option<&str>) -> Result<NodeId, Error> {
        match jv {
            Jv::Str(name) => {
                if let Some(id) = primitive_id(name) {
                    return Ok(id);
                }
                let fqn = resolve_reference(name, enclosing_ns);
                if let Some(id) = self.names.get(&fqn).copied() {
                    return Ok(id);
                }
                // Forward reference: reserve a placeholder slot.  A real
                // definition with this FQN fills it in.
                let id = self.push(Node::Placeholder);
                self.names.insert(fqn, id);
                Ok(id)
            }
            Jv::Arr(branches) => {
                let mut ids = Vec::with_capacity(branches.len());
                for b in branches {
                    ids.push(self.build(b, enclosing_ns)?);
                }
                Ok(self.push(Node::Union(ids)))
            }
            Jv::Obj(obj) => {
                let type_name = match pget(obj, "type").and_then(Jv::as_str) {
                    Some(t) => t,
                    None => {
                        return Err(Error::header(
                            ErrorKind::SchemaInvalid,
                            0,
                            "schema object missing string `type`",
                        ))
                    }
                };
                if let Some(id) = primitive_id(type_name) {
                    return Ok(id);
                }
                match type_name {
                    "record" => self.build_record(obj, enclosing_ns),
                    "enum" => self.build_enum(obj, enclosing_ns),
                    "fixed" => self.build_fixed(obj, enclosing_ns),
                    "array" => {
                        let items_jv = pget(obj, "items").ok_or_else(|| {
                            Error::header(ErrorKind::SchemaInvalid, 0, "array schema missing `items`")
                        })?;
                        let items = self.build(items_jv, enclosing_ns)?;
                        Ok(self.push(Node::Array { items }))
                    }
                    "map" => {
                        let values_jv = pget(obj, "values").ok_or_else(|| {
                            Error::header(ErrorKind::SchemaInvalid, 0, "map schema missing `values`")
                        })?;
                        let values = self.build(values_jv, enclosing_ns)?;
                        Ok(self.push(Node::Map { values }))
                    }
                    other => Err(Error::header(
                        ErrorKind::SchemaInvalid,
                        0,
                        format!("unsupported Avro schema type `{other}`"),
                    )),
                }
            }
            _ => Err(Error::header(
                ErrorKind::SchemaInvalid,
                0,
                "schema must be a JSON string, object, or array",
            )),
        }
    }

    /// Register a named definition, reusing a placeholder created by an
    /// earlier reference when present (this is what makes recursion work).
    fn register_named(&mut self, fqn: String, node: Node) -> NodeId {
        if let Some(id) = self.names.get(&fqn).copied() {
            self.nodes[id as usize] = node;
            id
        } else {
            let id = self.push(node);
            self.names.insert(fqn, id);
            id
        }
    }

    fn build_record(
        &mut self,
        obj: &[(String, Jv)],
        enclosing_ns: Option<&str>,
    ) -> Result<NodeId, Error> {
        let name = required_str(obj, "name")?;
        let explicit_ns = pget(obj, "namespace").and_then(Jv::as_str);
        let (fqn, child_ns) = define_name(&name, explicit_ns, enclosing_ns);

        // Reserve/register the record BEFORE building fields so recursive
        // references by name resolve to this same node id.
        let placeholder_id = if let Some(id) = self.names.get(&fqn).copied() {
            id
        } else {
            let id = self.push(Node::Placeholder);
            self.names.insert(fqn.clone(), id);
            id
        };

        let fields_jv = pget(obj, "fields").and_then(Jv::as_array).ok_or_else(|| {
            Error::header(ErrorKind::SchemaInvalid, 0, format!("record `{fqn}` missing `fields`"))
        })?;
        let mut fields = Vec::with_capacity(fields_jv.len());
        for f in fields_jv {
            let fobj = f.as_object().ok_or_else(|| {
                Error::header(ErrorKind::SchemaInvalid, 0, "record field must be a JSON object")
            })?;
            let fname = required_str(fobj, "name")?;
            let ty_jv = pget(fobj, "type").ok_or_else(|| {
                Error::header(
                    ErrorKind::SchemaInvalid,
                    0,
                    format!("field `{fname}` of record `{fqn}` missing `type`"),
                )
            })?;
            let ty = self.build(ty_jv, child_ns.as_deref())?;
            fields.push(FieldDef { name: fname, ty });
        }
        self.nodes[placeholder_id as usize] = Node::Record(RecordDef {
            fqn,
            namespace: child_ns,
            fields,
        });
        Ok(placeholder_id)
    }

    fn build_enum(
        &mut self,
        obj: &[(String, Jv)],
        enclosing_ns: Option<&str>,
    ) -> Result<NodeId, Error> {
        let name = required_str(obj, "name")?;
        let explicit_ns = pget(obj, "namespace").and_then(Jv::as_str);
        let (fqn, _child_ns) = define_name(&name, explicit_ns, enclosing_ns);
        let symbols_jv = pget(obj, "symbols").and_then(Jv::as_array).ok_or_else(|| {
            Error::header(ErrorKind::SchemaInvalid, 0, format!("enum `{fqn}` missing `symbols`"))
        })?;
        let mut symbols = Vec::with_capacity(symbols_jv.len());
        for s in symbols_jv {
            match s {
                Jv::Str(sym) => symbols.push(sym.clone()),
                _ => {
                    return Err(Error::header(
                        ErrorKind::SchemaInvalid,
                        0,
                        format!("enum `{fqn}` has a non-string symbol"),
                    ))
                }
            }
        }
        if symbols.is_empty() {
            return Err(Error::header(
                ErrorKind::SchemaInvalid,
                0,
                format!("enum `{fqn}` has no symbols"),
            ));
        }
        let id = self.register_named(fqn.clone(), Node::Enum(EnumDef { fqn, symbols }));
        Ok(id)
    }

    fn build_fixed(
        &mut self,
        obj: &[(String, Jv)],
        enclosing_ns: Option<&str>,
    ) -> Result<NodeId, Error> {
        let name = required_str(obj, "name")?;
        let explicit_ns = pget(obj, "namespace").and_then(Jv::as_str);
        let (fqn, _child_ns) = define_name(&name, explicit_ns, enclosing_ns);
        let size = match pget(obj, "size") {
            Some(Jv::Int(n)) if *n >= 0 => *n as usize,
            Some(Jv::Float(n)) if *n >= 0.0 && n.fract() == 0.0 => *n as usize,
            _ => {
                return Err(Error::header(
                    ErrorKind::SchemaInvalid,
                    0,
                    format!("fixed `{fqn}` has invalid `size`"),
                ))
            }
        };
        let id = self.register_named(fqn.clone(), Node::Fixed(FixedDef { fqn, size }));
        Ok(id)
    }
}

fn required_str(obj: &[(String, Jv)], key: &str) -> Result<String, Error> {
    pget(obj, key)
        .and_then(Jv::as_str)
        .map(str::to_string)
        .ok_or_else(|| Error::header(ErrorKind::SchemaInvalid, 0, format!("schema object missing string `{key}`")))
}

/// Linear lookup in an ordered JSON object's pair list.
fn pget<'a>(obj: &'a [(String, Jv)], key: &str) -> Option<&'a Jv> {
    obj.iter().find(|(k, _)| k == key).map(|(_, v)| v)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lim() -> Limits {
        Limits::default()
    }

    #[test]
    fn recursive_record_resolves() {
        let schema = br#"{
          "type":"record","name":"Node","namespace":"ex",
          "fields":[
            {"name":"value","type":"long"},
            {"name":"next","type":["null","Node"]}
          ]
        }"#;
        let s = Schema::parse(schema, &lim()).unwrap();
        let root = s.node(s.root);
        let rid = match root {
            Node::Record(r) => {
                assert_eq!(r.fqn, "ex.Node");
                r.fields[1].ty
            }
            _ => panic!(),
        };
        let union = s.node(rid);
        let branches = match union {
            Node::Union(b) => b,
            _ => panic!(),
        };
        // branch 1 is "Node" reference -> same root record id
        assert_eq!(branches[1], s.root);
        assert!(matches!(s.node(branches[0]), Node::Null));
    }

    #[test]
    fn dotted_name_ignores_namespace_attr_and_qualifies_children() {
        let schema = br#"{
          "type":"record","name":"a.full.Name","namespace":"ignored",
          "fields":[{"name":"x","type":{"type":"enum","name":"Understanding","symbols":["d"]}}]
        }"#;
        let s = Schema::parse(schema, &lim()).unwrap();
        assert!(s.names.contains_key("a.full.Name"));
        assert!(s.names.contains_key("a.full.Understanding"));
    }

    #[test]
    fn all_primitives_and_complex_build() {
        let schema = br#"["null","boolean","int","long","float","double","bytes","string",
          {"type":"array","items":"int"},{"type":"map","values":"string"},
          {"type":"enum","name":"E","symbols":["A","B"]},
          {"type":"fixed","name":"F","size":16}]"#;
        let s = Schema::parse(schema, &lim()).unwrap();
        assert_eq!(s.nodes.len(), 8 + 1 /*union*/ + 2 /*array/map*/ + 1 + 1);
    }

    #[test]
    fn schema_too_large() {
        let mut l = lim();
        l.max_schema_bytes = 4;
        assert!(Schema::parse(b"{}", &l).is_err());
    }
}
