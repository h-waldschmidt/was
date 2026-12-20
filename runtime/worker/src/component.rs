//! Import-free components. Resolve the export and bound the expanded type tree
//! at deployment. A fresh store owns every invocation, including failed calls.
use crate::guest::{MAX_MEMORY_BYTES, MAX_PAYLOAD};
use serde::Deserialize;
use serde_json::{Value, json};
use wasmtime::component::{
    Component, ComponentExportIndex, InstancePre, Linker, Type, Val, types::ComponentItem,
};
use wasmtime::{Engine, Error, Result, Store, StoreLimits, StoreLimitsBuilder};

#[derive(Clone, Copy)]
pub enum Encoding {
    Json,
    MessagePack,
}

pub struct Plan {
    pre: InstancePre<StoreLimits>,
    export: ComponentExportIndex,
    input: Type,
    pub schema: Value,
}

impl Plan {
    pub fn compile(engine: &Engine, bytes: &[u8]) -> Result<Self> {
        let component = Component::new(engine, bytes)?;
        let ty = component.component_type();
        let mut functions = ty.exports(engine).filter_map(|(name, item)| match item {
            ComponentItem::ComponentFunc(f) => Some((name, f)),
            _ => None,
        });
        let (name, f) = functions
            .next()
            .ok_or_else(|| Error::msg("missing WIT function"))?;
        if functions.next().is_some() || f.params().len() != 1 || f.results().len() != 1 {
            return Err(Error::msg(
                "expected one WIT function with one parameter and one result",
            ));
        }
        let (_, input) = f.params().next().unwrap();
        let output = f.results().next().unwrap();
        let mut budget = 128;
        let schema = json!({
            "export": name,
            "input": describe(&input, false, 0, &mut budget)?,
            "output": describe(&output, true, 0, &mut budget)?,
        });
        if serde_json::to_vec(&schema)?.len() > 8192 {
            return Err(Error::msg("WIT schema exceeds 8 KiB"));
        }
        let export = component
            .get_export_index(None, name)
            .ok_or_else(|| Error::msg("missing export"))?;
        let pre = Linker::new(engine).instantiate_pre(&component)?;
        Ok(Self {
            pre,
            export,
            input,
            schema,
        })
    }

    pub fn instantiate(
        &self,
        fuel: u64,
        ticks: u64,
    ) -> Result<(Store<StoreLimits>, wasmtime::component::Func)> {
        let limits = StoreLimitsBuilder::new()
            .memory_size(MAX_MEMORY_BYTES)
            .memories(1)
            .tables(1)
            .table_elements(4096)
            .build();
        let mut store = Store::new(self.pre.engine(), limits);
        store.limiter(|s| s);
        store.set_fuel(fuel)?;
        store.set_epoch_deadline(ticks);
        let instance = self.pre.instantiate(&mut store)?;
        let func = instance
            .get_func(&mut store, self.export)
            .ok_or_else(|| Error::msg("missing function"))?;
        Ok((store, func))
    }
    pub fn invoke(
        &self,
        bytes: &[u8],
        encoding: Encoding,
        fuel: u64,
        ticks: u64,
    ) -> Result<Vec<u8>> {
        let input = decode(&self.input, bytes, encoding).map_err(|_| Error::new(InvalidInput))?;
        let (mut store, func) = self.instantiate(fuel, ticks)?;
        let mut result = [Val::Bool(false)];
        func.call(&mut store, &[input], &mut result)?;
        func.post_return(&mut store)?;
        let [value] = result;
        let output = lift(value, encoding)?;
        let bytes = match encoding {
            Encoding::Json => serde_json::to_vec(&output)?,
            Encoding::MessagePack => rmp_serde::to_vec(&output)?,
        };
        if bytes.len() > MAX_PAYLOAD {
            return Err(Error::msg("component output too large"));
        }
        Ok(bytes)
    }
}

#[derive(Debug)]
pub struct InvalidInput;
impl std::fmt::Display for InvalidInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid component input")
    }
}
impl std::error::Error for InvalidInput {}

fn describe(ty: &Type, output: bool, depth: usize, budget: &mut usize) -> Result<Value> {
    if depth > 8 || *budget == 0 {
        return Err(Error::msg("WIT type too complex"));
    }
    *budget -= 1;
    let mut child = |ty: Type| describe(&ty, output, depth + 1, budget);
    Ok(match ty {
        Type::Bool => json!("bool"),
        Type::S32 => json!("s32"),
        Type::U32 => json!("u32"),
        Type::S64 => json!("s64"),
        Type::U64 => json!("u64"),
        Type::Record(r) => {
            let mut fields = Vec::new();
            for f in r.fields() {
                fields.push(json!({"name":f.name,"type":child(f.ty)?}));
            }
            json!({"record":fields})
        }
        Type::Tuple(t) => json!({"tuple": t.types().map(child).collect::<Result<Vec<_>>>()?}),
        Type::Enum(e) if e.names().len() <= 128 => json!({"enum":e.names().collect::<Vec<_>>()}),
        Type::Result(r) if output => json!({
            "ok": r.ok().map(&mut child).transpose()?,
            "err": r.err().map(child).transpose()?,
        }),
        _ => return Err(Error::msg("unsupported WIT type")),
    })
}

fn decode(ty: &Type, bytes: &[u8], encoding: Encoding) -> Result<Val> {
    let value = match encoding {
        Encoding::Json => serde_json::from_slice(bytes)?,
        Encoding::MessagePack => {
            let mut de = rmp_serde::Deserializer::new(std::io::Cursor::new(bytes));
            de.set_max_depth(16);
            let value = Value::deserialize(&mut de)?;
            if de.position() != bytes.len() as u64 {
                return Err(Error::msg("trailing bytes"));
            }
            value
        }
    };
    lower(ty, value, encoding)
}

fn lower(ty: &Type, value: Value, encoding: Encoding) -> Result<Val> {
    let invalid = || Error::msg("WIT type mismatch");
    Ok(match (ty, value) {
        (Type::Bool, Value::Bool(b)) => Val::Bool(b),
        (Type::S32, Value::Number(n)) => Val::S32(n.as_i64().ok_or_else(invalid)?.try_into()?),
        (Type::U32, Value::Number(n)) => Val::U32(n.as_u64().ok_or_else(invalid)?.try_into()?),
        (Type::S64, Value::Number(n)) => Val::S64(n.as_i64().ok_or_else(invalid)?),
        (Type::U64, Value::Number(n)) => Val::U64(n.as_u64().ok_or_else(invalid)?),
        (Type::Enum(e), Value::String(s)) if e.names().any(|name| name == s) => Val::Enum(s),
        (Type::Tuple(t), Value::Array(a)) if a.len() == t.types().len() => Val::Tuple(
            t.types()
                .zip(a)
                .map(|(ty, v)| lower(&ty, v, encoding))
                .collect::<Result<_>>()?,
        ),
        (Type::Record(r), Value::Object(mut map))
            if matches!(encoding, Encoding::Json) && map.len() == r.fields().len() =>
        {
            Val::Record(
                r.fields()
                    .map(|f| {
                        Ok((
                            f.name.to_owned(),
                            lower(&f.ty, map.remove(f.name).ok_or_else(invalid)?, encoding)?,
                        ))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        (Type::Record(r), Value::Array(a))
            if matches!(encoding, Encoding::MessagePack) && a.len() == r.fields().len() =>
        {
            Val::Record(
                r.fields()
                    .zip(a)
                    .map(|(f, v)| Ok((f.name.to_owned(), lower(&f.ty, v, encoding)?)))
                    .collect::<Result<_>>()?,
            )
        }
        _ => return Err(invalid()),
    })
}

fn lift(value: Val, encoding: Encoding) -> Result<Value> {
    let child = |v| lift(v, encoding);
    Ok(match value {
        Val::Bool(b) => b.into(),
        Val::S32(n) => n.into(),
        Val::U32(n) => n.into(),
        Val::S64(n) => n.into(),
        Val::U64(n) => n.into(),
        Val::Enum(s) => s.into(),
        Val::Tuple(a) => Value::Array(a.into_iter().map(child).collect::<Result<_>>()?),
        Val::Record(fields) => match encoding {
            Encoding::Json => Value::Object(
                fields
                    .into_iter()
                    .map(|(k, v)| Ok((k, child(v)?)))
                    .collect::<Result<_>>()?,
            ),
            Encoding::MessagePack => Value::Array(
                fields
                    .into_iter()
                    .map(|(_, v)| child(v))
                    .collect::<Result<_>>()?,
            ),
        },
        Val::Result(r) => {
            let (tag, v) = match r {
                Ok(v) => ("ok", v),
                Err(v) => ("err", v),
            };
            json!({(tag):v.map(|v|child(*v)).transpose()?})
        }
        _ => return Err(Error::msg("unsupported WIT result")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_and_globals_reset_after_success_trap_and_fuel_exhaustion() {
        let wasm = wat::parse_str(
            r#"(component
            (core module $m
                (memory 1)
                (global $n (mut i32) (i32.const 0))
                (func (export "probe") (param i32) (result i32)
                    (local $old i32)
                    (local.set $old (i32.add (global.get $n) (i32.load (i32.const 0))))
                    (global.set $n (i32.const 1))
                    (i32.store (i32.const 0) (i32.const 2))
                    (if (i32.eq (local.get 0) (i32.const 1)) (then unreachable))
                    (if (i32.eq (local.get 0) (i32.const 2)) (then (loop br 0)))
                    (local.get $old)))
            (core module $adapter)
            (core instance (instantiate $adapter))
            (core instance $i (instantiate $m))
            (func (export "probe") (param "mode" u32) (result u32)
                (canon lift (core func $i "probe"))))"#,
        )
        .unwrap();
        let engine = crate::guest::engine().unwrap();
        let plan = Plan::compile(&engine, &wasm).unwrap();
        let run = |input: &[u8]| plan.invoke(input, Encoding::Json, 1000, 500);
        for mode in [b"0", b"1", b"2"] {
            assert_eq!(run(mode).is_ok(), mode == b"0");
            assert_eq!(run(b"0").unwrap(), b"0");
        }
    }

    #[test]
    fn rejects_unsupported_signatures_before_execution() {
        let engine = crate::guest::engine().unwrap();
        for signature in [
            "(param \"x\" f32) (result f32)",
            "(param \"x\" u32) (param \"y\" u32) (result u32)",
        ] {
            let (params, ret) = if signature.contains("f32") {
                ("f32", "f32")
            } else {
                ("i32 i32", "i32")
            };
            let wasm = wat::parse_str(format!(
                r#"(component
                (core module $m (func (export "f") (param {params}) (result {ret}) local.get 0))
                (core instance $i (instantiate $m))
                (func (export "f") {signature} (canon lift (core func $i "f"))))"#
            ))
            .unwrap();
            Component::new(&engine, &wasm).unwrap();
            assert!(Plan::compile(&engine, &wasm).is_err());
        }
    }
}
