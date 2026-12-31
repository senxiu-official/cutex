use serde::{
    Serialize, Serializer,
    ser::{SerializeMap, SerializeSeq},
};
use serde_json::Value;

/// Order the two routing fields in the model-facing tool catalog only.
/// Business values keep their canonical JSON order and idempotency digests.
pub(crate) struct ToolCatalog<'a>(pub &'a Value);

impl Serialize for ToolCatalog<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        CatalogValue(self.0, false).serialize(serializer)
    }
}

struct CatalogValue<'a>(&'a Value, bool);

impl Serialize for CatalogValue<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            Value::Object(fields) => {
                let in_management_tool = self.1
                    || matches!(
                        fields.get("name").and_then(Value::as_str),
                        Some("agent_create" | "member_replace")
                    );
                let prioritized = in_management_tool
                    && fields.get("name").is_some_and(Value::is_object)
                    && fields.get("scope").is_some_and(Value::is_object);
                let mut map = serializer.serialize_map(Some(fields.len()))?;
                if prioritized {
                    map.serialize_entry("name", &fields["name"])?;
                    map.serialize_entry("scope", &fields["scope"])?;
                }
                for (key, value) in fields {
                    if !prioritized || !matches!(key.as_str(), "name" | "scope") {
                        map.serialize_entry(key, &CatalogValue(value, in_management_tool))?;
                    }
                }
                map.end()
            }
            Value::Array(values) => {
                let mut seq = serializer.serialize_seq(Some(values.len()))?;
                for value in values {
                    seq.serialize_element(&CatalogValue(value, self.1))?;
                }
                seq.end()
            }
            value => value.serialize(serializer),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_scope_catalog_orders_fields_in_both_tool_surfaces() {
        use crate::asks::tools::ToolRuntime;
        for runtime in [ToolRuntime::Codex, ToolRuntime::Claude] {
            let catalog = super::super::tools_for(runtime, true);
            let serialized = serde_json::to_string(&ToolCatalog(&catalog)).unwrap();
            assert_eq!(serde_json::from_str::<Value>(&serialized).unwrap(), catalog);
            assert_eq!(
                serialized
                    .matches(r#""properties":{"name":{"description":"Name of the "#)
                    .count(),
                2
            );
            assert_eq!(
                serialized
                    .matches(
                        r#""type":"string"},"scope":{"description":"Recommended for Directors."#
                    )
                    .count(),
                2
            );
        }
    }
}
