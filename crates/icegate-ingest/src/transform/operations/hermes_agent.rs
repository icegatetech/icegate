//! Hermes Agent semantic-convention adapter.

use super::convention::OperationConvention;
use super::projection::{AttributeView, OperationField};

/// Name of the only span this adapter recognizes.
const LOGICAL_LLM_CALL_SPAN_NAME: &str = "hermes.logical_llm_call";

/// Hermes Agent semantic-convention adapter.
///
/// Qualifies the span named [`LOGICAL_LLM_CALL_SPAN_NAME`] as an operation and
/// classifies it as `chain`, whatever its `gen_ai.operation.name` says, so that
/// the span and a `chat` span under it project one `chat` row, not two. Every
/// column is sourced by the other adapters from the generic keys.
///
/// The row of that span is `chain` even when no `chat` row exists under it, for
/// example when the sender exports no `chat` span. Such a call is absent from
/// `operation_name = 'chat'`.
pub(crate) struct HermesAgent;

impl OperationConvention for HermesAgent {
    fn marker_keys(&self) -> &'static [&'static str] {
        // Qualifies by span name (see `recognizes_span_name`).
        &[]
    }

    fn recognizes_span_name(&self, span_name: &str) -> bool {
        span_name == LOGICAL_LLM_CALL_SPAN_NAME
    }

    fn field_keys(&self, _field: OperationField) -> &'static [&'static str] {
        &[]
    }

    fn classify_operation(&self, span_name: &str, _attrs: &AttributeView) -> Option<String> {
        self.recognizes_span_name(span_name).then(|| "chain".to_string())
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};

    use super::*;

    #[test]
    fn logical_llm_call_stated_as_chat_classifies_as_chain() {
        let attributes = [KeyValue {
            key_strindex: 0,
            key: "gen_ai.operation.name".to_string(),
            value: Some(AnyValue {
                value: Some(Value::StringValue("chat".to_string())),
            }),
        }];
        let view = AttributeView::new(&attributes);

        assert_eq!(
            HermesAgent.classify_operation("hermes.logical_llm_call", &view),
            Some("chain".to_string())
        );
        assert!(HermesAgent.recognizes_span_name("hermes.logical_llm_call"));
    }

    #[test]
    fn other_span_names_are_neither_recognized_nor_classified() {
        let view = AttributeView::new(&[]);

        for span_name in ["chat gpt-4o", "hermes.turn", "hermes.logical_llm_call.retry"] {
            assert_eq!(HermesAgent.classify_operation(span_name, &view), None, "{span_name}");
            assert!(!HermesAgent.recognizes_span_name(span_name), "{span_name}");
        }
    }
}
