use acp_thread::{SteeringError, SteeringOutcome};
use agent_client_protocol::{UntypedMessage, v1::schema::ErrorCode, v2::schema as acp};
use anyhow::{Result, anyhow};
use serde_json::{Value, json};

// codex-acp and claude-agent-acp advertise this extension on the initialize response.
pub(super) fn advertised(meta: Option<&acp::Meta>) -> bool {
    meta.and_then(|meta| meta.get("steering"))
        .and_then(|steering| steering.get("supported"))
        .and_then(Value::as_bool)
        == Some(true)
}

pub(super) fn request(
    session_id: &acp::SessionId,
    content: Vec<acp::ContentBlock>,
) -> Result<UntypedMessage> {
    let prompt =
        acp_thread::content::prompt_to_v1(acp::PromptRequest::new(session_id.clone(), content))?;
    let mut params = serde_json::to_value(prompt)?;
    // If generation ended in transit, Zed needs to own the next prompt's lifecycle.
    params["_meta"] = json!({"steering":{"idleBehavior":"promptRequired"}});
    Ok(UntypedMessage {
        method: "_session/steering".into(),
        params,
    })
}

pub(super) fn response(
    result: Result<Value, agent_client_protocol::Error>,
) -> Result<SteeringOutcome, SteeringError> {
    match result {
        Ok(value) => match value.get("outcome").and_then(Value::as_str) {
            Some("injected" | "startedNewTurn") => Ok(SteeringOutcome::Injected),
            Some("promptRequired" | "noActiveTurn") => Ok(SteeringOutcome::PromptRequired),
            _ => Err(SteeringError::DeliveryUnknown(anyhow!(
                "Unrecognized steering outcome"
            ))),
        },
        Err(error)
            if error.code == ErrorCode::MethodNotFound
                || error.code == ErrorCode::InvalidParams =>
        {
            Err(SteeringError::Refused(error.into()))
        }
        Err(error) => Err(SteeringError::DeliveryUnknown(error.into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_explicit_support_enables_steering() {
        assert!(!advertised(None));
        for (supported, expected) in [
            (json!(true), true),
            (json!(false), false),
            (json!("true"), false),
        ] {
            let meta = acp::Meta::from_iter([("steering".into(), json!({"supported":supported}))]);
            assert_eq!(advertised(Some(&meta)), expected);
        }
    }

    #[test]
    fn request_preserves_content_and_declines_an_idle_turn() {
        let message = request(&acp::SessionId::new("s"), vec!["more context".into()]).unwrap();
        assert_eq!(message.method, "_session/steering");
        assert_eq!(
            message.params,
            json!({"sessionId":"s","prompt":[{"type":"text","text":"more context"}],"_meta":{"steering":{"idleBehavior":"promptRequired"}}})
        );
    }

    #[test]
    fn a_lost_response_must_not_trigger_another_send() {
        assert!(matches!(
            response(Err(agent_client_protocol::Error::internal_error())),
            Err(SteeringError::DeliveryUnknown(_))
        ));
        assert!(matches!(
            response(Err(agent_client_protocol::Error::method_not_found())),
            Err(SteeringError::Refused(_))
        ));
    }

    #[test]
    fn only_confirmed_non_delivery_permits_automatic_fallback() {
        assert_eq!(
            response(Ok(json!({"outcome":"injected"}))).unwrap(),
            SteeringOutcome::Injected
        );
        assert_eq!(
            response(Ok(json!({"outcome":"promptRequired"}))).unwrap(),
            SteeringOutcome::PromptRequired
        );
        for value in [json!({}), json!({"outcome":"failed"})] {
            assert!(matches!(
                response(Ok(value)),
                Err(SteeringError::DeliveryUnknown(_))
            ));
        }
    }
}
