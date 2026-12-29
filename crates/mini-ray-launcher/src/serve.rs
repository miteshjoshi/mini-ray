//! Serving wire protocol for a persistent model replica.
//!
//! The training conversation in [`crate::protocol`] runs exactly one invocation per process.
//! A replica instead loads a model once and then serves many requests over the same channel:
//!
//! ```text
//! child  Hello{token}
//! parent HelloAck
//! child  Ready{model}                        (sent after the model is loaded)
//! repeat:
//!   parent Generate{request_id, ...}
//!   child  Token{request_id, index, text}... then Completed{..} | RequestFailed{..}
//! parent Shutdown                            (child closes the channel and exits 0)
//! ```
//!
//! `Fatal` may be sent by the child at any point after Hello; it ends the replica.
//! Every request-scoped message carries `request_id`, so the same wire format can carry
//! interleaved requests once replicas batch. The first implementation sends one request at
//! a time and rejects out-of-order request identities.

use crate::protocol::{read_frame_body, write_frame_body, ProtocolError};
use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;
use std::io::{Read, Write};

pub const SERVE_WIRE_VERSION: u32 = 1;
pub const MAX_PROMPT_BYTES: usize = 16 * 1024;
pub const MAX_TOKEN_BYTES: usize = 1024;
pub const MAX_GENERATE_TOKENS: u32 = 4096;
pub const MAX_REQUEST_ID_BYTES: usize = 128;
pub const MAX_MODEL_BYTES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    /// The engine produced an end-of-sequence token.
    Stop,
    /// The request reached `max_tokens`.
    Length,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "payload",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum ServeMessage {
    Hello {
        token: String,
    },
    HelloAck {},
    Ready {
        model: String,
    },
    Generate {
        request_id: String,
        prompt: String,
        max_tokens: u32,
    },
    Token {
        request_id: String,
        index: u32,
        text: String,
    },
    Completed {
        request_id: String,
        prompt_tokens: u32,
        completion_tokens: u32,
        finish_reason: FinishReason,
    },
    RequestFailed {
        request_id: String,
        code: String,
        message: String,
    },
    Fatal {
        code: String,
        message: String,
    },
    Shutdown {},
}

impl ServeMessage {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Hello { .. } => "hello",
            Self::HelloAck {} => "hello_ack",
            Self::Ready { .. } => "ready",
            Self::Generate { .. } => "generate",
            Self::Token { .. } => "token",
            Self::Completed { .. } => "completed",
            Self::RequestFailed { .. } => "request_failed",
            Self::Fatal { .. } => "fatal",
            Self::Shutdown {} => "shutdown",
        }
    }

    pub fn validate(&self) -> Result<(), ProtocolError> {
        match self {
            Self::Hello { token } => {
                if token.len() != 64
                    || !token
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    return Err(ProtocolError::Invalid(
                        "hello token must be 64 lowercase hex characters",
                    ));
                }
                Ok(())
            }
            Self::Ready { model } => text(model, MAX_MODEL_BYTES, "model name"),
            Self::Generate {
                request_id,
                prompt,
                max_tokens,
            } => {
                validate_request_id(request_id)?;
                text(prompt, MAX_PROMPT_BYTES, "prompt")?;
                if !(1..=MAX_GENERATE_TOKENS).contains(max_tokens) {
                    return Err(ProtocolError::Invalid("max_tokens must be in 1..=4096"));
                }
                Ok(())
            }
            Self::Token {
                request_id,
                text: t,
                ..
            } => {
                validate_request_id(request_id)?;
                text(t, MAX_TOKEN_BYTES, "token text")
            }
            Self::Completed { request_id, .. } => validate_request_id(request_id),
            Self::RequestFailed {
                request_id,
                code,
                message,
            } => {
                validate_request_id(request_id)?;
                text(code, 128, "error code")?;
                text(message, 4096, "error message")
            }
            Self::Fatal { code, message } => {
                text(code, 128, "error code")?;
                text(message, 4096, "error message")
            }
            Self::HelloAck {} | Self::Shutdown {} => Ok(()),
        }
    }
}

impl fmt::Debug for ServeMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Hello carries a launch token; prompts and outputs may be sensitive user data.
        f.debug_struct("ServeMessage")
            .field("kind", &self.kind())
            .finish_non_exhaustive()
    }
}

fn validate_request_id(request_id: &str) -> Result<(), ProtocolError> {
    if request_id.is_empty()
        || request_id.len() > MAX_REQUEST_ID_BYTES
        || !request_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(ProtocolError::Invalid(
            "request_id must be 1..=128 bytes of [A-Za-z0-9_-]",
        ));
    }
    Ok(())
}

fn text(value: &str, maximum: usize, _field: &'static str) -> Result<(), ProtocolError> {
    if value.is_empty() || value.len() > maximum {
        return Err(ProtocolError::Invalid(
            "text field is empty or exceeds limit",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ServeEnvelope {
    pub wire_version: u32,
    pub replica_id: String,
    pub sequence: u64,
    #[serde(flatten)]
    pub message: ServeMessage,
}

impl<'de> Deserialize<'de> for ServeEnvelope {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Same approach as protocol::Envelope: flatten + deny_unknown_fields is unsupported.
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            wire_version: u32,
            replica_id: String,
            sequence: u64,
            kind: String,
            payload: Box<serde_json::value::RawValue>,
        }
        let wire = Wire::deserialize(deserializer)?;
        let message_json = format!(
            "{{\"kind\":{},\"payload\":{}}}",
            serde_json::to_string(&wire.kind).map_err(serde::de::Error::custom)?,
            wire.payload.get(),
        );
        let message = serde_json::from_str(&message_json)
            .map_err(|_| serde::de::Error::custom("invalid message payload"))?;
        Ok(Self {
            wire_version: wire.wire_version,
            replica_id: wire.replica_id,
            sequence: wire.sequence,
            message,
        })
    }
}

impl ServeEnvelope {
    pub fn new(replica_id: impl Into<String>, sequence: u64, message: ServeMessage) -> Self {
        Self {
            wire_version: SERVE_WIRE_VERSION,
            replica_id: replica_id.into(),
            sequence,
            message,
        }
    }

    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.wire_version != SERVE_WIRE_VERSION {
            return Err(ProtocolError::Invalid("unsupported wire version"));
        }
        let id = uuid::Uuid::parse_str(&self.replica_id)
            .map_err(|_| ProtocolError::Invalid("invalid replica UUID"))?;
        if id.to_string() != self.replica_id {
            return Err(ProtocolError::Invalid(
                "replica UUID must use canonical lowercase form",
            ));
        }
        if self.sequence == 0 {
            return Err(ProtocolError::Invalid("sequence must be positive"));
        }
        self.message.validate()
    }
}

pub fn read_serve_frame(reader: &mut impl Read) -> Result<Option<ServeEnvelope>, ProtocolError> {
    let Some(body) = read_frame_body(reader)? else {
        return Ok(None);
    };
    let envelope: ServeEnvelope =
        serde_json::from_slice(&body).map_err(|_| ProtocolError::Schema)?;
    envelope.validate()?;
    Ok(Some(envelope))
}

pub fn write_serve_frame(
    writer: &mut impl Write,
    envelope: &ServeEnvelope,
) -> Result<(), ProtocolError> {
    envelope.validate()?;
    let body = serde_json::to_vec(envelope).map_err(|_| ProtocolError::Schema)?;
    write_frame_body(writer, &body)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServeState {
    Hello,
    HelloAck,
    Loading,
    Idle,
    Generating,
    Draining,
    Terminal,
}

/// Validates direction, ordering, sequences, and request identity for one replica channel.
#[derive(Debug, Clone)]
pub struct ServeSession {
    replica_id: String,
    parent_sequence: u64,
    child_sequence: u64,
    state: ServeState,
    active_request: Option<String>,
    next_token_index: u32,
}

impl ServeSession {
    pub fn new(replica_id: impl Into<String>) -> Self {
        Self {
            replica_id: replica_id.into(),
            parent_sequence: 0,
            child_sequence: 0,
            state: ServeState::Hello,
            active_request: None,
            next_token_index: 0,
        }
    }

    /// Build and record a parent-to-child message.
    pub fn outgoing(&mut self, message: ServeMessage) -> Result<ServeEnvelope, ProtocolError> {
        let sequence = self
            .parent_sequence
            .checked_add(1)
            .ok_or(ProtocolError::Invalid("sequence exhausted"))?;
        let envelope = ServeEnvelope::new(&self.replica_id, sequence, message);
        self.observe(true, &envelope)?;
        Ok(envelope)
    }

    /// Validate and record a child-to-parent message.
    pub fn incoming(&mut self, envelope: &ServeEnvelope) -> Result<(), ProtocolError> {
        self.observe(false, envelope)
    }

    fn observe(
        &mut self,
        from_parent: bool,
        envelope: &ServeEnvelope,
    ) -> Result<(), ProtocolError> {
        envelope.validate()?;
        if envelope.replica_id != self.replica_id {
            return Err(ProtocolError::Invalid("wrong replica identity"));
        }
        let last = if from_parent {
            self.parent_sequence
        } else {
            self.child_sequence
        };
        if last == 0 && envelope.sequence != 1 {
            return Err(ProtocolError::Invalid("first sequence must be one"));
        }
        if envelope.sequence <= last {
            return Err(ProtocolError::Invalid("duplicate or regressing sequence"));
        }
        use ServeMessage::*;
        use ServeState as S;
        let active = self.active_request.as_deref();
        let next = match (self.state, from_parent, &envelope.message) {
            (S::Hello, false, Hello { .. }) => S::HelloAck,
            (S::HelloAck, true, HelloAck {}) => S::Loading,
            (S::Loading, false, Ready { .. }) => S::Idle,
            (S::Idle, true, Generate { request_id, .. }) => {
                self.active_request = Some(request_id.clone());
                self.next_token_index = 0;
                S::Generating
            }
            (
                S::Generating,
                false,
                Token {
                    request_id, index, ..
                },
            ) if Some(request_id.as_str()) == active => {
                if *index != self.next_token_index {
                    return Err(ProtocolError::Invalid("token index out of order"));
                }
                self.next_token_index = index
                    .checked_add(1)
                    .ok_or(ProtocolError::Invalid("token index exhausted"))?;
                S::Generating
            }
            (
                S::Generating,
                false,
                Completed {
                    request_id,
                    completion_tokens,
                    ..
                },
            ) if Some(request_id.as_str()) == active => {
                // Each chunk carries at least one token; engines may batch several per chunk.
                if *completion_tokens < self.next_token_index {
                    return Err(ProtocolError::Invalid(
                        "completion_tokens is fewer than streamed chunks",
                    ));
                }
                self.active_request = None;
                S::Idle
            }
            (S::Generating, false, RequestFailed { request_id, .. })
                if Some(request_id.as_str()) == active =>
            {
                self.active_request = None;
                S::Idle
            }
            (S::Generating, false, Token { .. } | Completed { .. } | RequestFailed { .. }) => {
                return Err(ProtocolError::Invalid("message for unknown request"))
            }
            (S::HelloAck | S::Loading | S::Idle | S::Generating, false, Fatal { .. }) => {
                S::Terminal
            }
            (S::Idle, true, Shutdown {}) => S::Draining,
            _ => {
                return Err(ProtocolError::Invalid(
                    "wrong message direction or conversation order",
                ))
            }
        };
        if from_parent {
            self.parent_sequence = envelope.sequence;
        } else {
            self.child_sequence = envelope.sequence;
        }
        self.state = next;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "8c7d3f0e-3f5c-4a52-9b8a-2f4f3cfb6d11";

    fn child(
        session: &mut ServeSession,
        sequence: u64,
        message: ServeMessage,
    ) -> Result<(), ProtocolError> {
        session.incoming(&ServeEnvelope::new(ID, sequence, message))
    }

    fn ready_session() -> ServeSession {
        let mut session = ServeSession::new(ID);
        child(
            &mut session,
            1,
            ServeMessage::Hello {
                token: "a".repeat(64),
            },
        )
        .unwrap();
        session.outgoing(ServeMessage::HelloAck {}).unwrap();
        child(&mut session, 2, ServeMessage::Ready { model: "m".into() }).unwrap();
        session
    }

    fn generate(id: &str) -> ServeMessage {
        ServeMessage::Generate {
            request_id: id.into(),
            prompt: "hello world".into(),
            max_tokens: 4,
        }
    }

    #[test]
    fn serves_repeated_requests_then_shuts_down() {
        let mut session = ready_session();
        let mut sequence = 3;
        for request in ["r1", "r2"] {
            session.outgoing(generate(request)).unwrap();
            for index in 0..2 {
                child(
                    &mut session,
                    sequence,
                    ServeMessage::Token {
                        request_id: request.into(),
                        index,
                        text: "x".into(),
                    },
                )
                .unwrap();
                sequence += 1;
            }
            child(
                &mut session,
                sequence,
                ServeMessage::Completed {
                    request_id: request.into(),
                    prompt_tokens: 2,
                    completion_tokens: 2,
                    finish_reason: FinishReason::Stop,
                },
            )
            .unwrap();
            sequence += 1;
        }
        session.outgoing(ServeMessage::Shutdown {}).unwrap();
    }

    #[test]
    fn rejects_second_request_while_one_is_active() {
        let mut session = ready_session();
        session.outgoing(generate("r1")).unwrap();
        assert!(session.outgoing(generate("r2")).is_err());
    }

    #[test]
    fn rejects_tokens_for_other_requests_and_gaps() {
        let mut session = ready_session();
        session.outgoing(generate("r1")).unwrap();
        let other = ServeMessage::Token {
            request_id: "r2".into(),
            index: 0,
            text: "x".into(),
        };
        assert!(child(&mut session, 3, other).is_err());
        let gap = ServeMessage::Token {
            request_id: "r1".into(),
            index: 1,
            text: "x".into(),
        };
        assert!(child(&mut session, 3, gap).is_err());
    }

    #[test]
    fn completed_count_cannot_be_below_streamed_chunks() {
        let chunk = |index| ServeMessage::Token {
            request_id: "r1".into(),
            index,
            text: "x".into(),
        };
        let completed = |completion_tokens| ServeMessage::Completed {
            request_id: "r1".into(),
            prompt_tokens: 1,
            completion_tokens,
            finish_reason: FinishReason::Length,
        };
        let mut session = ready_session();
        session.outgoing(generate("r1")).unwrap();
        child(&mut session, 3, chunk(0)).unwrap();
        child(&mut session, 4, chunk(1)).unwrap();
        assert!(child(&mut session, 5, completed(1)).is_err());

        // Two chunks carrying five tokens is valid.
        let mut session = ready_session();
        session.outgoing(generate("r1")).unwrap();
        child(&mut session, 3, chunk(0)).unwrap();
        child(&mut session, 4, chunk(1)).unwrap();
        child(&mut session, 5, completed(5)).unwrap();
    }

    #[test]
    fn request_failure_returns_replica_to_idle() {
        let mut session = ready_session();
        session.outgoing(generate("r1")).unwrap();
        child(
            &mut session,
            3,
            ServeMessage::RequestFailed {
                request_id: "r1".into(),
                code: "bad_prompt".into(),
                message: "rejected".into(),
            },
        )
        .unwrap();
        session.outgoing(generate("r2")).unwrap();
    }

    #[test]
    fn generate_before_ready_is_rejected() {
        let mut session = ServeSession::new(ID);
        child(
            &mut session,
            1,
            ServeMessage::Hello {
                token: "a".repeat(64),
            },
        )
        .unwrap();
        session.outgoing(ServeMessage::HelloAck {}).unwrap();
        assert!(session.outgoing(generate("r1")).is_err());
    }

    #[test]
    fn frames_round_trip_and_reject_unknown_fields() {
        let envelope = ServeEnvelope::new(ID, 1, generate("r1"));
        let mut bytes = Vec::new();
        write_serve_frame(&mut bytes, &envelope).unwrap();
        let decoded = read_serve_frame(&mut bytes.as_slice()).unwrap().unwrap();
        assert_eq!(decoded, envelope);

        let body = format!(
            r#"{{"wire_version":1,"replica_id":"{ID}","sequence":1,"kind":"shutdown","payload":{{}},"extra":1}}"#
        );
        let mut framed = (body.len() as u32).to_be_bytes().to_vec();
        framed.extend_from_slice(body.as_bytes());
        assert!(matches!(
            read_serve_frame(&mut framed.as_slice()),
            Err(ProtocolError::Schema)
        ));
    }

    #[test]
    fn validates_limits() {
        assert!(ServeMessage::Generate {
            request_id: "has space".into(),
            prompt: "p".into(),
            max_tokens: 1
        }
        .validate()
        .is_err());
        assert!(ServeMessage::Generate {
            request_id: "r".into(),
            prompt: "p".into(),
            max_tokens: 0
        }
        .validate()
        .is_err());
        assert!(ServeMessage::Generate {
            request_id: "r".into(),
            prompt: String::new(),
            max_tokens: 1
        }
        .validate()
        .is_err());
    }
}
