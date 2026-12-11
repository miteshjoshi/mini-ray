//! Versioned, bounded Rust/Python wire messages. No scheduler or PyTorch dependency.

use serde::{Deserialize, Deserializer, Serialize};
use std::fmt;
use std::io::{self, Read, Write};
use thiserror::Error;

pub const WIRE_VERSION: u32 = 1;
pub const MAX_FRAME_BYTES: usize = 64 * 1024;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("IPC I/O: {0}")]
    Io(#[from] io::Error),
    #[error("invalid IPC frame length {0} (expected 1..=65536)")]
    FrameLength(u32),
    // Never include a JSON payload or deserializer error that could expose a token.
    #[error("invalid IPC JSON or message schema")]
    Schema,
    #[error("invalid IPC message: {0}")]
    Invalid(&'static str),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrainConfig {
    pub learning_rate: f64,
    pub steps: u32,
    pub seed: u32,
}

impl TrainConfig {
    pub fn validate(&self) -> Result<(), ProtocolError> {
        if !self.learning_rate.is_finite() || self.learning_rate <= 0.0 {
            return Err(ProtocolError::Invalid(
                "learning_rate must be finite and positive",
            ));
        }
        if !(1..=100_000).contains(&self.steps) {
            return Err(ProtocolError::Invalid("steps must be in 1..=100000"));
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "payload",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Message {
    Hello {
        token: String,
    },
    HelloAck {},
    Ready {},
    Run {
        config: TrainConfig,
    },
    Started {},
    Metric {
        step: u64,
        loss: f64,
    },
    Result {
        initial_loss: f64,
        final_loss: f64,
        model_file: String,
    },
    Error {
        code: String,
        message: String,
    },
    Cancel {
        reason: String,
    },
    Cancelled {},
}

impl Message {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Hello { .. } => "hello",
            Self::HelloAck {} => "hello_ack",
            Self::Ready {} => "ready",
            Self::Run { .. } => "run",
            Self::Started {} => "started",
            Self::Metric { .. } => "metric",
            Self::Result { .. } => "result",
            Self::Error { .. } => "error",
            Self::Cancel { .. } => "cancel",
            Self::Cancelled {} => "cancelled",
        }
    }

    pub fn validate(&self) -> Result<(), ProtocolError> {
        match self {
            Self::Hello { token }
                if token.len() != 64
                    || !token
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) =>
            {
                Err(ProtocolError::Invalid(
                    "hello token must be 64 lowercase hex characters",
                ))
            }
            Self::Run { config } => config.validate(),
            Self::Metric { loss, .. } if !loss.is_finite() => {
                Err(ProtocolError::Invalid("loss must be finite"))
            }
            Self::Result {
                initial_loss,
                final_loss,
                model_file,
            } => {
                if !initial_loss.is_finite() || !final_loss.is_finite() {
                    return Err(ProtocolError::Invalid("result losses must be finite"));
                }
                if model_file != "model.pt" {
                    return Err(ProtocolError::Invalid("model_file must be model.pt"));
                }
                Ok(())
            }
            Self::Error { code, message }
                if code.is_empty()
                    || code.len() > 128
                    || message.is_empty()
                    || message.len() > 4096 =>
            {
                Err(ProtocolError::Invalid(
                    "error fields exceed limits or are empty",
                ))
            }
            Self::Cancel { reason } if reason.is_empty() || reason.len() > 1024 => Err(
                ProtocolError::Invalid("cancel reason exceeds limit or is empty"),
            ),
            _ => Ok(()),
        }
    }
}

impl fmt::Debug for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Message contents can include a launch token or sensitive application errors.
        f.debug_struct("Message")
            .field("kind", &self.kind())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Envelope {
    pub wire_version: u32,
    pub invocation_id: String,
    pub sequence: u64,
    #[serde(flatten)]
    pub message: Message,
}

impl<'de> Deserialize<'de> for Envelope {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Avoid flatten + deny_unknown_fields, which serde does not support together.
        // RawValue preserves duplicate payload fields for the typed deserializer.
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            wire_version: u32,
            invocation_id: String,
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
            invocation_id: wire.invocation_id,
            sequence: wire.sequence,
            message,
        })
    }
}

impl Envelope {
    pub fn new(invocation_id: impl Into<String>, sequence: u64, message: Message) -> Self {
        Self {
            wire_version: WIRE_VERSION,
            invocation_id: invocation_id.into(),
            sequence,
            message,
        }
    }

    pub fn validate(&self) -> Result<(), ProtocolError> {
        if self.wire_version != WIRE_VERSION {
            return Err(ProtocolError::Invalid("unsupported wire version"));
        }
        let id = uuid::Uuid::parse_str(&self.invocation_id)
            .map_err(|_| ProtocolError::Invalid("invalid invocation UUID"))?;
        if id.to_string() != self.invocation_id {
            return Err(ProtocolError::Invalid(
                "invocation UUID must use canonical lowercase form",
            ));
        }
        if self.sequence == 0 {
            return Err(ProtocolError::Invalid("sequence must be positive"));
        }
        self.message.validate()
    }
}

/// Clean EOF before a header is None. Partial header/body EOF is always an error.
/// Blocking/deadline behavior is supplied by the reader, not by this pure codec.
pub fn read_frame(reader: &mut impl Read) -> Result<Option<Envelope>, ProtocolError> {
    let Some(body) = read_frame_body(reader)? else {
        return Ok(None);
    };
    let envelope: Envelope = serde_json::from_slice(&body).map_err(|_| ProtocolError::Schema)?;
    envelope.validate()?;
    Ok(Some(envelope))
}

pub fn write_frame(writer: &mut impl Write, envelope: &Envelope) -> Result<(), ProtocolError> {
    envelope.validate()?;
    let body = serde_json::to_vec(envelope).map_err(|_| ProtocolError::Schema)?;
    write_frame_body(writer, &body)
}

/// Length-prefixed framing shared by the training and serving conversations.
pub fn read_frame_body(reader: &mut impl Read) -> Result<Option<Vec<u8>>, ProtocolError> {
    let mut header = [0; 4];
    loop {
        match reader.read(&mut header[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
    reader.read_exact(&mut header[1..])?;
    let length = u32::from_be_bytes(header);
    if length == 0 || length as usize > MAX_FRAME_BYTES {
        return Err(ProtocolError::FrameLength(length));
    }
    let mut body = vec![0; length as usize];
    reader.read_exact(&mut body)?;
    Ok(Some(body))
}

pub fn write_frame_body(writer: &mut impl Write, body: &[u8]) -> Result<(), ProtocolError> {
    if body.is_empty() || body.len() > MAX_FRAME_BYTES {
        return Err(ProtocolError::FrameLength(body.len() as u32));
    }
    writer.write_all(&(body.len() as u32).to_be_bytes())?;
    writer.write_all(body)?;
    Ok(())
}
