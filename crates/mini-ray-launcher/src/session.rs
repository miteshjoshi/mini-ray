//! Conversation ordering is independent of framing and process supervision.

use crate::protocol::{Envelope, Message, ProtocolError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Parent,
    Child,
}

#[derive(Debug, Clone, Copy)]
enum State {
    Hello,
    HelloAck,
    Ready,
    Run,
    Started,
    Running,
    Cancelling,
    Terminal,
}

#[derive(Debug)]
pub struct Session {
    role: Role,
    invocation_id: String,
    parent_sequence: u64,
    child_sequence: u64,
    state: State,
}

impl Session {
    pub fn new(role: Role, invocation_id: impl Into<String>) -> Self {
        Self {
            role,
            invocation_id: invocation_id.into(),
            parent_sequence: 0,
            child_sequence: 0,
            state: State::Hello,
        }
    }

    pub fn outgoing(&mut self, message: Message) -> Result<Envelope, ProtocolError> {
        let last = match self.role {
            Role::Parent => self.parent_sequence,
            Role::Child => self.child_sequence,
        };
        let sequence = last
            .checked_add(1)
            .ok_or(ProtocolError::Invalid("sequence exhausted"))?;
        let envelope = Envelope::new(&self.invocation_id, sequence, message);
        self.observe(self.role, &envelope)?;
        Ok(envelope)
    }

    pub fn incoming(&mut self, envelope: &Envelope) -> Result<(), ProtocolError> {
        let sender = match self.role {
            Role::Parent => Role::Child,
            Role::Child => Role::Parent,
        };
        self.observe(sender, envelope)
    }

    fn observe(&mut self, sender: Role, envelope: &Envelope) -> Result<(), ProtocolError> {
        envelope.validate()?;
        if envelope.invocation_id != self.invocation_id {
            return Err(ProtocolError::Invalid("wrong invocation identity"));
        }
        let last = match sender {
            Role::Parent => self.parent_sequence,
            Role::Child => self.child_sequence,
        };
        if last == 0 && envelope.sequence != 1 {
            return Err(ProtocolError::Invalid("first sequence must be one"));
        }
        if envelope.sequence <= last {
            return Err(ProtocolError::Invalid("duplicate or regressing sequence"));
        }
        use Message::*;
        let next = match (self.state, sender, &envelope.message) {
            (State::Hello, Role::Child, Hello { .. }) => State::HelloAck,
            (State::HelloAck, Role::Parent, HelloAck {}) => State::Ready,
            (State::Ready, Role::Child, Ready {}) => State::Run,
            (State::Run, Role::Parent, Run { .. }) => State::Started,
            (State::Started, Role::Child, Started {}) => State::Running,
            (State::Running | State::Cancelling, Role::Child, Metric { .. }) => self.state,
            (State::Running | State::Cancelling, Role::Child, Result { .. }) => State::Terminal,
            (
                State::Ready | State::Run | State::Started | State::Running | State::Cancelling,
                Role::Child,
                Error { .. },
            ) => State::Terminal,
            (State::Started | State::Running, Role::Parent, Cancel { .. }) => State::Cancelling,
            (State::Cancelling, Role::Child, Started {}) => State::Cancelling,
            (State::Cancelling, Role::Child, Cancelled {}) => State::Terminal,
            _ => {
                return Err(ProtocolError::Invalid(
                    "wrong message direction or conversation order",
                ))
            }
        };
        match sender {
            Role::Parent => self.parent_sequence = envelope.sequence,
            Role::Child => self.child_sequence = envelope.sequence,
        };
        self.state = next;
        Ok(())
    }
}
