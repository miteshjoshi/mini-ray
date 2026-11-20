use mini_ray_launcher::protocol::{
    read_frame, write_frame, Envelope, Message, ProtocolError, TrainConfig,
};
use mini_ray_launcher::session::{Role, Session};
use std::io::{self, Cursor, Read, Write};

const ID: &str = "00000000-0000-4000-8000-000000000001";

fn frame(body: &[u8]) -> Vec<u8> {
    let mut bytes = (body.len() as u32).to_be_bytes().to_vec();
    bytes.extend_from_slice(body);
    bytes
}

fn read_json(body: &str) -> Result<Option<Envelope>, ProtocolError> {
    read_frame(&mut Cursor::new(frame(body.as_bytes())))
}

struct Fragmented<T> {
    inner: T,
    chunk: usize,
}
impl<T: Read> Read for Fragmented<T> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let limit = output.len().min(self.chunk);
        self.inner.read(&mut output[..limit])
    }
}
impl<T: Write> Write for Fragmented<T> {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        self.inner.write(&input[..input.len().min(self.chunk)])
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[test]
fn all_shared_valid_vectors_survive_fragmented_reads_and_writes() {
    let corpus: serde_json::Value =
        serde_json::from_str(include_str!("../../../python/tests/wire_cases.json")).unwrap();
    for case in corpus["valid"].as_array().unwrap() {
        let json = serde_json::to_string(&case["message"]).unwrap();
        let expected = read_json(&json).unwrap().unwrap();
        let mut writer = Fragmented {
            inner: Vec::new(),
            chunk: 1,
        };
        write_frame(&mut writer, &expected).unwrap();
        let mut reader = Fragmented {
            inner: Cursor::new(writer.inner),
            chunk: 1,
        };
        assert_eq!(
            read_frame(&mut reader).unwrap().unwrap(),
            expected,
            "{}",
            case["name"]
        );
        assert!(read_frame(&mut reader).unwrap().is_none());
    }
}

#[test]
fn shared_invalid_vectors_are_rejected_without_dumping_payloads() {
    let corpus: serde_json::Value =
        serde_json::from_str(include_str!("../../../python/tests/wire_cases.json")).unwrap();
    for case in corpus["invalid"].as_array().unwrap() {
        let error = read_json(case["json"].as_str().unwrap()).unwrap_err();
        assert!(
            !error.to_string().contains("secret-marker"),
            "{}",
            case["name"]
        );
    }
}

#[test]
fn consecutive_frames_leave_the_next_frame_available() {
    let a = Envelope::new(ID, 1, Message::Ready {});
    let b = Envelope::new(ID, 2, Message::Started {});
    let mut bytes = Vec::new();
    write_frame(&mut bytes, &a).unwrap();
    write_frame(&mut bytes, &b).unwrap();
    let mut reader = Cursor::new(bytes);
    assert_eq!(read_frame(&mut reader).unwrap(), Some(a));
    assert_eq!(read_frame(&mut reader).unwrap(), Some(b));
    assert_eq!(read_frame(&mut reader).unwrap(), None);
}

#[test]
fn reject_zero_and_oversized_lengths_before_reading_a_body() {
    for length in [0u32, 65537, u32::MAX] {
        assert!(matches!(read_frame(&mut Cursor::new(length.to_be_bytes())),
            Err(ProtocolError::FrameLength(value)) if value == length));
    }
}

#[test]
fn exact_frame_limit_accepts_valid_json_but_invalid_utf8_is_rejected() {
    let expected = Envelope::new(ID, 1, Message::Ready {});
    let mut body = serde_json::to_vec(&expected).unwrap();
    body.resize(65536, b' ');
    assert_eq!(
        read_frame(&mut Cursor::new(frame(&body))).unwrap(),
        Some(expected)
    );
    assert!(matches!(
        read_frame(&mut Cursor::new(frame(&[0xff]))),
        Err(ProtocolError::Schema)
    ));
}

#[test]
fn clean_eof_is_distinct_from_partial_header_or_body() {
    assert_eq!(
        read_frame(&mut Cursor::new(Vec::<u8>::new())).unwrap(),
        None
    );
    for bytes in [vec![0], vec![0, 0, 0], frame(b"{}")[..5].to_vec()] {
        assert!(
            matches!(read_frame(&mut Cursor::new(bytes)), Err(ProtocolError::Io(error))
            if error.kind() == io::ErrorKind::UnexpectedEof)
        );
    }
}

#[test]
fn reject_nonfinite_numbers_before_serialization() {
    for loss in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let envelope = Envelope::new(ID, 1, Message::Metric { step: 0, loss });
        let mut bytes = Vec::new();
        assert!(write_frame(&mut bytes, &envelope).is_err());
        assert!(bytes.is_empty());
    }
}

fn exchange(parent: &mut Session, child: &mut Session, sender: Role, message: Message) -> Envelope {
    if sender == Role::Parent {
        let envelope = parent.outgoing(message).unwrap();
        child.incoming(&envelope).unwrap();
        envelope
    } else {
        let envelope = child.outgoing(message).unwrap();
        parent.incoming(&envelope).unwrap();
        envelope
    }
}

#[test]
fn sessions_validate_full_conversation_and_refuse_duplicate_terminal() {
    let mut parent = Session::new(Role::Parent, ID);
    let mut child = Session::new(Role::Child, ID);
    exchange(
        &mut parent,
        &mut child,
        Role::Child,
        Message::Hello {
            token: "a".repeat(64),
        },
    );
    exchange(&mut parent, &mut child, Role::Parent, Message::HelloAck {});
    exchange(&mut parent, &mut child, Role::Child, Message::Ready {});
    exchange(
        &mut parent,
        &mut child,
        Role::Parent,
        Message::Run {
            config: TrainConfig {
                learning_rate: 0.01,
                steps: 20,
                seed: 42,
            },
        },
    );
    exchange(&mut parent, &mut child, Role::Child, Message::Started {});
    exchange(
        &mut parent,
        &mut child,
        Role::Child,
        Message::Metric { step: 1, loss: 0.5 },
    );
    let terminal = exchange(
        &mut parent,
        &mut child,
        Role::Child,
        Message::Result {
            initial_loss: 3.0,
            final_loss: 0.125,
            model_file: "model.pt".into(),
        },
    );
    let duplicate = Envelope {
        sequence: terminal.sequence + 1,
        ..terminal
    };
    assert!(parent.incoming(&duplicate).is_err());
}

#[test]
fn wrong_identity_direction_order_and_repeated_sequences_do_not_advance_state() {
    let mut parent = Session::new(Role::Parent, ID);
    assert!(parent.outgoing(Message::Ready {}).is_err());
    assert!(parent
        .incoming(&Envelope::new(
            ID,
            2,
            Message::Hello {
                token: "a".repeat(64)
            }
        ))
        .is_err());
    assert!(parent
        .incoming(&Envelope::new(ID, 1, Message::Started {}))
        .is_err());
    assert!(parent
        .incoming(&Envelope::new(
            "00000000-0000-4000-8000-000000000002",
            1,
            Message::Hello {
                token: "b".repeat(64)
            }
        ))
        .is_err());
    let hello = Envelope::new(
        ID,
        1,
        Message::Hello {
            token: "a".repeat(64),
        },
    );
    parent.incoming(&hello).unwrap();
    parent.outgoing(Message::HelloAck {}).unwrap();
    assert!(parent
        .incoming(&Envelope::new(ID, 1, Message::Ready {}))
        .is_err());
    parent
        .incoming(&Envelope::new(ID, 2, Message::Ready {}))
        .unwrap();
}

#[test]
fn debug_redacts_hello_token() {
    let envelope = Envelope::new(
        ID,
        1,
        Message::Hello {
            token: "a".repeat(64),
        },
    );
    assert!(!format!("{envelope:?}").contains(&"a".repeat(64)));
}
