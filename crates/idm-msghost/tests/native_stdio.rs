use std::{
    io::Write,
    process::{Command, Stdio},
};

#[test]
fn browser_receives_a_length_prefixed_ping_reply() -> anyhow::Result<()> {
    let mut host = Command::new(env!("CARGO_BIN_EXE_idm-msghost"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut input = host.stdin.take().unwrap();
    let ping = br#"{"type":"ping"}"#;
    input.write_all(&(ping.len() as u32).to_ne_bytes())?;
    input.write_all(ping)?;
    drop(input);

    let output = host.wait_with_output()?;
    assert!(output.status.success());
    let (length, message) = output.stdout.split_at(4);
    assert_eq!(
        u32::from_ne_bytes(length.try_into()?) as usize,
        message.len()
    );
    let reply: serde_json::Value = serde_json::from_slice(message)?;
    assert_eq!(reply["type"], "pong");
    assert!(reply["desktop_connected"].is_boolean());
    Ok(())
}
