//! A project's process into the project's capsule, before it is given anything to run.
//!
//! On SnoutData Cloud each project has one memory cap per host, its capsule: a systemd slice that
//! holds its database, its services and, through this, its functions. This runtime stays one container per host, so the host agent moves each project's
//! process out of the container's cgroup into the project's capsule.
//!
//! The move must come before the project's code runs: the kernel does not move memory already
//! charged when a process changes cgroup (proven on a test host, the doc's section 7.2), so anything
//! allocated before would stay counted against this container. A spare is booted unassigned (its
//! V8 platform, about 10 MB, stays this container's), then, once it is taken for a project, it is
//! moved and only then handed the project.
//!
//! How: the agent listens on `capsule.sock` in the directory this runtime reads manifests from (the
//! host's, mounted read-only; a socket is reached on a read-only mount). One line asked, one line
//! answered:
//!
//!   -> {"adopt": {"ref": "<project>", "pid": <pid in this container>}}
//!   <- {"adopted": true}        moved into the project's capsule
//!   <- {"adopted": false}       the project has no capsule on this host: it runs as before
//!   <- {"error": "<why>"}       it has one and could not be moved there: refused
//!
//! No socket: a host without capsules, and every process runs as before. A socket that does not
//! answer (the agent restarting) is tried for a few seconds, then the project's start is refused:
//! once a host has capsules, a project's code never runs outside its own.

use std::path::Path;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

/// The agent's socket, in the functions directory.
pub const SOCKET: &str = "capsule.sock";

/// How long a socket that refuses is tried again: an agent's restart is a few seconds.
const CONNECT_FOR: Duration = Duration::from_secs(8);
const CONNECT_EVERY: Duration = Duration::from_millis(250);
/// How long the agent has to move it.
const ANSWER_IN: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq)]
pub enum Adoption {
	/// In the project's capsule.
	Adopted,
	/// The host has no capsule for this project (or none at all): it runs where it is.
	NoCapsule,
}

/// The line asked.
pub fn ask(project: &str, pid: u32) -> String {
	format!("{}\n", serde_json::json!({ "adopt": { "ref": project, "pid": pid } }))
}

/// The line answered.
pub fn answer(line: &str) -> Result<Adoption, String> {
	let unclear = || "the host agent's answer was not understood".to_string();
	let value: serde_json::Value = serde_json::from_str(line.trim()).map_err(|_| unclear())?;
	if let Some(error) = value.get("error").and_then(serde_json::Value::as_str) {
		return Err(format!("it could not be put in the project's capsule: {error}"));
	}
	match value.get("adopted").and_then(serde_json::Value::as_bool) {
		Some(true) => Ok(Adoption::Adopted),
		Some(false) => Ok(Adoption::NoCapsule),
		None => Err(unclear()),
	}
}

/// Ask the agent at `socket` to move process `pid` into `project`'s capsule.
pub async fn adopt(socket: &Path, project: &str, pid: u32) -> Result<Adoption, String> {
	if !socket.exists() {
		return Ok(Adoption::NoCapsule);
	}
	let deadline = tokio::time::Instant::now() + CONNECT_FOR;
	let stream = loop {
		match UnixStream::connect(socket).await {
			Ok(stream) => break stream,
			Err(_) if tokio::time::Instant::now() < deadline => tokio::time::sleep(CONNECT_EVERY).await,
			Err(error) => return Err(format!("the host agent did not answer to put it in the project's capsule: {error}")),
		}
	};
	let (read, mut write) = stream.into_split();
	write
		.write_all(ask(project, pid).as_bytes())
		.await
		.map_err(|error| format!("the host agent could not be asked to put it in the project's capsule: {error}"))?;
	let mut lines = BufReader::new(read).lines();
	match tokio::time::timeout(ANSWER_IN, lines.next_line()).await {
		Ok(Ok(Some(line))) => answer(&line),
		Ok(Ok(None)) => Err("the host agent closed without putting it in the project's capsule".into()),
		Ok(Err(error)) => Err(format!("the host agent's answer could not be read: {error}")),
		Err(_) => Err("the host agent did not put it in the project's capsule in time".into()),
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use tokio::net::UnixListener;

	#[test]
	fn the_question_names_the_project_and_its_pid() {
		let line = ask("abcdefghjkmnp", 42);
		assert!(line.ends_with('\n'));
		let value: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
		assert_eq!(value["adopt"]["ref"], "abcdefghjkmnp");
		assert_eq!(value["adopt"]["pid"], 42);
	}

	#[test]
	fn every_answer_is_read_and_anything_else_refuses() {
		assert_eq!(answer("{\"adopted\": true}\n"), Ok(Adoption::Adopted));
		assert_eq!(answer("{\"adopted\": false}"), Ok(Adoption::NoCapsule));
		assert!(answer("{\"error\": \"no such process\"}").unwrap_err().contains("no such process"));
		assert!(answer("{}").is_err());
		assert!(answer("yes").is_err());
	}

	fn scratch(name: &str) -> std::path::PathBuf {
		let dir = std::env::temp_dir().join(format!("snout-capsule-{name}-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).unwrap();
		dir.join(SOCKET)
	}

	#[tokio::test]
	async fn no_socket_is_a_host_without_capsules() {
		assert_eq!(adopt(&scratch("none"), "abcdefghjkmnp", 7).await, Ok(Adoption::NoCapsule));
	}

	#[tokio::test]
	async fn the_agent_is_asked_and_its_answer_taken() {
		let socket = scratch("asked");
		let listener = UnixListener::bind(&socket).unwrap();
		let agent = tokio::spawn(async move {
			let (stream, _) = listener.accept().await.unwrap();
			let (read, mut write) = stream.into_split();
			let asked = BufReader::new(read).lines().next_line().await.unwrap().unwrap();
			write.write_all(b"{\"adopted\": true}\n").await.unwrap();
			asked
		});
		assert_eq!(adopt(&socket, "abcdefghjkmnp", 9).await, Ok(Adoption::Adopted));
		let asked: serde_json::Value = serde_json::from_str(&agent.await.unwrap()).unwrap();
		assert_eq!(asked["adopt"]["pid"], 9);
	}

	#[tokio::test]
	async fn a_socket_nobody_answers_refuses() {
		let socket = scratch("dead");
		// Bound then dropped: the file stays, nothing listens, as after an agent that died.
		drop(std::os::unix::net::UnixListener::bind(&socket).unwrap());
		let started = std::time::Instant::now();
		assert!(adopt(&socket, "abcdefghjkmnp", 9).await.is_err());
		assert!(started.elapsed() >= CONNECT_FOR);
	}
}
