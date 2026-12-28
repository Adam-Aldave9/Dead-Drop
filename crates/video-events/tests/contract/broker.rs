//! A Kafka of its own for each test, in a container that goes away with it.

use std::{net::Ipv4Addr, process::Command};

use video_env::Env;

const IMAGE: &str = "apache/kafka:4.4.0";

pub struct Broker {
    container: String,
    pub address: String,
}

impl Broker {
    /// Does not start it yet.
    pub async fn create(env: &Env) -> Self {
        // Somebody else could take the port before the container does, but there are many.
        let free = (Ipv4Addr::LOCALHOST, 0).into();
        let port = env.network.listen(free).await.unwrap();
        let port = port.local_addr().unwrap().port();
        let address = format!("127.0.0.1:{port}");
        let name = format!("video-events-test-{port}");
        let published = format!("{address}:9092");
        let advertised = format!("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://{address}");
        let mut arguments = vec!["create", "--name", &name, "--publish", &published];
        arguments.extend(["--memory", "768m"]);
        for setting in [
            advertised.as_str(),
            "KAFKA_NODE_ID=1",
            "KAFKA_PROCESS_ROLES=broker,controller",
            "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093",
            "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
            "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
            "KAFKA_HEAP_OPTS=-Xms384m -Xmx384m",
        ] {
            arguments.extend(["--env", setting]);
        }
        arguments.push(IMAGE);
        docker(&arguments);
        Self {
            container: name,
            address,
        }
    }

    pub fn start(&self) {
        docker(&["start", &self.container]);
    }

    /// As in a crash. Its disk stays.
    pub fn kill(&self) {
        docker(&["kill", &self.container]);
    }

    /// It keeps its connections, but does not answer any more.
    pub fn freeze(&self) {
        docker(&["pause", &self.container]);
    }

    pub fn thaw(&self) {
        docker(&["unpause", &self.container]);
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        let removed = Command::new("docker")
            .args(["rm", "--force", "--volumes", &self.container])
            .output();
        if !removed.is_ok_and(|removed| removed.status.success()) {
            eprintln!("the container {} is still there", self.container);
        }
    }
}

fn docker(arguments: &[&str]) {
    let output = Command::new("docker").args(arguments).output().unwrap();
    let errors = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "docker {arguments:?}: {errors}");
}
