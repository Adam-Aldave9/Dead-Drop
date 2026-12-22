use std::{future::pending, net::Ipv4Addr, time::Duration};

use http_body_util::Empty;
use hyper::{Request, StatusCode, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use reel_env::{Env, sim::SimDisk};
use reeld::Config;

async fn status(env: &Env) -> Result<StatusCode, Box<dyn std::error::Error>> {
    let limit = Duration::from_secs(1);
    let stream = env
        .timeout(limit, env.network.connect("node", 8080))
        .await??;
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
    let connection = tokio::spawn(connection);
    let request = Request::get("/")
        .header("host", "node")
        .body(Empty::<Bytes>::new())?;
    let response = env.timeout(limit, sender.send_request(request)).await??;
    drop(sender);
    connection.await??;
    Ok(response.status())
}

#[test]
fn a_node_answers_http_and_does_so_again_after_a_crash() {
    let mut sim = reel_sim::builder(1).build();
    let node = Env::simulated(1, SimDisk::new());
    sim.host("node", move || {
        let config = Config {
            listen: (Ipv4Addr::UNSPECIFIED, 8080).into(),
        };
        let node = node.clone();
        async { Ok(reeld::run(node, config, pending()).await?) }
    });

    let ask = |client: &'static str, sim: &mut turmoil::Sim<'_>| {
        let env = Env::simulated(2, SimDisk::new());
        sim.client(client, async move {
            assert_eq!(status(&env).await?, StatusCode::NOT_FOUND);
            Ok(())
        });
        sim.run().unwrap();
    };
    ask("before", &mut sim);
    sim.crash("node");
    sim.bounce("node");
    ask("after", &mut sim);
}
