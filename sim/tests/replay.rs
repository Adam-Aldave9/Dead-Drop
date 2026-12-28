#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{cell::RefCell, net::Ipv4Addr, path::Path, rc::Rc};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use video_env::{Env, sim::SimDisk};

/// Two hosts exchange messages, and each reply depends on a random choice inside tokio.
fn trace(seed: u64) -> Vec<String> {
    let trace = Rc::new(RefCell::new(Vec::new()));
    let mut sim = video_sim::builder(seed).build();

    let server = Env::simulated(seed, SimDisk::new());
    sim.host("server", move || {
        let env = server.clone();
        async move {
            let address = (Ipv4Addr::UNSPECIFIED, 80).into();
            let listener = env.network.listen(address).await?;
            loop {
                let (mut stream, _) = listener.accept().await?;
                while let Ok(byte) = stream.read_u8().await {
                    let reply = tokio::select! {
                        () = async {} => byte,
                        () = async {} => byte + 100,
                    };
                    stream.write_u8(reply).await?;
                }
            }
        }
    });

    let log = Rc::clone(&trace);
    let env = Env::simulated(seed, SimDisk::new());
    sim.client("client", async move {
        let mut stream = env.network.connect("server", 80).await?;
        for message in 0..20 {
            stream.write_u8(message).await?;
            let reply = stream.read_u8().await?;
            let [random] = env.random_bytes();
            env.disk
                .create_dir(Path::new(&format!("/{random}-{message}")))?;
            let folders = env.disk.read_dir(Path::new("/"))?;
            log.borrow_mut()
                .push(format!("{:?} {reply} {folders:?}", env.clock.now()));
        }
        Ok(())
    });

    sim.run().unwrap();
    drop(sim);
    Rc::into_inner(trace).unwrap().into_inner()
}

#[test]
fn a_seed_replays_the_same_run() {
    assert_eq!(trace(1), trace(1));
    assert_ne!(trace(1), trace(2));
}
