//! What `video-env` promises, checked against both the real and the simulated version.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::RefCell,
    collections::BTreeSet,
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    rc::Rc,
    thread,
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::oneshot,
};
use video_env::{DirEntry, EntryKind, Env, TimedOut, sim::SimDisk};

fn on_both<F: Future<Output = ()> + 'static>(contract: fn(Env, PathBuf) -> F) {
    let folder = tempfile::tempdir().unwrap();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(contract(Env::real(), folder.path().to_owned()));

    let mut sim = video_sim::builder(1).build();
    let env = Env::simulated(1, SimDisk::new());
    sim.client("node", async move {
        env.disk.create_dir(Path::new("/data"))?;
        contract(env, "/data".into()).await;
        Ok(())
    });
    sim.run().unwrap();
}

#[test]
fn files_keep_what_is_written() {
    on_both(|env, root| async move {
        let path = root.join("file");
        assert_eq!(
            env.disk.open(&path).unwrap_err().kind(),
            ErrorKind::NotFound
        );

        let file = env.disk.create_new(&path).unwrap();
        file.write_at(0, b"hello world").unwrap();
        file.write_at(6, b"there").unwrap();
        file.sync().unwrap();
        assert_eq!(
            env.disk.create_new(&path).unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );

        let file = env.disk.open_or_create(&path).unwrap();
        assert_eq!(file.size().unwrap(), 11);
        let mut text = [0; 5];
        file.read_at(6, &mut text).unwrap();
        assert_eq!(&text, b"there");
        assert_eq!(
            file.read_at(7, &mut text).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    });
}

#[test]
fn a_file_grows_with_zeros() {
    on_both(|env, root| async move {
        let file = env.disk.create_new(&root.join("file")).unwrap();
        file.write_at(0, &[1; 8]).unwrap();
        file.set_len(2).unwrap();
        file.set_len(4).unwrap();
        file.write_at(6, &[1; 2]).unwrap();

        let mut bytes = [9; 8];
        file.read_at(0, &mut bytes).unwrap();
        assert_eq!(bytes, [1, 1, 0, 0, 0, 0, 1, 1]);
        assert_eq!(file.size().unwrap(), 8);
    });
}

#[test]
fn folders_list_their_entries_in_order() {
    on_both(|env, root| async move {
        let folder = root.join("folder");
        env.disk.create_dir(&folder).unwrap();
        assert_eq!(
            env.disk.create_dir(&folder).unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );
        let orphan = root.join("missing/folder");
        assert_eq!(
            env.disk.create_dir(&orphan).unwrap_err().kind(),
            ErrorKind::NotFound
        );

        env.disk.create_dir(&folder.join("b")).unwrap();
        for (name, size) in [("c", 3), ("a", 1)] {
            let file = env.disk.create_new(&folder.join(name)).unwrap();
            file.write_at(0, &vec![0; size]).unwrap();
        }
        let entry = |name: &str, kind| DirEntry {
            path: folder.join(name),
            kind,
        };
        assert_eq!(
            env.disk.read_dir(&folder).unwrap(),
            [
                entry("a", EntryKind::File { size: 1 }),
                entry("b", EntryKind::Folder),
                entry("c", EntryKind::File { size: 3 }),
            ]
        );
        assert_eq!(
            env.disk.read_dir(&root.join("missing")).unwrap_err().kind(),
            ErrorKind::NotFound
        );
    });
}

#[test]
fn a_rename_replaces_the_target() {
    on_both(|env, root| async move {
        let (old, new) = (root.join("old"), root.join("new"));
        for (path, text) in [(&old, b"old"), (&new, b"new")] {
            let file = env.disk.create_new(path).unwrap();
            file.write_at(0, text).unwrap();
            file.sync().unwrap();
        }
        env.disk.rename(&old, &new).unwrap();
        env.disk.sync_dir(&root).unwrap();

        let mut text = [0; 3];
        env.disk.open(&new).unwrap().read_at(0, &mut text).unwrap();
        assert_eq!(&text, b"old");
        for missing in [
            env.disk.open(&old).unwrap_err(),
            env.disk.rename(&old, &new).unwrap_err(),
            env.disk.remove_file(&old).unwrap_err(),
            env.disk.sync_dir(&root.join("missing")).unwrap_err(),
        ] {
            assert_eq!(missing.kind(), ErrorKind::NotFound);
        }

        env.disk.remove_file(&new).unwrap();
        assert_eq!(env.disk.read_dir(&root).unwrap(), []);
    });
}

#[test]
fn a_folder_is_removed_with_everything_in_it() {
    on_both(|env, root| async move {
        let folder = root.join("folder");
        for path in [&folder, &folder.join("inner"), &root.join("other")] {
            env.disk.create_dir(path).unwrap();
        }
        for name in ["file", "inner/file"] {
            env.disk.create_new(&folder.join(name)).unwrap();
        }
        env.disk.remove_dir_all(&folder).unwrap();
        let other = DirEntry {
            path: root.join("other"),
            kind: EntryKind::Folder,
        };
        assert_eq!(env.disk.read_dir(&root).unwrap(), [other]);
        assert_eq!(
            env.disk.remove_dir_all(&folder).unwrap_err().kind(),
            ErrorKind::NotFound
        );
        env.disk.create_dir(&folder).unwrap();
        assert_eq!(env.disk.read_dir(&folder).unwrap(), []);
    });
}

#[test]
fn only_one_holder_can_lock_a_file() {
    on_both(|env, root| async move {
        let path = root.join("lock");
        let lock = env.disk.lock(&path).unwrap();
        assert_eq!(
            env.disk.lock(&path).err().unwrap().kind(),
            ErrorKind::WouldBlock
        );
        drop(lock);
        drop(env.disk.lock(&path).unwrap());
    });
}

#[test]
fn time_passes_and_limits_waiting() {
    on_both(|env, _| async move {
        let pause = Duration::from_millis(20);
        let (time, instant) = (env.clock.now(), env.clock.instant());
        env.clock.sleep(pause).await;
        assert!(env.clock.now() >= time.saturating_add(pause));
        assert!(env.clock.instant() >= instant + pause);

        assert_eq!(env.timeout(pause, async { 1 }).await, Ok(1));
        assert_eq!(
            env.timeout(pause, std::future::pending::<()>()).await,
            Err(TimedOut)
        );
    });
}

#[test]
fn random_bytes_do_not_repeat() {
    on_both(|env, _| async move {
        assert_ne!(env.random_bytes::<16>(), env.random_bytes::<16>());
    });
}

#[test]
fn blocking_work_finishes_even_if_nobody_waits() {
    on_both(|env, _| async move {
        assert_eq!(env.blocking(|| 1).await, Ok(1));

        let (sender, finished) = oneshot::channel();
        let work = env.blocking(move || sender.send(()));
        let _ = env.timeout(Duration::ZERO, work).await;
        finished.await.unwrap();
    });
}

#[test]
fn connections_carry_bytes_both_ways() {
    on_both(|env, _| async move {
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let listener = env.network.listen(address).await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let (accepted, connected) =
            tokio::join!(listener.accept(), env.network.connect("127.0.0.1", port));
        let (mut server, mut client) = (accepted.unwrap().0, connected.unwrap());

        client.write_all(b"ping").await.unwrap();
        let mut text = [0; 4];
        server.read_exact(&mut text).await.unwrap();
        assert_eq!(&text, b"ping");
        server.write_all(b"pong").await.unwrap();
        client.read_exact(&mut text).await.unwrap();
        assert_eq!(&text, b"pong");

        drop((listener, server, client));
        let refused = env.network.connect("127.0.0.1", port).await;
        assert_eq!(refused.err().unwrap().kind(), ErrorKind::ConnectionRefused);
    });
}

/// Real time goes by while a busy computer starts one machine after another.
#[test]
fn simulated_machines_read_the_same_time_whenever_they_start() {
    let mut sim = video_sim::builder(1).build();
    let times = Rc::new(RefCell::new(BTreeSet::new()));
    for name in ["early", "late"] {
        let (env, times) = (Env::simulated(1, SimDisk::new()), Rc::clone(&times));
        sim.client(name, async move {
            env.clock.sleep(Duration::from_millis(10)).await;
            times.borrow_mut().insert(env.clock.instant());
            Ok(())
        });
        #[expect(clippy::disallowed_methods, reason = "it has to be real time")]
        thread::sleep(Duration::from_millis(50));
    }
    sim.run().unwrap();
    assert_eq!(times.borrow().len(), 1, "{times:?}");
}
