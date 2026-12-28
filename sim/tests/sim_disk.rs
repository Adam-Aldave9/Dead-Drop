//! What the simulated disk does that a test cannot make a real one do.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    io::{self, ErrorKind},
    path::Path,
    rc::Rc,
};

use video_env::{
    Env,
    sim::{Fault, SimDisk},
};

const BLOCK: usize = 512;

/// Runs `before` on a host, cuts its power, and runs `after` once it is back.
fn across_a_power_cut<T: 'static>(
    seed: u64,
    before: impl Fn(&Env) + 'static,
    after: impl Fn(&Env) -> T + 'static,
) -> T {
    let mut builder = video_sim::builder(seed);
    builder.fs().block_size(BLOCK as u64);
    let mut sim = builder.build();

    let env = Env::simulated(seed, SimDisk::new());
    let restarted = Cell::new(false);
    let steps = Rc::new((before, after));
    let result = Rc::new(RefCell::new(None));
    let output = Rc::clone(&result);
    sim.host("node", move || {
        let (env, steps, output) = (env.clone(), Rc::clone(&steps), Rc::clone(&output));
        let restarted = restarted.replace(true);
        async move {
            if restarted {
                *output.borrow_mut() = Some(steps.1(&env));
            } else {
                steps.0(&env);
            }
            Ok(())
        }
    });
    sim.step().unwrap();
    sim.crash("node");
    sim.bounce("node");
    sim.step().unwrap();
    result.take().unwrap()
}

fn on_a_host(disk: SimDisk, test: impl FnOnce(&Env) + 'static) {
    let mut sim = video_sim::builder(1).build();
    sim.client("node", async move {
        test(&Env::simulated(1, disk));
        Ok(())
    });
    sim.run().unwrap();
}

fn names(env: &Env) -> Vec<String> {
    let entries = env.disk.read_dir(Path::new("/")).unwrap();
    entries
        .iter()
        .map(|entry| entry.path.display().to_string())
        .collect()
}

#[test]
fn a_power_cut_loses_whatever_was_not_synced() {
    let left = across_a_power_cut(
        1,
        |env| {
            let root = Path::new("/");
            let write = |name: &str| {
                let file = env.disk.create_new(&root.join(name)).unwrap();
                file.write_at(0, b"data").unwrap();
                file
            };
            write("synced.tmp").sync().unwrap();
            env.disk
                .rename(&root.join("synced.tmp"), &root.join("synced"))
                .unwrap();
            env.disk.sync_dir(root).unwrap();

            write("folder-not-synced").sync().unwrap();
            write("nothing-synced");
        },
        |env| {
            let mut data = [0; 4];
            let file = env.disk.open(Path::new("/synced")).unwrap();
            file.read_at(0, &mut data).unwrap();
            assert_eq!(&data, b"data");
            names(env)
        },
    );
    assert_eq!(left, ["/synced"]);
}

#[test]
fn syncing_a_folder_does_not_save_its_own_name() {
    let folder = Path::new("/folder");
    let fill = |env: &Env, name: &str| {
        env.disk.create_dir(folder).unwrap();
        env.disk.create_dir(&folder.join("inner")).unwrap();
        let file = env.disk.create_new(&folder.join(name)).unwrap();
        file.write_at(0, b"data").unwrap();
        file.sync().unwrap();
        env.disk.sync_dir(folder).unwrap();
    };
    across_a_power_cut(
        1,
        move |env| fill(env, "first"),
        move |env| {
            assert!(names(env).is_empty());
            let missing = env.disk.open(&folder.join("first")).unwrap_err();
            assert_eq!(missing.kind(), ErrorKind::NotFound);
            // A new folder does not bring the old files back.
            fill(env, "second");
            let entries = env.disk.read_dir(folder).unwrap();
            let paths: Vec<_> = entries.iter().map(|entry| &entry.path).collect();
            assert_eq!(paths, [&folder.join("inner"), &folder.join("second")]);
        },
    );
    across_a_power_cut(
        1,
        move |env| {
            fill(env, "first");
            env.disk.sync_dir(Path::new("/")).unwrap();
        },
        move |env| assert_eq!(env.disk.read_dir(folder).unwrap().len(), 2),
    );
}

#[test]
fn an_unsynced_write_can_survive_in_part() {
    let survived: BTreeSet<usize> = (0..30)
        .map(|seed| {
            across_a_power_cut(
                seed,
                |env| {
                    let file = env.disk.create_new(Path::new("/file")).unwrap();
                    file.write_at(0, &[0; 4 * BLOCK]).unwrap();
                    file.sync().unwrap();
                    env.disk.sync_dir(Path::new("/")).unwrap();
                    file.write_at(0, &[1; 4 * BLOCK]).unwrap();
                },
                |env| {
                    let mut data = [0; 4 * BLOCK];
                    let file = env.disk.open(Path::new("/file")).unwrap();
                    file.read_at(0, &mut data).unwrap();
                    assert!(data.is_sorted_by(|a, b| a >= b));
                    data.iter().filter(|byte| **byte == 1).count()
                },
            )
        })
        .collect();
    assert_eq!(survived, (0..=4).map(|blocks| blocks * BLOCK).collect());
}

#[test]
fn an_unsynced_length_never_survives_in_part() {
    let old = BLOCK as u64;
    let new = 8 * old;
    for seed in 0..30 {
        let size = across_a_power_cut(
            seed,
            move |env| {
                let file = env.disk.create_new(Path::new("/file")).unwrap();
                file.set_len(old).unwrap();
                file.sync().unwrap();
                env.disk.sync_dir(Path::new("/")).unwrap();
                file.set_len(new).unwrap();
            },
            |env| env.disk.open(Path::new("/file")).unwrap().size().unwrap(),
        );
        assert!([old, new].contains(&size), "{size} bytes");
    }
}

#[test]
fn a_restarted_host_does_not_repeat_its_random_numbers() {
    let draw = |env: &Env| env.random_bytes::<16>();
    let first = Rc::new(Cell::new([0; 16]));
    let saved = Rc::clone(&first);
    let second = across_a_power_cut(1, move |env| saved.set(draw(env)), draw);
    assert_ne!(first.get(), second);
    assert_eq!(first.get(), draw(&Env::simulated(1, SimDisk::new())));
}

#[test]
fn a_full_disk_refuses_to_grow_a_file() {
    on_a_host(SimDisk::with_capacity(100), |env| {
        let full = |result: io::Result<()>| result.unwrap_err().kind() == ErrorKind::StorageFull;
        let first = env.disk.create_new(Path::new("/first")).unwrap();
        first.write_at(0, &[1; 60]).unwrap();
        env.disk.create_dir(Path::new("/folder")).unwrap();
        let second = env.disk.create_new(Path::new("/folder/second")).unwrap();
        second.set_len(40).unwrap();

        assert!(full(second.set_len(41)));
        assert!(full(second.write_at(40, &[1])));
        assert!(full(second.write_at(100, &[1])));
        assert_eq!(second.size().unwrap(), 40);

        second.write_at(0, &[1; 40]).unwrap();
        first.set_len(50).unwrap();
        second.set_len(50).unwrap();
        env.disk.remove_file(Path::new("/first")).unwrap();
        second.set_len(100).unwrap();
    });
}

#[test]
fn one_call_can_fail() {
    let disk = SimDisk::new();
    on_a_host(disk.clone(), move |env| {
        let file = env.disk.create_new(Path::new("/file")).unwrap();
        disk.break_after(1, Fault::FailOnce);
        file.write_at(0, b"a").unwrap();
        file.write_at(1, b"b").unwrap_err();
        file.write_at(1, b"c").unwrap();
        assert!(disk.repair());

        let mut data = [0; 2];
        file.read_at(0, &mut data).unwrap();
        assert_eq!(&data, b"ac");
    });
}

#[test]
fn a_stopped_disk_fails_every_call_until_it_is_repaired() {
    let disk = SimDisk::new();
    on_a_host(disk.clone(), move |env| {
        let path = Path::new("/file");
        let file = env.disk.create_new(path).unwrap();
        disk.break_after(0, Fault::Stop);
        file.write_at(0, b"a").unwrap_err();
        file.sync().unwrap_err();
        file.size().unwrap_err();
        env.disk.open(path).unwrap_err();
        env.disk.read_dir(Path::new("/")).unwrap_err();
        assert!(disk.repair());
        assert_eq!(file.size().unwrap(), 0);

        disk.break_after(5, Fault::Stop);
        file.write_at(0, b"a").unwrap();
        assert!(!disk.repair());
    });
}
