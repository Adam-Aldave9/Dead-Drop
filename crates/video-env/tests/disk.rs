//! What only the real disk can show, because a simulation does one thing at a time.

use std::{path::PathBuf, thread};

use video_env::Env;

#[test]
fn a_folder_can_be_listed_while_its_files_go_away() {
    let folder = tempfile::tempdir().unwrap();
    let disk = Env::real().disk;
    let stays = folder.path().join("stays");
    disk.create_new(&stays).unwrap();
    let files: Vec<PathBuf> = (0..2_000)
        .map(|number| folder.path().join(number.to_string()))
        .collect();
    for file in &files {
        disk.create_new(file).unwrap();
    }
    thread::scope(|scope| {
        let removing = scope.spawn(|| {
            for file in &files {
                disk.remove_file(file).unwrap();
            }
        });
        while !removing.is_finished() {
            let listed = disk.read_dir(folder.path()).unwrap();
            assert!(listed.iter().any(|entry| entry.path == stays));
        }
    });
    assert_eq!(disk.read_dir(folder.path()).unwrap().len(), 1);
}
