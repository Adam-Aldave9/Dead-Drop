//! What must hold after every run. The numbers are those in the design.

use std::collections::{BTreeMap, BTreeSet};

use video_meta::State;
use video_types::{Outcome, UploadId, Video, VideoId};

use crate::{
    clients::{object, owner, title},
    history::{Answer, Call, Question},
};

/// Checks what the clients heard against the state that every node has in the end.
pub fn check(calls: &[Call], state: &State) {
    no_video_disappeared(calls, state);
    some_order_explains_every_answer(calls, state);
}

/// Rule 2.
fn no_video_disappeared(calls: &[Call], state: &State) {
    let deleted: BTreeSet<_> = calls
        .iter()
        .filter_map(|call| match call.question {
            Question::Delete(video) => Some(video),
            _ => None,
        })
        .collect();
    for call in calls {
        if let Some(video) = committed(call)
            && !deleted.contains(&video)
        {
            assert!(
                state.video(video).is_some(),
                "rule 2: {video:?} was committed and never deleted, but it is gone"
            );
        }
    }
}

/// Rule 9. The nodes agree on the whole state, and so on the kind of every file.
pub fn only_videos_are_processed(state: &State) {
    let files = state.videos();
    let videos = files.iter().filter(|file| file.kind.is_video());
    let originals: BTreeSet<_> = videos.map(|video| video.original.id()).collect();
    for queued in state.jobs() {
        let is_of_a_video = originals.contains(&queued.job.original);
        assert!(
            is_of_a_video,
            "rule 9: a file that is no video has {queued:?}"
        );
    }
    let processed = files
        .iter()
        .filter(|file| state.processing(file.id).is_some());
    let processed: BTreeSet<_> = processed.map(|video| video.original.id()).collect();
    let records = state.all_processing().len();
    assert_eq!(
        records,
        processed.len(),
        "rule 9: a file that is no video has a record"
    );
}

fn committed(call: &Call) -> Option<VideoId> {
    match call.end {
        Some((_, Answer::Changed(Outcome::VideoCommitted(video)))) => Some(video),
        _ => None,
    }
}

/// Rule 5. No upload can affect another one, so each has its own order.
fn some_order_explains_every_answer(calls: &[Call], state: &State) {
    let mut videos = BTreeMap::<VideoId, UploadId>::new();
    let mut histories = BTreeMap::<UploadId, Vec<&Call>>::new();
    for call in calls {
        if let (Question::Commit(upload), Some(video)) = (&call.question, committed(call)) {
            videos.insert(video, *upload);
        }
        let upload = match (&call.question, &call.end) {
            (Question::Open, Some((_, Answer::Changed(Outcome::UploadOpened(upload))))) => {
                upload.id
            }
            // Nobody knows its ID, so nobody can use it.
            (Question::Open, _) => continue,
            (Question::Commit(upload) | Question::FindUpload(upload), _) => *upload,
            (Question::Delete(video) | Question::FindVideo(video), _) => videos[video],
        };
        histories.entry(upload).or_default().push(call);
    }
    for (upload, calls) in &histories {
        let title = title(*upload);
        let left = state.videos();
        let left: Vec<_> = left.iter().filter(|video| video.title == title).collect();
        let committed = calls.iter().filter_map(|call| committed(call));
        let ids: BTreeSet<_> = committed.chain(left.iter().map(|video| video.id)).collect();
        assert!(ids.len() <= 1, "rule 5: {upload:?} led to {ids:?}");
        for video in &left {
            assert!(
                is_original(*upload, video.id, video),
                "rule 5: {upload:?} was not saved as its client sent it: {video:?}"
            );
        }
        assert!(
            explained(*upload, calls, !left.is_empty()),
            "rule 5: no order explains these answers, with {} in the end: {calls:#?}",
            if left.is_empty() {
                "no video"
            } else {
                "a video"
            },
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Progress {
    Unknown,
    Open,
    Committed,
    Deleted,
}

/// Tries every order that keeps a call before those that started after its end.
fn explained(upload: UploadId, calls: &[&Call], exists: bool) -> bool {
    assert!(calls.len() <= 128, "too many calls for one upload");
    let is_done = |done: u128, call: usize| done & (1 << call) != 0;
    let end = |call: &Call| call.end.as_ref().map(|(end, _)| *end);

    let mut seen = BTreeSet::new();
    let mut next = vec![(0, Progress::Unknown)];
    while let Some((done, progress)) = next.pop() {
        let left = (0..calls.len()).filter(|call| !is_done(done, *call));
        let first_end = left.clone().filter_map(|call| end(calls[call])).min();
        if first_end.is_none() && (progress == Progress::Committed) == exists {
            return true;
        }
        for call in left.filter(|call| first_end.is_none_or(|end| calls[*call].start < end)) {
            if let Some(progress) = after(progress, upload, calls[call]) {
                let step = (done | 1 << call, progress);
                if seen.insert(step) {
                    next.push(step);
                }
            }
        }
    }
    false
}

/// `None` if the call cannot have this answer at this point.
fn after(progress: Progress, upload: UploadId, call: &Call) -> Option<Progress> {
    use Progress::{Committed, Deleted, Open, Unknown};
    let fits = |fits: bool| fits.then_some(progress);
    let answer = call.end.as_ref().map(|(_, answer)| answer);
    match (&call.question, answer) {
        (Question::Open, _) => (progress == Unknown).then_some(Open),
        (Question::Commit(_), None | Some(Answer::Changed(Outcome::VideoCommitted(_)))) => {
            match progress {
                Unknown => None,
                Open => Some(Committed),
                Committed | Deleted => Some(progress),
            }
        }
        (Question::Delete(_), None) => match progress {
            Committed => Some(Deleted),
            Unknown | Open | Deleted => Some(progress),
        },
        (Question::Delete(_), Some(Answer::Changed(Outcome::VideoDeleted(_)))) => {
            (progress == Committed).then_some(Deleted)
        }
        (Question::Delete(_), Some(Answer::Changed(Outcome::NoSuchVideo))) => {
            fits(progress != Committed)
        }
        // What a node finds may be out of date, but it must have been true once.
        (Question::FindVideo(id), Some(Answer::Video(Some(video)))) => {
            fits(progress >= Committed && is_original(upload, *id, video))
        }
        (Question::FindVideo(_), Some(Answer::Video(None))) => fits(progress != Committed),
        (Question::FindUpload(_), Some(Answer::Upload(found))) => {
            fits(found.is_some() == (progress != Unknown))
        }
        (Question::FindVideo(_) | Question::FindUpload(_), None) => Some(progress),
        _ => None,
    }
}

fn is_original(upload: UploadId, id: VideoId, video: &Video) -> bool {
    let saved = (video.id, &video.title, &video.original, video.owner);
    saved == (id, &title(upload), &object(upload), Some(owner(upload)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use video_types::{FileKind, Timestamp, Upload, VideoFormat};

    use super::*;

    const UPLOAD: UploadId = UploadId::from_bytes([1; 16]);
    const VIDEO: VideoId = VideoId::from_bytes([2; 16]);

    fn call(start: usize, end: usize, question: Question, answer: Answer) -> Call {
        let end = Some((end, answer));
        Call {
            question,
            start,
            end,
        }
    }

    fn opened(start: usize, end: usize) -> Call {
        let upload = Upload {
            id: UPLOAD,
            deadline: Timestamp::from_millis(0),
        };
        let answer = Answer::Changed(Outcome::UploadOpened(upload));
        call(start, end, Question::Open, answer)
    }

    fn committed(start: usize, end: usize) -> Call {
        let answer = Answer::Changed(Outcome::VideoCommitted(VIDEO));
        call(start, end, Question::Commit(UPLOAD), answer)
    }

    fn deleted(start: usize, end: usize, outcome: Outcome) -> Call {
        call(
            start,
            end,
            Question::Delete(VIDEO),
            Answer::Changed(outcome),
        )
    }

    fn video() -> Video {
        Video {
            id: VIDEO,
            title: title(UPLOAD),
            name: "talk.mp4".into(),
            media_type: "video/mp4".into(),
            kind: FileKind::Video(VideoFormat::Mp4),
            created_at: Timestamp::from_millis(0),
            original: object(UPLOAD),
            owner: Some(owner(UPLOAD)),
        }
    }

    fn found(start: usize, end: usize) -> Call {
        found_as(start, end, video())
    }

    fn found_as(start: usize, end: usize, video: Video) -> Call {
        let answer = Answer::Video(Some(Arc::new(video)));
        call(start, end, Question::FindVideo(VIDEO), answer)
    }

    fn missing(start: usize, end: usize) -> Call {
        call(start, end, Question::FindVideo(VIDEO), Answer::Video(None))
    }

    fn unanswered(start: usize, question: Question) -> Call {
        Call {
            question,
            start,
            end: None,
        }
    }

    fn holds(calls: &[Call], exists: bool) -> bool {
        explained(UPLOAD, &calls.iter().collect::<Vec<_>>(), exists)
    }

    #[test]
    #[should_panic(expected = "rule 2")]
    fn a_video_that_nobody_deleted_must_exist() {
        let gone = deleted(4, 5, Outcome::VideoDeleted(VIDEO));
        no_video_disappeared(&[committed(2, 3), gone], &State::default());
        no_video_disappeared(&[committed(2, 3)], &State::default());
    }

    #[test]
    fn a_missing_video_must_really_be_missing() {
        let gone = Outcome::VideoDeleted(VIDEO);
        let story = [opened(0, 1), committed(2, 5)];
        let with = |more: &[Call]| [&story, more].concat();

        assert!(holds(&with(&[missing(3, 4)]), true));
        assert!(holds(&with(&[missing(4, 6)]), true));
        assert!(!holds(&with(&[missing(6, 7)]), true));
        assert!(holds(
            &with(&[deleted(6, 7, gone.clone()), missing(8, 9)]),
            false
        ));
        assert!(holds(
            &with(&[deleted(6, 9, gone.clone()), missing(7, 8)]),
            false
        ));
        assert!(!holds(&with(&[missing(6, 7), deleted(8, 9, gone)]), false));
    }

    #[test]
    fn a_found_video_may_be_out_of_date_but_not_from_the_future() {
        let story = [
            opened(0, 1),
            committed(4, 5),
            deleted(6, 7, Outcome::VideoDeleted(VIDEO)),
        ];
        let with = |more| [&story[..], &[more]].concat();
        assert!(holds(&with(found(8, 9)), false));
        assert!(!holds(&with(found(2, 3)), false));
    }

    #[test]
    fn a_video_must_keep_the_owner_that_its_client_sent() {
        let story = [opened(0, 1), committed(2, 3)];
        let other = UploadId::from_bytes([9; 16]);
        for (owner, expected) in [
            (Some(owner(UPLOAD)), true),
            (Some(owner(other)), false),
            (None, false),
        ] {
            let found = found_as(4, 5, Video { owner, ..video() });
            assert_eq!(holds(&[&story[..], &[found]].concat(), true), expected);
        }
    }

    #[test]
    fn a_change_counts_once() {
        let gone = || Outcome::VideoDeleted(VIDEO);
        let story = [opened(0, 1), committed(2, 3), deleted(4, 5, gone())];
        let with = |more| [&story[..], &[more]].concat();
        assert!(!holds(&with(deleted(6, 7, gone())), false));
        assert!(holds(&with(deleted(6, 7, Outcome::NoSuchVideo)), false));
        assert!(holds(&with(committed(6, 7)), false));
        assert!(!holds(&with(committed(6, 7)), true));
        assert!(!holds(
            &[
                opened(0, 1),
                committed(2, 3),
                deleted(4, 5, Outcome::NoSuchVideo)
            ],
            true
        ));
    }

    #[test]
    fn a_change_without_an_answer_may_happen_later_or_never() {
        let story = [opened(0, 1), committed(2, 3)];
        let delete = unanswered(4, Question::Delete(VIDEO));
        let with = |more: &[Call]| [&story, more].concat();
        assert!(holds(&with(std::slice::from_ref(&delete)), true));
        assert!(holds(&with(std::slice::from_ref(&delete)), false));
        assert!(holds(&with(&[delete.clone(), missing(5, 6)]), false));
        assert!(!holds(&with(&[delete, missing(5, 6)]), true));
        assert!(!holds(&story, false));
    }
}
