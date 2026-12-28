use std::{
    cell::{Cell, RefCell},
    sync::Arc,
};

use video_types::{Outcome, Upload, UploadId, Video, VideoId};

#[derive(Debug, Clone)]
pub enum Question {
    Open,
    Commit(UploadId),
    Delete(VideoId),
    FindVideo(VideoId),
    FindUpload(UploadId),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Answer {
    Changed(Outcome),
    Video(Option<Arc<Video>>),
    Upload(Option<Upload>),
}

/// Something that a client asked for, however often it had to repeat the request.
#[derive(Debug, Clone)]
pub struct Call {
    pub question: Question,
    pub start: usize,
    /// Empty if the client gave up. The change may still have happened, or happen later.
    pub end: Option<(usize, Answer)>,
}

/// Everything that the clients asked and heard. Starts and ends are numbered in the order in
/// which they happened.
#[derive(Default)]
pub struct History {
    calls: RefCell<Vec<Call>>,
    /// Requests that failed for good, although no disk did.
    failures: RefCell<Vec<String>>,
    moments: Cell<usize>,
}

impl History {
    fn next_moment(&self) -> usize {
        self.moments.replace(self.moments.get() + 1)
    }

    /// Returns the number of the call.
    pub fn start(&self, question: Question) -> usize {
        let start = self.next_moment();
        let mut calls = self.calls.borrow_mut();
        calls.push(Call {
            question,
            start,
            end: None,
        });
        calls.len() - 1
    }

    pub fn end(&self, call: usize, answer: Answer) {
        let end = (self.next_moment(), answer);
        self.calls.borrow_mut()[call].end = Some(end);
    }

    pub fn fail(&self, failure: String) {
        self.failures.borrow_mut().push(failure);
    }

    pub fn failures(&self) -> Vec<String> {
        self.failures.borrow().clone()
    }

    pub fn calls(&self) -> Vec<Call> {
        self.calls.borrow().clone()
    }
}
