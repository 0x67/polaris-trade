//! `SequencedSource` over a scripted link: the ingest contract, the scenarios
//! every link must pass, and where a loss ends a batch.

use bytes::Bytes;
use md_pipeline::{
    IngestFrame, IngestSource, StreamId,
    ingest::testing::{IngestCase, ScenarioSpec, run_ingest_cases},
};
use source_sequenced::{
    Loss, SequencedConfig, SequencedSource,
    testing::{LinkCase, Script, ScriptedLink, run_link_cases},
    v1::{FeedMessage, Kind},
};

// A scripted link hands out its messages on the first poll, which the
// contract's in-order case needs: it stops at the first `Ok(0)`.
#[test]
fn meets_the_ingest_contract() {
    let report = run_ingest_cases(
        &[
            IngestCase::EmptyYieldsZero,
            IngestCase::RespectsMax,
            IngestCase::DrainsInOrder,
        ],
        |spec: ScenarioSpec| {
            let messages = spec
                .frames
                .iter()
                .zip(1..)
                .map(|(frame, seq)| FeedMessage {
                    stream: 0,
                    session: "s1".into(),
                    seq,
                    kind: Kind::Data.into(),
                    payloads: vec![Bytes::copy_from_slice(frame.payload())],
                    snapshot_last: false,
                })
                .collect();
            let link = ScriptedLink::new(vec![Script::Serve {
                messages,
                then_fail: false,
            }]);
            SequencedSource::new(link, &[StreamId(0)], SequencedConfig::default())
        },
    );
    assert!(report.all_passed(), "failures: {:?}", report.results);
}

#[test]
fn scripted_link_passes_the_link_cases() {
    run_link_cases(&LinkCase::ALL, |scripts| {
        let link = ScriptedLink::new(scripts);
        let log = link.log();
        (link, log)
    });
}

fn data(seq: u64) -> FeedMessage {
    FeedMessage {
        stream: 0,
        session: "s1".into(),
        seq,
        kind: Kind::Data.into(),
        payloads: vec![Bytes::from_static(b"x")],
        snapshot_last: false,
    }
}

// A caller publishes each loss before the frames after it, so it must be able
// to drain the loss before the batch that carries the first of those frames.
#[test]
fn a_loss_ends_the_batch() {
    let serve = |messages| Script::Serve {
        messages,
        then_fail: false,
    };
    let link = ScriptedLink::new(vec![
        serve(vec![data(1), data(2), data(5)]),
        serve(vec![data(7), data(8)]),
    ]);
    let mut src = SequencedSource::new(link, &[StreamId(0)], SequencedConfig::default());

    // (frames read before the drain that found the loss, the loss)
    let mut seen = Vec::new();
    let mut frames = Vec::new();
    let mut losses = Vec::new();
    for _ in 0..100 {
        src.drain_losses(&mut losses);
        seen.extend(losses.drain(..).map(|loss| (frames.len(), loss)));
        src.recv_batch(&mut frames, 64).expect("source runs");
        if frames.len() == 4 {
            break;
        }
    }
    let seqs: Vec<u64> = frames.iter().map(IngestFrame::venue_seq).collect();
    assert_eq!(seqs, [1, 2, 7, 8], "frames across the loss");
    let loss = Loss {
        stream: StreamId(0),
        first_seq: 3,
        count: Some(4),
    };
    assert_eq!(seen, [(2, loss)], "the loss drains before frame 7");
}
