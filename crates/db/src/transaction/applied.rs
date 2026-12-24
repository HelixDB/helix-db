//! The one commit sequence whose participants learn the outcome as soon as
//! the batch applies: commit [`super::CommitDurability::Applied`], resolve
//! every participant from what applying settled, then wait for durability.
//!
//! Participants are what a commit leaves in flight outside storage, such as
//! queue changes a search must wait for or cache rows a commit makes stale.
//! Resolving them at apply rather than at durability lets snapshots, which
//! read the memtable, see the commit's effects without waiting for its WAL
//! upload. The caller still returns only once the write is durable.

use std::future::Future;

/// What applying a commit's batch settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApplyOutcome {
    /// The batch applied and is visible at this sequence.
    Applied(u64),
    /// Storage applied nothing: a transaction conflict or an empty batch.
    Rejected,
    /// Storage failed in a way that may have applied the batch.
    Uncertain,
}

impl ApplyOutcome {
    /// Classifies the result of applying a commit.
    ///
    /// Only a conflict or an empty batch is known to have applied nothing;
    /// every other error may follow an applied batch.
    pub(crate) fn of(applied: &Result<Option<slatedb::WriteHandle>, slatedb::Error>) -> Self {
        match applied {
            Ok(Some(handle)) => Self::Applied(handle.seqnum()),
            Ok(None) => Self::Rejected,
            Err(error) if error.kind() == slatedb::ErrorKind::Transaction => Self::Rejected,
            Err(_) => Self::Uncertain,
        }
    }
}

/// Where a commit resolves its participant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Settling {
    /// In the caller's future. A caller that drops it before the batch
    /// applies drops the participant unresolved, so its own `Drop` must
    /// handle an unknown outcome.
    Inline,
    /// On a detached task the caller cannot cancel, so the participant
    /// always sees the outcome of a batch storage may already have accepted.
    Detached,
}

/// Something a commit resolves from its apply outcome, before it waits for
/// durability.
pub(crate) trait Participant: Send + 'static {
    /// Where the commit must resolve this participant.
    fn settling(&self) -> Settling;

    /// Resolves this participant from what applying the batch settled.
    fn resolve(self, outcome: ApplyOutcome) -> impl Future<Output = ()> + Send;
}

/// Resolves the first participant, then the second, on a detached task if
/// either needs one.
impl<First: Participant, Second: Participant> Participant for (First, Second) {
    fn settling(&self) -> Settling {
        match (self.0.settling(), self.1.settling()) {
            (Settling::Inline, Settling::Inline) => Settling::Inline,
            (Settling::Detached, _) | (_, Settling::Detached) => Settling::Detached,
        }
    }

    async fn resolve(self, outcome: ApplyOutcome) {
        let (first, second) = self;
        first.resolve(outcome).await;
        second.resolve(outcome).await;
    }
}

/// Commits `transaction` once applied, resolves `participant` from the apply
/// outcome, then waits until the write is durable.
///
/// SlateDB applies a batch it has accepted even when the caller drops the
/// commit future, so a participant that must see every outcome asks for
/// [`Settling::Detached`] and the whole sequence runs on a task the caller
/// cannot cancel. A durability failure after the participant resolved is
/// returned like any other post-apply error: the participant was told the
/// batch applied, which it may have.
pub(crate) async fn commit(
    transaction: slatedb::DbTransaction,
    participant: impl Participant,
) -> Result<Option<slatedb::WriteHandle>, slatedb::Error> {
    let settling = participant.settling();
    let commit = async move {
        let applied = transaction
            .commit_with_options(&super::CommitDurability::Applied.write_options())
            .await;
        participant.resolve(ApplyOutcome::of(&applied)).await;
        let Some(handle) = applied? else {
            return Ok(None);
        };
        handle.await_durable().await?;
        Ok(Some(handle))
    };
    match settling {
        Settling::Inline => commit.await,
        Settling::Detached => match tokio::spawn(commit).await {
            Ok(committed) => committed,
            Err(error) => match error.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(error) => Err(slatedb::Error::internal(format!(
                    "commit task stopped before resolving its participants: {error}"
                ))),
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_conflict_or_an_empty_batch_applied_nothing() {
        assert_eq!(ApplyOutcome::of(&Ok(None)), ApplyOutcome::Rejected);
        for (error, outcome) in [
            (
                slatedb::Error::transaction("conflict".to_string()),
                ApplyOutcome::Rejected,
            ),
            (
                slatedb::Error::internal("lost".to_string()),
                ApplyOutcome::Uncertain,
            ),
            (
                slatedb::Error::unavailable("lost".to_string()),
                ApplyOutcome::Uncertain,
            ),
        ] {
            assert_eq!(ApplyOutcome::of(&Err(error)), outcome);
        }
    }

    /// A participant that needs a detached task makes the pair need one.
    #[test]
    fn a_pair_settles_detached_if_either_participant_does() {
        struct Fixed(Settling);
        impl Participant for Fixed {
            fn settling(&self) -> Settling {
                self.0
            }

            async fn resolve(self, _: ApplyOutcome) {}
        }
        for (first, second, pair) in [
            (Settling::Inline, Settling::Inline, Settling::Inline),
            (Settling::Inline, Settling::Detached, Settling::Detached),
            (Settling::Detached, Settling::Inline, Settling::Detached),
            (Settling::Detached, Settling::Detached, Settling::Detached),
        ] {
            assert_eq!((Fixed(first), Fixed(second)).settling(), pair);
        }
    }
}
