//! The contract's failure arm and the id and space conversions every handler shares.

use logos_sdk::typed::BoundedText;

use crate::generated::nool_module_types::nool as t;

/// A contract outcome that is not success: `{ failure: nool.failure }` on the wire.
// rustc's dead-code pass does not follow `answer`'s generic `R::from` into the `failure_arms!`
// impls, so it calls their only reader dead; the test below shows the path is live.
#[derive(Debug)]
#[allow(dead_code)]
pub(crate) struct HubError {
    code: t::FailureCode,
    detail: String,
}

pub(crate) type HubResult<T> = Result<T, HubError>;

impl HubError {
    fn new(code: t::FailureCode, detail: impl Into<String>) -> Self {
        HubError { code, detail: detail.into() }
    }

    pub(crate) fn invalid(detail: impl Into<String>) -> Self {
        Self::new(t::FailureCode::InvalidArgument, detail)
    }

    pub(crate) fn not_joined(space: &str) -> Self {
        Self::new(t::FailureCode::NotJoined, format!("space {space:?} is not joined"))
    }

    pub(crate) fn not_found(detail: impl Into<String>) -> Self {
        Self::new(t::FailureCode::NotFound, detail)
    }

    pub(crate) fn out_of_range(detail: impl Into<String>) -> Self {
        Self::new(t::FailureCode::OutOfRange, detail)
    }

    pub(crate) fn too_large(detail: impl Into<String>) -> Self {
        Self::new(t::FailureCode::TooLarge, detail)
    }

    pub(crate) fn read_only(space: &str) -> Self {
        Self::new(t::FailureCode::ReadOnly, format!("this key may not edit {space:?}"))
    }

    pub(crate) fn not_admin() -> Self {
        Self::new(t::FailureCode::ReadOnly, "only an admin changes who may edit")
    }

    pub(crate) fn failed(detail: impl Into<String>) -> Self {
        Self::new(t::FailureCode::Failed, detail)
    }

    #[allow(dead_code)] // see HubError
    pub(crate) fn into_failure(self) -> t::Failure {
        t::Failure { code: self.code, detail: bounded_detail(&self.detail) }
    }
}

/// `detail` as the contract bounds it (1..512 bytes), cut at a char boundary; none when empty.
pub(crate) fn bounded_detail(detail: &str) -> Option<BoundedText<1, 512>> {
    let mut end = detail.len().min(512);
    while !detail.is_char_boundary(end) {
        end -= 1;
    }
    BoundedText::new(&detail[..end]).ok()
}

pub(crate) fn wire_id(id: &hashseq::Id) -> t::Id {
    t::Id(id.0)
}

pub(crate) fn core_id(id: &t::Id) -> hashseq::Id {
    hashseq::Id(id.0)
}

/// Space ids become file names and topic segments: [A-Za-z0-9._-], no leading dot. The
/// contract already bounds the length to 1..64.
pub(crate) fn space_name(space: &t::Space) -> HubResult<&str> {
    let s = space.0.as_str();
    let ok = !s.starts_with('.')
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.');
    if ok {
        Ok(s)
    } else {
        Err(HubError::invalid(format!("bad space id {s:?}: use [A-Za-z0-9._-], no leading dot")))
    }
}

pub(crate) fn wire_space(name: &str) -> Option<t::Space> {
    BoundedText::new(name).ok().map(t::Space)
}

/// A visible index or length from the wire, as the core counts it.
pub(crate) fn idx(i: u32) -> usize {
    i as usize
}

/// A visible position for the wire. Documents past u32::MAX chars cannot be addressed by the
/// contract at all; saturate rather than wrap.
pub(crate) fn wire_idx(i: usize) -> u32 {
    u32::try_from(i).unwrap_or(u32::MAX)
}

/// Every response of the contract is `{ ...ok } / { failure }`: this gives each its failure arm,
/// so a handler can be written as a `HubResult` and answered with [`answer`].
macro_rules! failure_arms {
    ($($resp:ident => $arm:ident),* $(,)?) => {
        $(
            impl From<HubError> for t::$resp {
                fn from(e: HubError) -> Self {
                    t::$resp::MapFailure(t::$arm { failure: e.into_failure() })
                }
            }
        )*
    };
}

failure_arms! {
    AnnouncePresenceResponse => AnnouncePresenceResponse_MapFailure,
    ApplyFrameResponse => ApplyFrameResponse_MapFailure,
    ChainStartResponse => ChainStartResponse_MapFailure,
    CursorCreateResponse => CursorCreateResponse_MapFailure,
    CursorDeleteResponse => CursorDeleteResponse_MapFailure,
    CursorDropResponse => CursorDropResponse_MapFailure,
    CursorInsertResponse => CursorInsertResponse_MapFailure,
    CursorMoveResponse => CursorMoveResponse_MapFailure,
    CursorPositionResponse => CursorPositionResponse_MapFailure,
    DeleteKeyResponse => DeleteKeyResponse_MapFailure,
    ElementAtResponse => ElementAtResponse_MapFailure,
    InsertRefResponse => InsertRefResponse_MapFailure,
    JoinSpaceResponse => JoinSpaceResponse_MapFailure,
    KbAddCommentResponse => KbAddCommentResponse_MapFailure,
    KbAddRefResponse => KbAddRefResponse_MapFailure,
    KbAppendBlockResponse => KbAppendBlockResponse_MapFailure,
    KbBoardLogResponse => KbBoardLogResponse_MapFailure,
    KbCanvasResponse => KbCanvasResponse_MapFailure,
    KbCommentsResponse => KbCommentsResponse_MapFailure,
    KbCreateBoardResponse => KbCreateBoardResponse_MapFailure,
    KbCreateDocResponse => KbCreateDocResponse_MapFailure,
    KbCreatePageResponse => KbCreatePageResponse_MapFailure,
    KbDeletePageResponse => KbDeletePageResponse_MapFailure,
    KbDropBlockResponse => KbDropBlockResponse_MapFailure,
    KbDropToEndResponse => KbDropToEndResponse_MapFailure,
    KbEditResponse => KbEditResponse_MapFailure,
    KbInsertBlockResponse => KbInsertBlockResponse_MapFailure,
    KbInsertImageResponse => KbInsertImageResponse_MapFailure,
    KbInsertPageLinkResponse => KbInsertPageLinkResponse_MapFailure,
    KbInsertTableResponse => KbInsertTableResponse_MapFailure,
    KbJoinBlockResponse => KbJoinBlockResponse_MapFailure,
    KbMakeHeadingResponse => KbMakeHeadingResponse_MapFailure,
    KbMakeRegionResponse => KbMakeRegionResponse_MapFailure,
    KbMarkResponse => KbMarkResponse_MapFailure,
    KbMoveBlockResponse => KbMoveBlockResponse_MapFailure,
    KbMovePageResponse => KbMovePageResponse_MapFailure,
    KbOpenPageResponse => KbOpenPageResponse_MapFailure,
    KbPageBlocksResponse => KbPageBlocksResponse_MapFailure,
    KbPageDagResponse => KbPageDagResponse_MapFailure,
    KbPageReviewResponse => KbPageReviewResponse_MapFailure,
    KbPageCommitsResponse => KbPageCommitsResponse_MapFailure,
    KbPageChangesResponse => KbPageChangesResponse_MapFailure,
    KbMarkReadyResponse => KbMarkReadyResponse_MapFailure,
    KbWithdrawReadyResponse => KbWithdrawReadyResponse_MapFailure,
    KbCommitPageResponse => KbCommitPageResponse_MapFailure,
    KbSpaceDagResponse => KbSpaceDagResponse_MapFailure,
    KbPageTreeResponse => KbPageTreeResponse_MapFailure,
    KbPasteMarkdownResponse => KbPasteMarkdownResponse_MapFailure,
    KbRemoveRefResponse => KbRemoveRefResponse_MapFailure,
    KbTidyResponse => KbTidyResponse_MapFailure,
    KbReparentResponse => KbReparentResponse_MapFailure,
    KbReplyCommentResponse => KbReplyCommentResponse_MapFailure,
    KbResolveCommentResponse => KbResolveCommentResponse_MapFailure,
    KbSetBlockKindResponse => KbSetBlockKindResponse_MapFailure,
    KbSetPosResponse => KbSetPosResponse_MapFailure,
    KbSetTitleResponse => KbSetTitleResponse_MapFailure,
    KbSplitBlockResponse => KbSplitBlockResponse_MapFailure,
    KbTableAddColResponse => KbTableAddColResponse_MapFailure,
    KbTableAddRowResponse => KbTableAddRowResponse_MapFailure,
    KbUnmarkResponse => KbUnmarkResponse_MapFailure,
    KeysResponse => KeysResponse_MapFailure,
    KvObjectsResponse => KvObjectsResponse_MapFailure,
    LeaveSpaceResponse => LeaveSpaceResponse_MapFailure,
    MarkRangeResponse => MarkRangeResponse_MapFailure,
    MarkedSpansResponse => MarkedSpansResponse_MapFailure,
    MoveElementResponse => MoveElementResponse_MapFailure,
    ObjectKindResponse => ObjectKindResponse_MapFailure,
    OpenObjectResponse => OpenObjectResponse_MapFailure,
    PlaceResponse => PlaceResponse_MapFailure,
    PlacementResponse => PlacementResponse_MapFailure,
    PositionOfResponse => PositionOfResponse_MapFailure,
    PresenceResponse => PresenceResponse_MapFailure,
    ProvideBytesResponse => ProvideBytesResponse_MapFailure,
    PutResponse => PutResponse_MapFailure,
    ReadKeyResponse => ReadKeyResponse_MapFailure,
    ResolveArtifactResponse => ResolveArtifactResponse_MapFailure,
    ResolveBytesResponse => ResolveBytesResponse_MapFailure,
    SnapshotResponse => SnapshotResponse_MapFailure,
    SpaceAccessResponse => SpaceAccessResponse_MapFailure,
    SpaceAccessSetResponse => SpaceAccessSetResponse_MapFailure,
    SpaceGuardResponse => SpaceGuardResponse_MapFailure,
    SpaceMemberSetResponse => SpaceMemberSetResponse_MapFailure,
    SpaceMemberRemoveResponse => SpaceMemberRemoveResponse_MapFailure,
    SpaceAskResponse => SpaceAskResponse_MapFailure,
    SpaceRequestDismissResponse => SpaceRequestDismissResponse_MapFailure,
    SpaceStatusResponse => SpaceStatusResponse_MapFailure,
    TextInsertResponse => TextInsertResponse_MapFailure,
    TextRemoveResponse => TextRemoveResponse_MapFailure,
    TextResponse => TextResponse_MapFailure,
    UnmarkRangeResponse => UnmarkRangeResponse_MapFailure,
}

/// A handler's outcome as the SDK takes it: contract failures travel in the response's own
/// failure arm; the SDK's `Failure` stays for what the contract cannot say.
pub(crate) fn answer<R: From<HubError>>(
    r: HubResult<R>,
) -> Result<R, logos_sdk::failure::Failure> {
    Ok(r.unwrap_or_else(R::from))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hub_error_travels_in_the_failure_arm() {
        let r: t::TextResponse = answer(Err(HubError::not_found("no such seq object"))).unwrap();
        match r {
            t::TextResponse::MapFailure(f) => {
                assert!(matches!(f.failure.code, t::FailureCode::NotFound));
                assert_eq!(f.failure.detail.unwrap().as_str(), "no such seq object");
            }
            other => panic!("expected the failure arm, got {other:?}"),
        }
    }
}
