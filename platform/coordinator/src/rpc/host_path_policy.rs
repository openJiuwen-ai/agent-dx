//! Administrator host path admission policy. The API Server forwards
//! administrator calls and follows the published frames; matching happens on the
//! create path there, so this module only owns identity and the frame stream.
use super::*;

impl CoordinatorRpc {
    /// Administrator-only policy calls. The API Server has already authorized the
    /// caller, but this set gates every create, so the identity is verified again
    /// here instead of being trusted across a hop.
    #[allow(clippy::result_large_err)] // Tonic RPC authentication preserves Status.
    pub(super) fn host_path_admin<T>(
        &self,
        request: &Request<T>,
        caller: Option<&pb::CallerContext>,
    ) -> std::result::Result<(), Status> {
        if self.0.peers.authenticate(request)? != Principal::ApiServer {
            return Err(Status::permission_denied("API Server required"));
        }
        if !caller.is_some_and(|caller| caller.administrator && !caller.tenant_id.trim().is_empty())
        {
            return Err(Status::permission_denied("administrator required"));
        }
        Ok(())
    }
}
