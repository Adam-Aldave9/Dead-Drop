use std::{collections::BTreeSet, sync::Arc};

use tonic::{Request, Response, Status};
use video_types::{
    JobReport, Jobs, LeaseToken, LeasedJob, Reply, ReportAnswer, RequestId, ToolVersion, WorkerId,
};

use crate::{
    Malformed, RemoteMetadata, RpcError,
    convert::{bytes, request_id, worker_id},
    proto::{
        AskReply, AskRequest, KeepLeasesReply, KeepLeasesRequest, ReportReply, ReportRequest,
        jobs_client::JobsClient, jobs_server,
    },
    server::failure,
};

impl RemoteMetadata {
    async fn keep_leases(
        &self,
        worker: WorkerId,
        tool: ToolVersion,
        tokens: BTreeSet<LeaseToken>,
    ) -> Result<BTreeSet<LeaseToken>, RpcError> {
        let request = KeepLeasesRequest {
            worker: bytes(worker.as_bytes()),
            tokens: tokens.into_iter().map(LeaseToken::get).collect(),
            tool: tool.as_str().into(),
        };
        self.link
            .call(request, |channel, request| async move {
                let reply = JobsClient::new(channel).keep_leases(request).await?;
                let over = reply.into_inner().over.into_iter();
                Ok(over.map(LeaseToken::new).collect())
            })
            .await
    }

    async fn ask(
        &self,
        request_id: RequestId,
        worker: WorkerId,
        tool: ToolVersion,
    ) -> Result<Option<LeasedJob>, RpcError> {
        let request = AskRequest {
            request_id: bytes(request_id.as_bytes()),
            worker: bytes(worker.as_bytes()),
            tool: tool.as_str().into(),
        };
        self.link
            .call(request, |channel, request| async move {
                let reply = JobsClient::new(channel).ask(request).await?;
                let leased = reply.into_inner().leased.map(LeasedJob::try_from);
                Ok(leased.transpose()?)
            })
            .await
    }

    async fn report(
        &self,
        request_id: RequestId,
        report: JobReport,
    ) -> Result<ReportAnswer, RpcError> {
        let request = ReportRequest {
            request_id: bytes(request_id.as_bytes()),
            report: Some(report.into()),
        };
        self.link
            .call(request, |channel, request| async move {
                let reply = JobsClient::new(channel).report(request).await?;
                Ok(reply.into_inner().try_into()?)
            })
            .await
    }
}

impl Jobs for RemoteMetadata {
    fn keep_leases(
        &self,
        worker: WorkerId,
        tool: ToolVersion,
        tokens: BTreeSet<LeaseToken>,
    ) -> Reply<'_, BTreeSet<LeaseToken>> {
        Box::pin(async move { Ok(self.keep_leases(worker, tool, tokens).await?) })
    }

    fn ask(
        &self,
        request_id: RequestId,
        worker: WorkerId,
        tool: ToolVersion,
    ) -> Reply<'_, Option<LeasedJob>> {
        Box::pin(async move { Ok(self.ask(request_id, worker, tool).await?) })
    }

    fn report(&self, request_id: RequestId, report: JobReport) -> Reply<'_, ReportAnswer> {
        Box::pin(async move { Ok(self.report(request_id, report).await?) })
    }
}

pub(crate) struct JobsService(pub(crate) Arc<dyn Jobs>);

#[tonic::async_trait]
impl jobs_server::Jobs for JobsService {
    async fn keep_leases(
        &self,
        request: Request<KeepLeasesRequest>,
    ) -> Result<Response<KeepLeasesReply>, Status> {
        let KeepLeasesRequest {
            worker,
            tokens,
            tool,
        } = request.into_inner();
        let tokens = tokens.into_iter().map(LeaseToken::new).collect();
        let tool = ToolVersion::new(tool);
        let over = self.0.keep_leases(worker_id(&worker)?, tool, tokens);
        let over = over.await.map_err(|error| failure(&error))?;
        Ok(Response::new(KeepLeasesReply {
            over: over.into_iter().map(LeaseToken::get).collect(),
        }))
    }

    async fn ask(&self, request: Request<AskRequest>) -> Result<Response<AskReply>, Status> {
        let AskRequest {
            request_id: id,
            worker,
            tool,
        } = request.into_inner();
        let tool = ToolVersion::new(tool);
        let leased = self.0.ask(request_id(&id)?, worker_id(&worker)?, tool);
        let leased = leased.await.map_err(|error| failure(&error))?;
        Ok(Response::new(AskReply {
            leased: leased.map(Into::into),
        }))
    }

    async fn report(
        &self,
        request: Request<ReportRequest>,
    ) -> Result<Response<ReportReply>, Status> {
        let ReportRequest {
            request_id: id,
            report,
        } = request.into_inner();
        let report = report.ok_or(Malformed::Missing("report"))?.try_into()?;
        let answer = self.0.report(request_id(&id)?, report).await;
        let answer = answer.map_err(|error| failure(&error))?;
        Ok(Response::new(answer.into()))
    }
}
