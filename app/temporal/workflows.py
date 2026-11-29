from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.temporal import activities


@workflow.defn
class RepositoryChangeWorkflow:
    def __init__(self) -> None:
        self._approval: dict[str, Any] | None = None

    @workflow.signal
    async def submit_approval(self, decision: dict[str, Any]) -> None:
        self._approval = decision

    @workflow.run
    async def run(self, input_data: dict[str, Any]) -> None:
        run_id = input_data["run_id"]
        task_queue = input_data["task_queue"]
        sandbox_task_queue = input_data["sandbox_task_queue"]
        approval_timeout_hours = input_data["approval_timeout_hours"]
        max_plan_revisions = input_data["max_plan_revisions"]
        retry = RetryPolicy(
            initial_interval=timedelta(seconds=2),
            backoff_coefficient=2,
            maximum_interval=timedelta(seconds=30),
            maximum_attempts=3,
        )
        options = {
            "task_queue": task_queue,
            "retry_policy": retry,
            "schedule_to_start_timeout": timedelta(minutes=5),
        }
        current_stage = "repository_checkout"
        workspace_may_exist = False
        try:
            workspace_may_exist = True
            source = await workflow.execute_activity(
                activities.prepare_workspace,
                args=[run_id, None],
                start_to_close_timeout=timedelta(minutes=12),
                heartbeat_timeout=timedelta(minutes=8),
                **options,
            )
            current_stage = "repo_scout"
            scout = await workflow.execute_activity(
                activities.scout_repository,
                run_id,
                start_to_close_timeout=timedelta(minutes=8),
                heartbeat_timeout=timedelta(minutes=5),
                **options,
            )
            current_stage = "diagnosis"
            diagnosis = await workflow.execute_activity(
                activities.diagnose_request,
                args=[run_id, scout],
                start_to_close_timeout=timedelta(minutes=8),
                heartbeat_timeout=timedelta(minutes=5),
                **options,
            )
            current_stage = "planning"
            plan_result = await workflow.execute_activity(
                activities.create_plan,
                args=[run_id, scout, diagnosis, 1, None, None],
                start_to_close_timeout=timedelta(minutes=8),
                heartbeat_timeout=timedelta(minutes=5),
                **options,
            )
            plan = plan_result["plan"]
            plan_hash = plan_result["plan_hash"]
            await workflow.execute_activity(
                activities.cleanup_workspace,
                run_id,
                start_to_close_timeout=timedelta(minutes=2),
                **options,
            )
            workspace_may_exist = False

            approved = False
            revision = 1
            while True:
                current_stage = "approval"
                got_decision = await workflow.wait_condition(
                    lambda: self._approval is not None,
                    timeout=timedelta(hours=approval_timeout_hours),
                )
                if not got_decision:
                    await workflow.execute_activity(
                        activities.finish_run,
                        args=[run_id, "approval_expired", "Approval window elapsed without a decision."],
                        start_to_close_timeout=timedelta(minutes=2),
                        **options,
                    )
                    return
                decision = self._approval
                self._approval = None
                if decision.get("plan_hash") != plan_hash or decision.get("plan_revision") != revision:
                    continue
                await workflow.execute_activity(
                    activities.record_approval,
                    args=[run_id, decision],
                    start_to_close_timeout=timedelta(minutes=2),
                    **options,
                )
                if decision["decision"] == "approve":
                    approved = True
                    break
                if revision >= max_plan_revisions + 1:
                    await workflow.execute_activity(
                        activities.finish_run,
                        args=[run_id, "changes_requested", "Plan revision limit reached; create a new run to continue."],
                        start_to_close_timeout=timedelta(minutes=2),
                        **options,
                    )
                    return

                current_stage = "planning"
                workspace_may_exist = True
                await workflow.execute_activity(
                    activities.prepare_workspace,
                    args=[run_id, source["source_commit"], "planning"],
                    start_to_close_timeout=timedelta(minutes=12),
                    heartbeat_timeout=timedelta(minutes=8),
                    **options,
                )
                plan_result = await workflow.execute_activity(
                    activities.create_plan,
                    args=[run_id, scout, diagnosis, revision + 1, decision.get("notes"), plan],
                    start_to_close_timeout=timedelta(minutes=8),
                    heartbeat_timeout=timedelta(minutes=5),
                    **options,
                )
                plan = plan_result["plan"]
                plan_hash = plan_result["plan_hash"]
                revision += 1
                await workflow.execute_activity(
                    activities.cleanup_workspace,
                    run_id,
                    start_to_close_timeout=timedelta(minutes=2),
                    **options,
                )
                workspace_may_exist = False

            if not approved:
                return

            current_stage = "implementation_workspace"
            workspace_may_exist = True
            await workflow.execute_activity(
                activities.prepare_workspace,
                args=[run_id, source["source_commit"]],
                start_to_close_timeout=timedelta(minutes=12),
                heartbeat_timeout=timedelta(minutes=8),
                **options,
            )
            current_stage = "implementation"
            await workflow.execute_activity(
                activities.implement_plan,
                args=[run_id, scout, diagnosis, plan],
                start_to_close_timeout=timedelta(minutes=10),
                heartbeat_timeout=timedelta(minutes=5),
                **options,
            )
            current_stage = "verification"
            verification = await workflow.execute_activity(
                activities.verify_patch,
                run_id,
                start_to_close_timeout=timedelta(minutes=15),
                heartbeat_timeout=timedelta(minutes=12),
                task_queue=sandbox_task_queue,
                schedule_to_start_timeout=timedelta(minutes=5),
                retry_policy=retry,
            )
            current_stage = "pull_request"
            await workflow.execute_activity(
                activities.publish_pull_request,
                args=[run_id, plan, verification],
                start_to_close_timeout=timedelta(minutes=15),
                heartbeat_timeout=timedelta(minutes=3),
                **options,
            )
        except Exception as exc:
            await workflow.execute_activity(
                activities.mark_run_failed,
                args=[run_id, current_stage, type(exc).__name__],
                start_to_close_timeout=timedelta(minutes=2),
                retry_policy=RetryPolicy(maximum_attempts=3),
                task_queue=task_queue,
                schedule_to_start_timeout=timedelta(minutes=5),
            )
            raise
        finally:
            if workspace_may_exist:
                try:
                    await workflow.execute_activity(
                        activities.cleanup_workspace,
                        run_id,
                        start_to_close_timeout=timedelta(minutes=2),
                        retry_policy=RetryPolicy(maximum_attempts=3),
                        task_queue=task_queue,
                        schedule_to_start_timeout=timedelta(minutes=5),
                    )
                except Exception:
                    pass
