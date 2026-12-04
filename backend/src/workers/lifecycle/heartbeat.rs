use std::time::Duration;
use time::OffsetDateTime;
use uuid::Uuid;
use crate::state::AppState;

pub struct JobLease {
    pub job_id: Uuid,
    pub worker_id: Uuid,
    pub execution_id: Uuid,
    pub generation: i64,
}
pub const LEASE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

pub async fn extend_job_lease(
    state: &AppState,
    lease: &JobLease,
) -> anyhow::Result<()> {
    let now: OffsetDateTime = OffsetDateTime::now_utc();
    let new_locked_until = now + time::Duration::seconds(60); // Extend lease by 60 seconds

    let rows_affected = sqlx::query!(
        r#"
        UPDATE background_jobs
        SET locked_until = $1
        WHERE id = $2
        AND status = 'processing'
        AND worker_id = $3
        AND execution_id = $4
        AND lease_generation = $5
        AND locked_until > now()
        "#,
        new_locked_until,
        lease.job_id,
        lease.worker_id,
        lease.execution_id,
        lease.generation
    )
    .execute(&state.db)
    .await?
    .rows_affected();

    if rows_affected == 0 {
        Err(anyhow::anyhow!(
            "Failed to extend job lease for job {}. It may have been completed or claimed by another worker.",
            lease.job_id
        ))
    } else {
        Ok(())
    }
}